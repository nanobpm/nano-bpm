//! `remaining` search family handlers (ADR 0073, epic #3641).
//!
//! Moved verbatim out of `main.rs`; `main.rs` (and the generated API trait
//! impl in `stub_impls.rs`) only dispatch here. A family migration onto the
//! read-model query layer edits this file, never `main.rs`.

use nanobpmn_engine_core::identity::read_scope::ReadScope;
use nanobpmn_read_model::query::ReadModelError;

#[allow(
    unused_imports,
    reason = "handlers moved verbatim from main.rs share its imports"
)]
use crate::*;

/// Variable searches that may run on blocking workers at once (#4342): half
/// the read pool (at least one), so slow `value` searches always leave
/// read-pool connections free for other routes.
fn variable_search_concurrency() -> usize {
    variable_search_concurrency_for(nanobpmn_read_model::query::conn::read_pool_size())
}

/// [`variable_search_concurrency`] for a read pool of `pool` connections.
/// The pool is never smaller than
/// [`MIN_READ_POOL_SIZE`](nanobpmn_read_model::query::conn::MIN_READ_POOL_SIZE)
/// (two), so at least one reader always stays free for other searches.
fn variable_search_concurrency_for(pool: usize) -> usize {
    (pool / 2).max(1)
}

/// The 400 for a variable search that would read more than `budget` rows.
fn variable_budget_message(budget: usize) -> String {
    format!(
        "this variable search reads more than {budget} rows; narrow it with \
         processInstanceKey, scopeKey, variableKey or name, or page with a cursor"
    )
}

impl ServerImpl {
    /// POST /v2/cluster-variables/search — search cluster variables across all
    /// scopes, applying the name/value/tenantId/scope/isTruncated filters,
    /// multi-field sort, and cursor/offset pagination. `truncateValues` (query
    /// param, default true) governs value truncation of the returned items only;
    /// the `isTruncated` *filter* is a storage characteristic independent of it
    /// (see [`CLUSTER_VARIABLE_STORED_TRUNCATED`]).
    pub(crate) async fn search_cluster_variables_impl(
        &self,
        query_params: &models::SearchClusterVariablesQueryParams,
        body: &Option<models::ClusterVariableSearchQueryRequest>,
    ) -> Result<apis::cluster_variable::SearchClusterVariablesResponse, ()> {
        use apis::cluster_variable::SearchClusterVariablesResponse as Resp;

        let truncate = query_params.truncate_values.unwrap_or(true);
        let filter = body.as_ref().and_then(|q| q.filter.as_ref());

        let mut matched: Vec<StoredClusterVariable> = self
            .cluster_variable_all()
            .await
            .into_iter()
            .filter(|v| match filter {
                None => true,
                Some(f) => {
                    let value_str = cluster_variable_value_string(&v.value);
                    let (scope_enum, _) = cluster_variable_scope(&v.tenant_id);
                    query::match_string(&f.name, &v.name)
                        && query::match_string(&f.value, &value_str)
                        && query::match_string_opt(&f.tenant_id, v.tenant_id.as_deref())
                        && query::match_cluster_variable_scope(&f.scope, &scope_enum.to_string())
                        && f.is_truncated
                            .is_none_or(|want| want == CLUSTER_VARIABLE_STORED_TRUNCATED)
                        && query::match_cluster_variable_kind(
                            &f.kind,
                            &cluster_variable_kind(v).to_string(),
                        )
                        && query::match_cluster_variable_metadata(&f.metadata, &v.metadata)
                }
            })
            .collect();

        let sort = query::sort_keys(
            body.as_ref().and_then(|q| q.sort.as_ref()),
            |r: &models::ClusterVariableSearchQuerySortRequest| (r.field.clone(), r.order),
        );
        let sort_field = |field: &str| -> query::SortField<StoredClusterVariable> {
            match field {
                "name" => query::SortField::Text(|v| v.name.clone()),
                "value" => query::SortField::Text(|v| cluster_variable_value_string(&v.value)),
                "tenantId" => query::SortField::OptText(|v| v.tenant_id.as_deref()),
                "scope" => {
                    query::SortField::Text(|v| cluster_variable_scope(&v.tenant_id).0.to_string())
                }
                _ => query::SortField::Num(|v| v.id as i128),
            }
        };
        let sort_val = |row: &StoredClusterVariable, field: &str| sort_field(field).value(row);
        query::sort_items(&mut matched, &sort, sort_val, |v| v.id);

        let sorted: Vec<(u64, StoredClusterVariable)> =
            matched.into_iter().map(|v| (v.id, v)).collect();
        let page = page_or_400!(
            query::paginate_pinned(
                sorted,
                body.as_ref().and_then(|q| q.page.as_ref()),
                &sort,
                "",
                sort_field
            ),
            Resp
        );
        let items: Vec<models::ClusterVariableSearchResult> = page
            .items
            .iter()
            .map(|v| cluster_variable_search_result(v, truncate))
            .collect();

        Ok(Resp::Status200_TheClusterVariableSearchResult(
            models::ClusterVariableSearchQueryResult::new(page.response, items),
        ))
    }

    /// `POST /v2/audit-logs/search` (#2705).
    pub(crate) async fn search_audit_logs_impl(
        &self,
        body: &Option<models::AuditLogSearchQueryRequest>,
    ) -> Result<apis::audit_log::SearchAuditLogsResponse, ()> {
        use apis::audit_log::SearchAuditLogsResponse as Resp;
        // #4136: the scope is part of the filter, so every read path below
        // counts and pages only visible rows.
        let visible = self
            .read_scope(crate::read_authz::ReadFamily::AuditLog)
            .await;
        let mut scoped = body.clone();
        if !visible.is_all() {
            let f = scoped
                .get_or_insert_with(models::AuditLogSearchQueryRequest::new)
                .filter
                .get_or_insert_with(models::AuditLogFilter::new);
            crate::read_authz::restrict_category_filter(&mut f.category, &visible);
            // A scope admitting no category reads no row, so hidden entries
            // never exhaust the scan bound.
            if crate::read_authz::category_filter_admits_nothing(&f.category) {
                return Ok(Resp::Status200_TheAuditLogsSearchResult(page_or_400!(
                    nanobpmn_search::audit_log::search_audit_logs(&[], scoped.as_ref()),
                    Resp
                )));
            }
        }
        let body = &scoped;
        let started = std::time::Instant::now();
        let filter = body.as_ref().and_then(|q| q.filter.as_ref());
        let served = if audit_logs_layer::merges_categories(filter) {
            let server = self.clone();
            let body = body.clone();
            super::scan_blocking(move || {
                audit_logs_layer::search(&server.read_source(), body.as_ref())
            })
            .await?
        } else {
            audit_logs_layer::search(&self.read_source(), body.as_ref())
        };
        match served {
            Ok(Some((result, stats))) => {
                super::observe_query("searchAuditLogs", &stats, started.elapsed());
                Ok(Resp::Status200_TheAuditLogsSearchResult(result))
            }
            Ok(None) => {
                let server = self.clone();
                let body = body.clone();
                // An exact key reads one row by key: no scan admission (#4392).
                let selective = audit_logs_layer::fallback_is_selective(
                    body.as_ref().and_then(|q| q.filter.as_ref()),
                );
                super::read_blocking(selective, move || {
                    let filter = body.as_ref().and_then(|q| q.filter.as_ref());
                    let rows = match super::decisions::bounded_rows(
                        audit_logs_layer::fallback_rows(
                            &server.store,
                            filter,
                            super::jobs::FALLBACK_MAX_ROWS,
                        ),
                        "audit log entries",
                    ) {
                        Ok(rows) => rows,
                        Err(Some(detail)) => {
                            return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                                ProblemKind::InvalidArgument,
                                detail,
                            )));
                        }
                        Err(None) => {
                            tracing::error!(
                                route = "searchAuditLogs",
                                "bounded fallback read failed"
                            );
                            return Err(());
                        }
                    };
                    Ok(Resp::Status200_TheAuditLogsSearchResult(page_or_400!(
                        nanobpmn_search::audit_log::search_audit_logs(&rows, body.as_ref()),
                        Resp
                    )))
                })
                .await?
            }
            Err(layer::LayerError::Cursor(e)) => Ok(Resp::Status400_TheProvidedDataIsNotValid(
                crate::invalid_cursor_problem(&e),
            )),
            Err(layer::LayerError::Read(e)) => {
                tracing::error!(route = "searchAuditLogs", "audit-log search failed: {e}");
                Err(())
            }
        }
    }

    /// `POST /v2/user-tasks/{userTaskKey}/audit-logs/search` (#2705): the
    /// audit entries of one user task.
    pub(crate) async fn search_user_task_audit_logs_impl(
        &self,
        path_params: &models::SearchUserTaskAuditLogsPathParams,
        body: &Option<models::UserTaskAuditLogSearchQueryRequest>,
    ) -> Result<apis::user_task::SearchUserTaskAuditLogsResponse, ()> {
        use apis::user_task::SearchUserTaskAuditLogsResponse as Resp;
        let raw = &path_params.user_task_key;
        let Ok(key) = raw.parse::<u64>() else {
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                ProblemKind::InvalidArgument,
                format!("User task key '{raw}' is not a valid key."),
            )));
        };
        if let Some(p) = self.user_task_audit_refusal(raw).await? {
            return Ok(Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(p));
        }
        #[cfg(test)]
        super::agent_wait::interleave::reach(
            super::agent_wait::interleave::Point::UserTaskAuditAuthorized,
        );
        let response = self.read_user_task_audit_logs(key, body)?;
        // #4136 review: authorize again after the read. The task may have been
        // reassigned since the first check; every entry read above existed
        // before this one, so the caller gets only entries recorded while (or
        // before) they could read the task.
        if let Some(p) = self.user_task_audit_refusal(raw).await? {
            return Ok(Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(p));
        }
        Ok(response)
    }

    /// Why the caller may not read the audit entries of user task
    /// `user_task_key`, or `None`. The entries follow the task get (#4136).
    /// The spec declares no 403 for them, so `engine_forbidden::guard` sets
    /// the status.
    async fn user_task_audit_refusal(
        &self,
        user_task_key: &str,
    ) -> Result<Option<models::ProblemDetail>, ()> {
        use apis::user_task::GetUserTaskResponse as Task;
        if self.user_task_read_scope().await.is_all() {
            return Ok(None);
        }
        // Boxed: the get is a large future to hold inline here.
        let task = Box::pin(self.get_user_task_impl(&models::GetUserTaskPathParams {
            user_task_key: user_task_key.to_string(),
        }))
        .await?;
        Ok(match task {
            Task::Status200_TheUserTaskIsSuccessfullyReturned(_) => None,
            Task::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(p) => Some(p),
            // Refused, or unknown (fail closed).
            _ => Some(crate::read_authz::user_task_forbidden()),
        })
    }

    /// The unauthorized read of
    /// [`Self::search_user_task_audit_logs_impl`], its only caller.
    fn read_user_task_audit_logs(
        &self,
        key: Key,
        body: &Option<models::UserTaskAuditLogSearchQueryRequest>,
    ) -> Result<apis::user_task::SearchUserTaskAuditLogsResponse, ()> {
        use apis::user_task::SearchUserTaskAuditLogsResponse as Resp;
        let started = std::time::Instant::now();
        match audit_logs_layer::search_user_task(&self.read_source(), key, body.as_ref()) {
            Ok(Some((result, stats))) => {
                super::observe_query("searchUserTaskAuditLogs", &stats, started.elapsed());
                Ok(Resp::Status200_TheUserTaskAuditLogSearchResult(result))
            }
            Ok(None) => {
                let rows = self.store.audit_logs_for_user_task(key);
                Ok(Resp::Status200_TheUserTaskAuditLogSearchResult(
                    page_or_400!(
                        nanobpmn_search::audit_log::search_user_task_audit_logs(
                            &rows,
                            body.as_ref()
                        ),
                        Resp
                    ),
                ))
            }
            Err(layer::LayerError::Cursor(e)) => Ok(Resp::Status400_TheProvidedDataIsNotValid(
                crate::invalid_cursor_problem(&e),
            )),
            Err(layer::LayerError::Read(e)) => {
                tracing::error!(
                    route = "searchUserTaskAuditLogs",
                    "user-task audit-log search failed: {e}"
                );
                Err(())
            }
        }
    }

    pub(crate) async fn search_incidents_impl(
        &self,
        body: &Option<models::IncidentSearchQuery>,
    ) -> Result<apis::incident::SearchIncidentsResponse, ()> {
        use apis::incident::SearchIncidentsResponse as Resp;

        let visible = self
            .read_scope(crate::read_authz::ReadFamily::ProcessInstance)
            .await;
        if !visible.is_all() {
            // A restricted search may walk the whole table: run it under scan
            // admission on a blocking worker, never on a Tokio worker (#4392).
            let server = self.clone();
            let body = body.clone();
            let selective = incident_fallback_is_selective(body.as_ref());
            return super::read_blocking(selective, move || {
                Ok(Resp::Status200_TheIncidentSearchResult(page_or_400!(
                    nanobpmn_search::incident::search_incidents_visible(
                        &server.read_source(),
                        body.as_ref(),
                        &visible,
                    ),
                    Resp
                )))
            })
            .await?;
        }
        let started = std::time::Instant::now();
        match incidents_layer::search(&self.read_source(), body.as_ref()) {
            Ok(Some((result, stats))) => {
                super::observe_query("searchIncidents", &stats, started.elapsed());
                Ok(Resp::Status200_TheIncidentSearchResult(result))
            }
            Ok(None) => {
                let server = self.clone();
                let body = body.clone();
                let selective = incident_fallback_is_selective(body.as_ref());
                super::read_blocking(selective, move || {
                    Ok(Resp::Status200_TheIncidentSearchResult(page_or_400!(
                        nanobpmn_search::incident::search_incidents(
                            &server.read_source(),
                            body.as_ref()
                        ),
                        Resp
                    )))
                })
                .await?
            }
            Err(incidents_layer::LayerError::Cursor(e)) => Ok(
                Resp::Status400_TheProvidedDataIsNotValid(crate::invalid_cursor_problem(&e)),
            ),
            Err(incidents_layer::LayerError::Read(e)) => {
                tracing::error!(route = "searchIncidents", "incident search failed: {e}");
                Err(())
            }
        }
    }

    pub(crate) async fn search_resources_impl(
        &self,
        body: &Option<models::ResourceSearchQuery>,
    ) -> Result<apis::resource::SearchResourcesResponse, ()> {
        use apis::resource::SearchResourcesResponse as Resp;

        // Generic resources carry no read-authorization family: the route is
        // not restricted by read scope, so the layer page is served as is. A
        // shard-less observer reads its definition mirror, which
        // `select_keys` does not consult: it takes the in-memory path.
        if self.store.shard_count() != 0 {
            let started = std::time::Instant::now();
            match resources_layer::search(&self.read_source(), body.as_ref()) {
                Ok(Some((result, stats))) => {
                    super::observe_query("searchResources", &stats, started.elapsed());
                    return Ok(Resp::Status200_TheResourceSearchResult(result));
                }
                Ok(None) => {}
                Err(layer::LayerError::Cursor(e)) => {
                    return Ok(Resp::Status400_TheProvidedDataIsNotValid(
                        crate::invalid_cursor_problem(&e),
                    ));
                }
                Err(layer::LayerError::Read(e)) => {
                    tracing::error!(route = "searchResources", "resource search failed: {e}");
                    return Err(());
                }
            }
        }
        let server = self.clone();
        let body = body.clone();
        // An exact key pushdown reads at most one row: no scan admission (#4392).
        let selective =
            resources_layer::fallback_is_selective(body.as_ref().and_then(|q| q.filter.as_ref()));
        super::read_blocking(selective, move || {
            let filter = body.as_ref().and_then(|q| q.filter.as_ref());
            let rows = match super::decisions::bounded_rows(
                server.store.resources_meta_matching(
                    &filter.map(resources_layer::pushdown).unwrap_or_default(),
                    super::jobs::FALLBACK_MAX_ROWS,
                    &|r| filter.is_none_or(|f| match_resource_filter(r, f)),
                ),
                "resources",
            ) {
                Ok(rows) => rows,
                Err(Some(detail)) => {
                    return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                        ProblemKind::InvalidArgument,
                        detail,
                    )));
                }
                Err(None) => {
                    tracing::error!(route = "searchResources", "bounded fallback read failed");
                    return Err(());
                }
            };
            Ok(Resp::Status200_TheResourceSearchResult(page_or_400!(
                search_resources_in_memory(&rows, body.as_ref()),
                Resp
            )))
        })
        .await?
    }

    /// `POST /v2/agent-instances/{agentInstanceKey}/history/search` — search an
    /// agent instance's conversation history from the S4 read model through the
    /// shared search layer (COMMITTED-only by default).
    pub(crate) async fn search_agent_instance_history_impl(
        &self,
        path_params: &models::SearchAgentInstanceHistoryPathParams,
        body: &Option<models::AgentInstanceHistorySearchQuery>,
    ) -> Result<apis::agent_instance::SearchAgentInstanceHistoryResponse, ()> {
        use apis::agent_instance::SearchAgentInstanceHistoryResponse as Resp;

        let key: Key = match path_params.agent_instance_key.parse() {
            Ok(k) if k > 0 => k,
            _ => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(problem(
                    "Invalid agent instance key",
                    400,
                    format!(
                        "Agent instance key '{}' is not a valid key.",
                        path_params.agent_instance_key
                    ),
                )));
            }
        };

        // #4136: the history of an agent of a process the caller cannot read
        // (or of an unknown agent: fail closed) is `403`.
        let family = crate::read_authz::ReadFamily::ProcessInstance;
        let visible = self.read_scope(family).await;
        if !visible.is_all()
            && !self
                .store
                .try_agent_instance(key)
                .map_err(|_| ())?
                .is_some_and(|a| visible.admits(&a.process_definition_id))
        {
            return Ok(Resp::Status403_Forbidden(family.forbidden()));
        }

        let result = match nanobpmn_search::agent::search_agent_instance_history(
            key,
            body.as_ref(),
            |agent, statuses| self.store.try_agent_history_of(agent, statuses),
        ) {
            Ok(result) => result,
            Err(nanobpmn_search::SearchError::InvalidCursor(e)) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(
                    crate::invalid_cursor_problem(&e),
                ));
            }
            Err(_) => return Err(()),
        };
        Ok(Resp::Status200_TheAgentInstanceHistorySearchResult(result))
    }

    pub(crate) async fn search_user_tasks_impl(
        &self,
        body: &Option<models::UserTaskSearchQuery>,
    ) -> Result<apis::user_task::SearchUserTasksResponse, ()> {
        use apis::user_task::SearchUserTasksResponse as Resp;
        let visible = self.user_task_read_scope().await;
        if !visible.is_all() {
            // A restricted search may walk the whole table: scan admission on
            // a blocking worker, never a Tokio worker (#4392).
            let server = self.clone();
            let body = body.clone();
            return super::scan_blocking(move || {
                Ok(Resp::Status200_TheUserTaskSearchResult(page_or_400!(
                    nanobpmn_search::user_task::search_user_tasks_visible(
                        &server.read_source(),
                        body.as_ref(),
                        &visible,
                    ),
                    Resp
                )))
            })
            .await?;
        }
        let started = std::time::Instant::now();
        match user_tasks_layer::search(&self.read_source(), body.as_ref()) {
            Ok(Some((result, stats))) => {
                super::observe_query("searchUserTasks", &stats, started.elapsed());
                Ok(Resp::Status200_TheUserTaskSearchResult(result))
            }
            Ok(None) => {
                let server = self.clone();
                let body = body.clone();
                super::scan_blocking(move || {
                    Ok(Resp::Status200_TheUserTaskSearchResult(page_or_400!(
                        nanobpmn_search::user_task::search_user_tasks(
                            &server.read_source(),
                            body.as_ref()
                        ),
                        Resp
                    )))
                })
                .await?
            }
            Err(layer::LayerError::Cursor(e)) => Ok(Resp::Status400_TheProvidedDataIsNotValid(
                crate::invalid_cursor_problem(&e),
            )),
            Err(layer::LayerError::Read(e)) => {
                tracing::error!(route = "searchUserTasks", "user task search failed: {e}");
                Err(())
            }
        }
    }

    /// Searches variables in the read model. Each variable is reported under the
    /// `scopeKey` of the scope that holds it — the process instance for root-scope
    /// variables, or a sub-process / multi-instance body / child element instance
    /// for a nested scope (Part C hierarchical scoping).
    ///
    /// The search reads SQLite synchronously, so it runs on a blocking worker
    /// under [`variable_search_concurrency`] permits, never on a Tokio worker
    /// (#4342, the shape of `search_jobs_impl`): a slow `value` search cannot
    /// stall unrelated routes, and a search whose client disconnects while
    /// queued for a permit never runs.
    pub(crate) async fn search_variables_impl(
        &self,
        query_params: &models::SearchVariablesQueryParams,
        body: &Option<models::VariableSearchQuery>,
    ) -> Result<apis::variable::SearchVariablesResponse, ()> {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};
        static PERMITS: std::sync::OnceLock<tokio::sync::Semaphore> = std::sync::OnceLock::new();
        struct CancelOnDrop(Arc<AtomicBool>);
        impl Drop for CancelOnDrop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let cancelled = Arc::new(AtomicBool::new(false));
        let _cancel = CancelOnDrop(Arc::clone(&cancelled));
        // `truncateValues` defaults to true: long values are truncated and the
        // result flags `isTruncated`.
        let truncate = query_params.truncate_values.unwrap_or(true);
        let visible = self
            .read_scope(crate::read_authz::ReadFamily::ProcessInstance)
            .await;
        let permit = nanobpmn_read_model::hold::waiting_for(
            "a search permit",
            PERMITS
                .get_or_init(|| tokio::sync::Semaphore::new(variable_search_concurrency()))
                .acquire(),
        )
        .await
        .map_err(|_| ())?;
        let server = self.clone();
        let body = body.clone();
        // The permit moves into the blocking task, so a cancelled caller still
        // holds it until the blocking work really ends.
        tokio::task::spawn_blocking(nanobpmn_read_model::hold::propagate(move || {
            let _permit = permit;
            if cancelled.load(Ordering::SeqCst) {
                return Err(());
            }
            server.search_variables_blocking(truncate, body.as_ref(), &visible)
        }))
        .await
        .map_err(|_| ())?
    }

    /// The synchronous body of [`Self::search_variables_impl`]; call it only
    /// from a blocking worker.
    fn search_variables_blocking(
        &self,
        truncate: bool,
        body: Option<&models::VariableSearchQuery>,
        visible: &ReadScope,
    ) -> Result<apis::variable::SearchVariablesResponse, ()> {
        use apis::variable::SearchVariablesResponse as Resp;
        #[cfg(test)]
        variable_search_tests::record_search_thread();
        let started = std::time::Instant::now();
        match variables_layer::search_visible(&self.read_source(), truncate, body, visible) {
            Ok(Some((result, stats))) => {
                super::observe_query("searchVariables", &stats, started.elapsed());
                Ok(Resp::Status200_TheVariableSearchResult(result))
            }
            // What the layer cannot express (an operator or sort it does not
            // declare, offset or backward paging) takes the in-memory path,
            // which filters the read scope inside the match (#2704).
            Ok(None) => Ok(Resp::Status200_TheVariableSearchResult(page_or_400!(
                nanobpmn_search::variable::search_variables_visible(
                    &self.read_source(),
                    truncate,
                    body,
                    visible,
                ),
                Resp
            ))),
            Err(layer::LayerError::Cursor(e)) => Ok(Resp::Status400_TheProvidedDataIsNotValid(
                crate::invalid_cursor_problem(&e),
            )),
            Err(layer::LayerError::Read(ReadModelError::RowBudgetExceeded { budget })) => {
                Ok(Resp::Status400_TheProvidedDataIsNotValid(crate::rejection(
                    crate::ProblemKind::InvalidArgument,
                    variable_budget_message(budget),
                )))
            }
            Err(layer::LayerError::Read(e)) => {
                tracing::error!(route = "searchVariables", "variable search failed: {e}");
                Err(())
            }
        }
    }

    /// `POST /v2/batch-operations/search`.
    pub(crate) async fn search_batch_operations_impl(
        &self,
        body: &Option<models::BatchOperationSearchQuery>,
    ) -> Result<apis::batch_operation::SearchBatchOperationsResponse, ()> {
        use apis::batch_operation::SearchBatchOperationsResponse as Resp;
        let filter = body.as_ref().and_then(|q| q.filter.as_ref());
        // #4136: only batch operations the caller may read.
        let visible = self
            .read_scope(crate::read_authz::ReadFamily::BatchOperation)
            .await;
        let mut matched: Vec<BatchOperationRecord> = self
            .batch_operations
            .all()
            .into_iter()
            .filter(|rec| visible.admits(&rec.key.to_string()))
            .filter(|rec| match filter {
                None => true,
                Some(f) => {
                    query::match_basic_string(&f.batch_operation_key, &rec.key.to_string())
                        && query::match_batch_operation_type(
                            &f.operation_type,
                            &rec.op_type.to_string(),
                        )
                        && query::match_batch_operation_state(&f.state, &rec.state.to_string())
                        // Nano does not track a batch-operation actor, so an
                        // `actorType`/`actorId` equality filter excludes every
                        // row (honest, not silently ignored).
                        && f.actor_type.is_none()
                        && query::match_string_opt(&f.actor_id, None)
                }
            })
            .collect();

        let sort = query::sort_keys(
            body.as_ref().and_then(|q| q.sort.as_ref()),
            |r: &models::BatchOperationSearchQuerySortRequest| (r.field.clone(), r.order),
        );
        let sort_field = |field: &str| -> query::SortField<BatchOperationRecord> {
            match field {
                "state" => query::SortField::Text(|rec| rec.state.to_string()),
                "operationType" => query::SortField::Text(|rec| rec.op_type.to_string()),
                "startDate" => query::SortField::Num(|rec| rec.start_date_ms as i128),
                "endDate" => query::SortField::OptNum(|rec| rec.end_date_ms.map(|v| v as i128)),
                // Constant in Nano: `batch_operation_response` always projects
                // `actorId` / `actorType` as null (no identity layer), so every
                // row ties and the batch-key tiebreak orders them.
                "actorId" | "actorType" => query::SortField::Num(|_| 0),
                "batchOperationKey" => query::SortField::Num(|rec| rec.key as i128),
                _ => query::SortField::Num(|rec| rec.key as i128),
            }
        };
        let sort_val = |row: &BatchOperationRecord, field: &str| sort_field(field).value(row);
        query::sort_items(&mut matched, &sort, sort_val, |rec| rec.key);

        let sorted: Vec<(u64, BatchOperationRecord)> =
            matched.into_iter().map(|rec| (rec.key, rec)).collect();
        let page = page_or_400!(
            query::paginate_pinned(
                sorted,
                body.as_ref().and_then(|q| q.page.as_ref()),
                &sort,
                "batchOperationKey",
                sort_field
            ),
            Resp
        );
        let items: Vec<models::BatchOperationResponse> =
            page.items.iter().map(batch_operation_response).collect();

        Ok(Resp::Status200_TheBatchOperationSearchResult(
            models::BatchOperationSearchQueryResult::new(page.response, items),
        ))
    }

    /// `POST /v2/batch-operation-items/search`.
    pub(crate) async fn search_batch_operation_items_impl(
        &self,
        body: &Option<models::BatchOperationItemSearchQuery>,
    ) -> Result<apis::batch_operation::SearchBatchOperationItemsResponse, ()> {
        use apis::batch_operation::SearchBatchOperationItemsResponse as Resp;
        let filter = body.as_ref().and_then(|q| q.filter.as_ref());

        // #4136: only items of batch operations the caller may read.
        let visible = self
            .read_scope(crate::read_authz::ReadFamily::BatchOperation)
            .await;
        // Flatten every item across all batch operations, carrying each item's
        // owning batch key + operation type for the response projection.
        let mut matched: Vec<(
            u64,
            models::BatchOperationTypeEnum,
            BatchOperationItemRecord,
        )> = self
            .batch_operations
            .all()
            .into_iter()
            .filter(|rec| visible.admits(&rec.key.to_string()))
            .flat_map(|rec| {
                rec.items
                    .into_iter()
                    .map(move |item| (rec.key, rec.op_type, item))
            })
            .filter(|(batch_key, op_type, item)| match filter {
                None => true,
                Some(f) => {
                    let pik = item
                        .process_instance_key
                        .map(|k| k.to_string())
                        .unwrap_or_default();
                    query::match_basic_string(&f.batch_operation_key, &batch_key.to_string())
                        && query::match_basic_string(&f.item_key, &item.item_key.to_string())
                        && query::match_process_instance_key(&f.process_instance_key, &pik)
                        && query::match_batch_operation_item_state(
                            &f.state,
                            &item.state.to_string(),
                        )
                        && query::match_batch_operation_type(
                            &f.operation_type,
                            &op_type.to_string(),
                        )
                }
            })
            .collect();

        let sort = query::sort_keys(
            body.as_ref().and_then(|q| q.sort.as_ref()),
            |r: &models::BatchOperationItemSearchQuerySortRequest| (r.field.clone(), r.order),
        );
        type Row = (
            u64,
            models::BatchOperationTypeEnum,
            BatchOperationItemRecord,
        );
        let sort_field = |field: &str| -> query::SortField<Row> {
            match field {
                "state" => query::SortField::Text(|(_, _, item)| item.state.to_string()),
                "batchOperationKey" => {
                    query::SortField::Num(|(batch_key, _, _)| *batch_key as i128)
                }
                "processedDate" => query::SortField::OptNum(|(_, _, item)| {
                    item.processed_date_ms.map(|ms| ms as i128)
                }),
                "operationType" => query::SortField::Text(|(_, op_type, _)| op_type.to_string()),
                "processInstanceKey" => query::SortField::OptNum(|(_, _, item)| {
                    item.process_instance_key.map(|v| v as i128)
                }),
                "itemKey" => query::SortField::Num(|(_, _, item)| item.item_key as i128),
                _ => query::SortField::Num(|(_, _, item)| item.item_key as i128),
            }
        };
        let sort_val = |row: &Row, field: &str| sort_field(field).value(row);
        query::sort_items(
            &mut matched,
            &sort,
            sort_val,
            // No single column is unique (the same instance can appear in two
            // batches), so the cursor key is the composite (batchKey, itemKey).
            |(batch_key, _, item)| (*batch_key, item.item_key),
        );

        let sorted: Vec<((u64, u64), _)> = matched
            .into_iter()
            .map(|row| ((row.0, row.2.item_key), row))
            .collect();
        let page = page_or_400!(
            query::paginate_pinned(
                sorted,
                body.as_ref().and_then(|q| q.page.as_ref()),
                &sort,
                "",
                sort_field
            ),
            Resp
        );
        let items = page
            .items
            .iter()
            .map(|(batch_key, op_type, item)| {
                batch_operation_item_response(*batch_key, *op_type, item)
            })
            .collect();

        Ok(Resp::Status200_TheBatchOperationSearchResult(
            models::BatchOperationItemSearchQueryResult::new(page.response, items),
        ))
    }
}

/// The narrow-then-fetch driver every `remaining` route on the query layer
/// shares (epic #3641): a capped key-only count, then the page's keys
/// (keyset `LIMIT n+1`), then only those rows, each re-checked against the
/// request's filter. One implementation, so the race handling (refills,
/// the request-wide selection budget) cannot drift between routes.
pub(crate) mod layer {
    use nanobpmn_read_model::query::step_budget;
    use nanobpmn_read_model::query::{
        Allowance, Cursor, Op, PageDirection, Predicate, QuerySpec, QueryStats, ReadModelError,
        ReadOptions, ResourceDecl, RowBudget, Sort, Value,
    };
    use nanobpmn_search::query;
    use nanobpmn_search::source::ReadSource;

    /// `totalItems` is counted exactly up to this many matches; past it the
    /// response reports the cap with `hasMoreTotalItems` (Camunda's semantics
    /// for a capped total), so a count never scans the whole table.
    pub(crate) const TOTAL_CAP: usize = 10_000;

    /// Most keys fetched per statement (inside the pushdown `$in` limit).
    pub(crate) const FETCH_CHUNK: usize = 500;
    /// Upper bound on page-selection reads per search (the first plus
    /// refills after revalidation drops rows), so a stream of concurrent
    /// changes cannot make one request loop unboundedly.
    pub(crate) const MAX_REFILLS: usize = 4;
    /// Hard, request-wide bound on page-selection reads, including the
    /// refills an *empty* page may take past [`MAX_REFILLS`]. When it expires
    /// with the page still empty while the selection reports more rows, the
    /// search fails with a read-budget error instead of looping (a stream of
    /// new-then-changed rows could otherwise keep it going forever) or
    /// ending with a null cursor that silently stops the client's paging.
    pub(crate) const MAX_SELECTIONS: usize = 16;
    /// Rows an offset window skips per key selection, so the skipped rows'
    /// sort values held at once stay bounded whatever the offset.
    pub(crate) const SKIP_CHUNK: usize = 1_000;

    #[derive(Debug)]
    pub(crate) enum LayerError {
        Cursor(query::InvalidCursor),
        Read(ReadModelError),
    }

    impl From<ReadModelError> for LayerError {
        fn from(e: ReadModelError) -> Self {
            Self::Read(e)
        }
    }

    /// The canonical decimal key a string names, if any. A non-canonical
    /// spelling can never equal a projected key, so it is left to the matcher.
    pub(crate) fn canonical_key(s: &str) -> Option<i64> {
        let k: u64 = s.parse().ok()?;
        (k.to_string() == s).then_some(k as i64)
    }

    pub(crate) fn eq(field: &str, v: i64) -> Predicate {
        Predicate::new(field, Op::Eq, vec![Value::Int(v)])
    }

    pub(crate) fn no_residual(
        _: &nanobpmn_read_model::query::rusqlite::Connection,
        _: i64,
        _: &[Predicate],
    ) -> Result<bool, ReadModelError> {
        // Every predicate a route builds is declared, so the compiler pushes
        // all of them to SQL and never asks for a residual check.
        Ok(true)
    }

    /// A row's key and its value under the sort.
    pub(crate) type Position<R> = dyn Fn(&R, &Option<Sort>) -> (u64, Value);

    /// Decides a candidate the SQL filter admitted, by key, on the read
    /// connection the selection runs on (#4342): the residual for the
    /// predicates a resource does not push down.
    pub(crate) type Residual<'a> = dyn Fn(&nanobpmn_read_model::query::rusqlite::Connection, i64) -> Result<bool, ReadModelError>
        + 'a;

    /// One served page: its rows, the capped count and whether it was capped.
    pub(crate) struct Served<R> {
        pub(crate) rows: Vec<R>,
        pub(crate) total: i64,
        pub(crate) has_more_total: bool,
        pub(crate) stats: QueryStats,
    }

    /// The request's filter as declared predicates, its sort, the decoded
    /// forward-keyset window, and the row accessors the driver needs.
    pub(crate) struct Request<'a, R> {
        pub(crate) resource: &'a ResourceDecl,
        pub(crate) predicates: Vec<Predicate>,
        pub(crate) sort: Option<Sort>,
        pub(crate) after: Option<u64>,
        /// See [`WindowRequest::pinned`].
        pub(crate) pinned: Option<Vec<Value>>,
        pub(crate) limit: usize,
        /// The rows of `keys`, in `keys` order (vanished keys skipped).
        pub(crate) fetch: &'a dyn Fn(&[u64]) -> Vec<R>,
        /// Whether a fetched row still matches the request's filter.
        pub(crate) keep: &'a dyn Fn(&R) -> bool,
        /// The row's key and its value under `sort` (the cursor position).
        pub(crate) position: &'a Position<R>,
        /// The residual check, when some predicate is not pushed down.
        /// `None`: every predicate is SQL and no row is re-read to decide.
        pub(crate) residual: Option<&'a Residual<'a>>,
        /// The candidate rows each selection may read (each read fails with
        /// [`ReadModelError::RowBudgetExceeded`] past it; a count past it
        /// reports a lower bound). Independent of `residual` (#4342): a
        /// SQL-exact filter with sparse matches needs the scan allowance
        /// without a residual. `None`: the default page-sized budgets.
        pub(crate) scan_budget: Option<usize>,
    }

    /// Runs `req`: count, then select and fetch the page (with bounded
    /// refills when revalidation drops rows). The single-sort, forward-keyset
    /// form of [`serve_window`].
    pub(crate) fn serve<S: ReadSource + ?Sized, R>(
        store: &S,
        req: Request<'_, R>,
    ) -> Result<Served<R>, LayerError> {
        let Request {
            resource,
            predicates,
            sort,
            after,
            pinned,
            limit,
            fetch,
            keep,
            position,
            residual,
            scan_budget,
        } = req;
        let position = |r: &R| {
            let (key, value) = position(r, &sort);
            (key, vec![value])
        };
        serve_window(
            store,
            WindowRequest {
                resource,
                predicates,
                sort: sort.clone().into_iter().collect(),
                window: Window::After(after),
                pinned,
                limit,
                fetch,
                keep,
                position: &position,
                residual,
                scan_budget,
            },
        )
    }

    /// Which page of the sorted matches a request reads (the in-memory
    /// `paginate` window).
    pub(crate) type Window = query::PageWindow<u64>;

    /// [`Request`] with every sort criterion and any page window.
    pub(crate) struct WindowRequest<'a, R> {
        pub(crate) resource: &'a ResourceDecl,
        pub(crate) predicates: Vec<Predicate>,
        /// The sort criteria, in order (empty: key order).
        pub(crate) sort: Vec<Sort>,
        pub(crate) window: Window,
        /// The sort values the request's cursor pinned, one per criterion
        /// (#4718): the walk resumes from them, not from the cursor row's
        /// current ones. `None` (a key-only cursor): the row is looked up.
        pub(crate) pinned: Option<Vec<Value>>,
        pub(crate) limit: usize,
        /// The rows of `keys`, in `keys` order (vanished keys skipped).
        pub(crate) fetch: &'a dyn Fn(&[u64]) -> Vec<R>,
        /// Whether a fetched row still matches the request's filter.
        pub(crate) keep: &'a dyn Fn(&R) -> bool,
        /// The row's key and its values under `sort`, one per criterion
        /// (with no sort, the key itself): the cursor position.
        pub(crate) position: &'a dyn Fn(&R) -> (u64, Vec<Value>),
        /// See [`Request::residual`].
        pub(crate) residual: Option<&'a Residual<'a>>,
        /// See [`Request::scan_budget`].
        pub(crate) scan_budget: Option<usize>,
    }

    /// Runs `req`: count, skip an offset window's leading rows (key-only),
    /// then select and fetch the page (with bounded refills when
    /// revalidation drops rows), walking backwards for a `before` window.
    pub(crate) fn serve_window<S: ReadSource + ?Sized, R>(
        store: &S,
        req: WindowRequest<'_, R>,
    ) -> Result<Served<R>, LayerError> {
        let WindowRequest {
            resource,
            predicates,
            sort,
            window,
            pinned,
            limit,
            fetch,
            keep,
            position,
            residual,
            scan_budget,
        } = req;
        // On a split store every read of the request sees one snapshot (ADR
        // 0075, Q5), so a row is served in the version it was selected in.
        let _snapshot = store.pin();
        let mut decide = |c: &nanobpmn_read_model::query::rusqlite::Connection,
                          k: i64,
                          p: &[Predicate]|
         -> Result<bool, ReadModelError> {
            match residual {
                Some(r) => r(c, k),
                None => no_residual(c, k, p),
            }
        };
        let (direction, anchor) = match window {
            Window::After(a) => (PageDirection::After, a.map(|k| (k, "after"))),
            Window::Before(k) => (PageDirection::Before, Some((k, "before"))),
            Window::Offset(_) => (PageDirection::After, None),
        };
        // A cursor resumes from its pinned position; a key-only one from its
        // row's current position, and is rejected when that row is gone or
        // outside the filter (as `paginate_pinned` does in memory).
        let anchor_key = anchor.map(|(k, _)| k);
        let pinned = anchor.zip(pinned).and_then(|((k, _), sort_values)| {
            query::seekable(
                resource,
                &sort,
                Cursor {
                    sort_values,
                    key: k as i64,
                },
            )
        });
        let mut cursor = match anchor {
            None => None,
            Some(_) if pinned.is_some() => pinned,
            Some((k, field)) => {
                let Some(row) = fetch(&[k]).pop().filter(|r| keep(r)) else {
                    return Err(LayerError::Cursor(query::InvalidCursor { field }));
                };
                let (key, sort_values) = position(&row);
                Some(Cursor {
                    sort_values,
                    key: key as i64,
                })
            }
        };
        let budget = |want: usize| RowBudget(scan_budget.unwrap_or(0).max(want.saturating_add(2)));
        // The same over the files of a split store: one allowance for the
        // total and one for everything the page reads.
        let allowance_of = |want: usize| match scan_budget {
            Some(_) => Allowance::for_rows(budget(want).0),
            None => Allowance::for_files(budget(want).0),
        };
        let mut split = allowance_of(limit);

        // Count: key-only, capped. Running out of the budget is not an error
        // where a count can cost more than its rows (a scan budget, or the
        // files of a split store): the page below still answers, and the total
        // is then reported as a lower bound.
        let bounded = scan_budget.is_some() || store.is_split();
        let count_spec = QuerySpec {
            predicates: predicates.clone(),
            limit: TOTAL_CAP,
            ..QuerySpec::default()
        };
        let counted = store.select_keys(
            resource,
            &count_spec,
            ReadOptions {
                budget: budget(TOTAL_CAP),
                explain: false,
                split: Some(allowance_of(TOTAL_CAP)),
            },
            &mut decide,
        );
        let (counted, mut stats) = match counted {
            Ok((page, stats)) => (Some(page), stats),
            Err(ReadModelError::RowBudgetExceeded { .. }) if bounded => {
                (None, QueryStats::default())
            }
            Err(e) => return Err(e.into()),
        };
        let add = |stats: &mut QueryStats, page_stats: &QueryStats| {
            stats.rows_scanned += page_stats.rows_scanned;
            stats.statements += page_stats.statements;
            stats.vm_steps += page_stats.vm_steps;
            stats.planning_steps += page_stats.planning_steps;
            stats.fullscan_steps += page_stats.fullscan_steps;
        };

        // An offset window first walks past its leading rows, selecting keys
        // only (none is fetched), and resumes after the last one skipped. It
        // skips in bounded chunks, keeping only the last cursor, so a large
        // offset never holds every skipped row's sort values in memory. The
        // chunks share one cumulative scan allowance: a client-chosen offset
        // never raises the configured budget.
        let mut skipped_all = false;
        if let Window::Offset(skip) = window
            && skip > 0
            && limit > 0
        {
            let mut left_to_skip = skip;
            // The allowance's floor is the page's own (as for the page's
            // selection below), never the offset.
            let mut allowance = scan_budget.map(|b| b.max(limit.saturating_add(2)));
            // Each selection arms its own SQLite execution allowance, so the
            // chunks also share one cumulative VM-step allowance: an
            // unindexed sort re-sorting the table per chunk cannot spend more
            // than one selection of the scan budget would (overshooting by at
            // most one chunk's minimum).
            let mut steps_allowance = allowance
                .map(|a| step_budget::steps_for_rows(u64::try_from(a).unwrap_or(u64::MAX)));
            while left_to_skip > 0 {
                let chunk = left_to_skip.min(SKIP_CHUNK);
                let chunk_budget = match allowance {
                    Some(_) if steps_allowance == Some(0) => {
                        return Err(LayerError::Read(ReadModelError::RowBudgetExceeded {
                            budget: scan_budget.unwrap_or(0),
                        }));
                    }
                    Some(0) => {
                        return Err(LayerError::Read(ReadModelError::RowBudgetExceeded {
                            budget: scan_budget.unwrap_or(0),
                        }));
                    }
                    // The chunk's own execution allowance never exceeds what
                    // is left of the shared one: its row budget is capped by
                    // the remaining VM steps.
                    Some(a) => {
                        let by_steps =
                            steps_allowance.map_or(u64::MAX, |s| s / step_budget::STEPS_PER_ROW);
                        let capped = a.min(usize::try_from(by_steps).unwrap_or(usize::MAX));
                        if capped == 0 {
                            return Err(LayerError::Read(ReadModelError::RowBudgetExceeded {
                                budget: scan_budget.unwrap_or(0),
                            }));
                        }
                        capped
                    }
                    None => chunk.saturating_add(2),
                };
                let spec = QuerySpec {
                    predicates: predicates.clone(),
                    sort: sort.clone(),
                    cursor: cursor.clone(),
                    direction: PageDirection::After,
                    limit: chunk,
                };
                let (page, page_stats) = store
                    .select_keys(
                        resource,
                        &spec,
                        ReadOptions {
                            budget: RowBudget(chunk_budget),
                            explain: false,
                            split: Some(split),
                        },
                        &mut decide,
                    )
                    .map_err(|e| match e {
                        ReadModelError::RowBudgetExceeded { .. } => {
                            ReadModelError::RowBudgetExceeded {
                                budget: scan_budget.unwrap_or(chunk_budget),
                            }
                        }
                        e => e,
                    })?;
                add(&mut stats, &page_stats);
                split.charge(&page_stats);
                if let Some(a) = allowance.as_mut() {
                    *a = a.saturating_sub(
                        usize::try_from(page_stats.rows_scanned).unwrap_or(usize::MAX),
                    );
                }
                if let Some(s) = steps_allowance.as_mut() {
                    // An overrun is rejected even on the final chunk, not
                    // only before the next one. Choosing a plan is no part
                    // of what the chunks may spend.
                    let spent = page_stats.executed_steps();
                    if spent > *s {
                        return Err(LayerError::Read(ReadModelError::RowBudgetExceeded {
                            budget: scan_budget.unwrap_or(0),
                        }));
                    }
                    *s -= spent;
                }
                left_to_skip = left_to_skip.saturating_sub(page.items.len());
                match page.last {
                    Some(last) if page.has_more => cursor = Some(last),
                    _ => {
                        skipped_all = true;
                        break;
                    }
                }
            }
        }

        // Narrow: the page's keys, then fetch only their rows. Key selection
        // and the fetch are separate reads, so a row can change in between.
        // Every fetched row is re-checked against the request's filter and a
        // row that no longer matches is dropped, never served in a state the
        // filter excludes. When that leaves the page short while the selection
        // had more rows, selection resumes after the last selected row
        // (before the first, walking backwards; bounded refill reads), so a
        // revalidation drop never ends paging early with a null cursor.
        let mut rows: Vec<R> = Vec::new();
        let mut refills = 0usize;
        // The refill cap bounds reads for a short page, but never applies to
        // an empty one: a page that ends empty has no row to carry the end
        // cursor (a cursor must name a live matching row), so the client
        // would stop paging while matching rows remain. Each refill resumes
        // strictly beyond the previous selection, so this always terminates.
        let mut exhausted = false;
        // Keys already on the page, plus the request's anchor: a row whose
        // sort value changed between refills can be selected again at its
        // new position, and must never be served twice (or beside its own
        // cursor).
        let mut served: std::collections::HashSet<u64> = anchor_key.into_iter().collect();
        while !skipped_all
            && limit > 0
            && rows.len() < limit
            && (refills < MAX_REFILLS || rows.is_empty())
        {
            if refills >= MAX_SELECTIONS {
                exhausted = true;
                break;
            }
            refills += 1;
            let want = limit - rows.len();
            let spec = QuerySpec {
                predicates: predicates.clone(),
                sort: sort.clone(),
                cursor: cursor.clone(),
                direction,
                limit: want,
            };
            let (page, page_stats) = store.select_keys(
                resource,
                &spec,
                ReadOptions {
                    budget: budget(want),
                    explain: false,
                    split: Some(split),
                },
                &mut decide,
            )?;
            add(&mut stats, &page_stats);
            split.charge(&page_stats);
            let keys: Vec<u64> = page.items.into_iter().map(|k| k as u64).collect();
            let fetched = fetch(&keys);
            stats.rows_scanned += fetched.len() as u64;
            // A row whose sort position changed between selection and fetch
            // is dropped like a row that left the filter: serving it at its
            // selected slot would break the page's order.
            let selected: std::collections::HashMap<i64, &[Value]> = page
                .rows
                .iter()
                .map(|c| (c.key, c.sort_values.as_slice()))
                .collect();
            let mut moved = false;
            let mut kept: Vec<R> = Vec::new();
            for r in fetched {
                let (key, values) = position(&r);
                if !keep(&r) || served.contains(&key) {
                    continue;
                }
                if sort.is_empty()
                    || selected
                        // The same key mapping the cursor uses.
                        .get(&(key as i64))
                        .is_some_and(|s| *s == values.as_slice())
                {
                    kept.push(r);
                } else {
                    moved = true;
                }
            }
            // A still-matching row moved between selection and fetch on the
            // terminal selection: nothing later would pick it up at its new
            // position, so reselect this slice from the same cursor
            // (bounded by MAX_SELECTIONS) instead of ending the page short.
            if moved && !page.has_more {
                continue;
            }
            // Resume from the selection's own retained cursor (its last
            // selected position in the walk direction), which survives rows
            // changed or deleted between selection and fetch.
            for r in &kept {
                served.insert(position(r).0);
            }
            let next = match direction {
                PageDirection::After => {
                    rows.extend(kept);
                    page.last.clone()
                }
                PageDirection::Before => {
                    let mut earlier: Vec<R> = kept;
                    earlier.append(&mut rows);
                    rows = earlier;
                    page.first.clone()
                }
            };
            if !page.has_more || next.is_none() {
                break;
            }
            cursor = next;
        }
        if exhausted && rows.is_empty() {
            return Err(LayerError::Read(ReadModelError::RowBudgetExceeded {
                budget: MAX_SELECTIONS,
            }));
        }
        stats.rows_returned = rows.len() as u64;
        let (total, has_more_total) = match counted {
            Some(c) => (c.items.len() as i64, c.has_more),
            // The count ran out of budget: at least the page's rows match.
            None => (rows.len() as i64, true),
        };
        Ok(Served {
            rows,
            total,
            has_more_total,
            stats,
        })
    }

    /// The rows of `keys` read by `read` in chunks, returned in `keys` order
    /// (a key whose row vanished since the narrow phase is skipped).
    pub(crate) fn fetch_in_order<R>(
        keys: &[u64],
        key_of: fn(&R) -> u64,
        read: impl Fn(Vec<u64>) -> Vec<R>,
    ) -> Vec<R> {
        let mut out = Vec::with_capacity(keys.len());
        for chunk in keys.chunks(FETCH_CHUNK) {
            let mut rows: std::collections::HashMap<u64, R> = read(chunk.to_vec())
                .into_iter()
                .map(|r| (key_of(&r), r))
                .collect();
            out.extend(chunk.iter().filter_map(|k| rows.remove(k)));
        }
        out
    }
}

/// `searchIncidents` on the read-model query layer (epic #3641): the filter is
/// compiled to SQL (`WHERE` / `ORDER BY` / keyset `LIMIT n+1`) over the
/// declared [`INCIDENTS`](nanobpmn_read_model::query::resources::remaining::INCIDENTS)
/// fields, keys are narrowed first and only the returned page's rows are
/// fetched (the shared [`layer`] driver). A request the layer cannot answer
/// exactly (a filter operator or sort it does not declare, an offset past
/// the first page) yields `None`, and the handler keeps the in-memory
/// pipeline for it, so every response matches that pipeline (pinned by the
/// differential tests below).
pub(crate) mod incidents_layer {
    use nanobpmn_read_model::query::resources::remaining::{
        INCIDENT_STATE_ACTIVE, INCIDENT_STATE_RESOLVED, INCIDENTS,
    };
    use nanobpmn_read_model::query::{Predicate, QueryStats, Sort, Value};
    use nanobpmn_read_model::{IncidentRow, RowPushdown};
    use nanobpmn_search::source::ReadSource;
    use nanobpmn_search::{incident, models, query};

    pub(crate) use super::layer::LayerError;
    use super::layer::{self, canonical_key, eq};
    #[cfg(test)]
    pub(crate) use super::layer::{MAX_REFILLS, MAX_SELECTIONS, TOTAL_CAP};

    /// The filter as layer predicates, or `None` when some part of it is not
    /// exactly expressible (the in-memory matcher then answers the request).
    /// Destructured without `..`: a new filter field must be classified here.
    pub(crate) fn predicates(f: &models::IncidentFilter) -> Option<Vec<Predicate>> {
        let models::IncidentFilter {
            process_definition_id,
            error_type,
            error_message,
            element_id,
            creation_time,
            state,
            tenant_id,
            incident_key,
            process_definition_key,
            process_instance_key,
            element_instance_key,
            job_key,
        } = f;
        if process_definition_id.is_some()
            || error_type.is_some()
            || error_message.is_some()
            || element_id.is_some()
            || creation_time.is_some()
            || process_definition_key.is_some()
            || job_key.is_some()
        {
            return None;
        }
        let mut preds = Vec::new();
        match tenant_id {
            None => {}
            Some(models::StringFilterProperty::String(t)) if t == "<default>" => {}
            Some(_) => return None,
        }
        match incident_key {
            None => {}
            Some(models::BasicStringFilterProperty::String(s)) => {
                preds.push(eq("incidentKey", canonical_key(s)?))
            }
            Some(_) => return None,
        }
        match process_instance_key {
            None => {}
            Some(models::ProcessInstanceKeyFilterProperty::ProcessInstanceKey(k)) => {
                preds.push(eq("processInstanceKey", canonical_key(&k.0)?))
            }
            Some(_) => return None,
        }
        match element_instance_key {
            None => {}
            Some(models::ElementInstanceKeyFilterProperty::ElementInstanceKey(k)) => {
                preds.push(eq("elementInstanceKey", canonical_key(&k.0)?))
            }
            Some(_) => return None,
        }
        match state {
            None => {}
            Some(models::IncidentStateFilterProperty::IncidentStateEnum(e)) => {
                let code = match e {
                    models::IncidentStateEnum::Active => INCIDENT_STATE_ACTIVE,
                    models::IncidentStateEnum::Resolved => INCIDENT_STATE_RESOLVED,
                    _ => return None,
                };
                preds.push(eq("state", code));
            }
            Some(_) => return None,
        }
        Some(preds)
    }

    /// The request's sort list, as the in-memory pipeline reads it.
    fn sort_list(body: Option<&models::IncidentSearchQuery>) -> Vec<query::SortKey> {
        query::sort_keys(
            body.and_then(|q| q.sort.as_ref()),
            |r: &models::IncidentSearchQuerySortRequest| (r.field.clone(), r.order),
        )
    }

    /// The single sort, if the layer serves it exactly. No sort (and
    /// `incidentKey` ascending) is key order.
    fn sort(body: Option<&models::IncidentSearchQuery>) -> Option<Option<Sort>> {
        let keys = sort_list(body);
        match keys.as_slice() {
            [] => Some(None),
            [k] => match k.field.as_str() {
                "incidentKey" if !k.descending => Some(None),
                "incidentKey" | "processInstanceKey" | "elementInstanceKey" | "creationTime" => {
                    Some(Some(Sort {
                        field: k.field.clone(),
                        descending: k.descending,
                    }))
                }
                // Honoured by the in-memory pipeline (`incident_sort_val`),
                // which `None` routes the search to.
                "state"
                | "errorType"
                | "elementId"
                | "jobKey"
                | "processDefinitionId"
                | "processDefinitionKey"
                | "tenantId" => None,
                _ => None,
            },
            _ => None,
        }
    }

    fn sort_value(row: &IncidentRow, sort: &Option<Sort>) -> Value {
        let v = match sort.as_ref().map(|s| s.field.as_str()) {
            Some("processInstanceKey") => row.instance_key,
            Some("elementInstanceKey") => row.element_instance_key,
            Some("creationTime") => row.created_at_ms,
            _ => row.key,
        };
        Value::Int(v as i64)
    }

    fn fetch<S: ReadSource + ?Sized>(store: &S, keys: &[u64]) -> Vec<IncidentRow> {
        layer::fetch_in_order(
            keys,
            |r: &IncidentRow| r.key,
            |keys| {
                store.incidents_matching(&RowPushdown {
                    keys: Some(keys),
                    ..RowPushdown::default()
                })
            },
        )
    }

    /// Runs the search on the layer, or `None` for the in-memory pipeline.
    pub(crate) fn search<S: ReadSource + ?Sized>(
        store: &S,
        body: Option<&models::IncidentSearchQuery>,
    ) -> Result<Option<(models::IncidentSearchQueryResult, QueryStats)>, LayerError> {
        let filter = body.and_then(|q| q.filter.as_ref());
        let Some(predicates) = filter.map_or(Some(Vec::new()), predicates) else {
            return Ok(None);
        };
        let Some(sort) = sort(body) else {
            return Ok(None);
        };
        // Forward keyset paging (and the first positional page); backward or
        // offset paging stays on the in-memory pipeline.
        let Some((after, limit)) = query::keyset_window::<u64>(body.and_then(|q| q.page.as_ref()))
            .map_err(LayerError::Cursor)?
        else {
            return Ok(None);
        };
        let keys = sort_list(body);
        let served = layer::serve(
            store,
            layer::Request {
                resource: &INCIDENTS,
                predicates,
                sort,
                after,
                pinned: query::pinned_values(
                    body.and_then(|q| q.page.as_ref()),
                    &keys,
                    incident::incident_sort_field,
                ),
                limit,
                fetch: &|keys| fetch(store, keys),
                keep: &|r| filter.is_none_or(|f| incident::match_incident_filter(r, f)),
                position: &|r, sort| (r.key, sort_value(r, sort)),
                residual: None,
                scan_budget: None,
            },
        )?;
        let rows = served.rows;
        let mut response = query::pinned_page_response(
            served.total,
            &keys,
            "incidentKey",
            &rows,
            |r| r.key,
            incident::incident_sort_val,
        );
        response.has_more_total_items = served.has_more_total;
        let items = rows.iter().map(incident::incident_result).collect();
        Ok(Some((
            models::IncidentSearchQueryResult::new(response, items),
            served.stats,
        )))
    }
}

/// `searchUserTasks` on the read-model query layer (#3878): the same shape as
/// [`incidents_layer`] over the declared
/// [`USER_TASKS`](nanobpmn_read_model::query::resources::remaining::USER_TASKS)
/// fields. Pushed: `userTaskKey`, `processInstanceKey`, `elementInstanceKey`,
/// `state` and a non-empty `assignee` equality, sorted by key or
/// `creationDate`. Everything else (variable, suspension, date, candidate
/// and `$or` filters, other sorts, offset or backward paging) yields `None`
/// and the in-memory pipeline answers it.
pub(crate) mod user_tasks_layer {
    use nanobpmn_read_model::query::resources::remaining::{
        USER_TASK_STATE_CANCELED, USER_TASK_STATE_COMPLETED, USER_TASK_STATE_CREATED, USER_TASKS,
    };
    use nanobpmn_read_model::query::{Op, Predicate, QueryStats, Sort, Value};
    use nanobpmn_read_model::{RootResolver, RowPushdown, UserTaskRow};
    use nanobpmn_search::source::ReadSource;
    use nanobpmn_search::user_task::{
        UserTaskVariableIndex, match_user_task_filter, user_task_result,
    };
    use nanobpmn_search::{models, query};

    use super::layer::{self, LayerError, canonical_key, eq};

    /// The filter as layer predicates, or `None` when some part of it is not
    /// exactly expressible. Destructured without `..`: a new filter field
    /// must be classified here.
    pub(crate) fn predicates(f: &models::UserTaskFilter) -> Option<Vec<Predicate>> {
        let models::UserTaskFilter {
            state,
            is_suspended,
            assignee,
            business_id,
            priority,
            element_id,
            name,
            candidate_group,
            candidate_user,
            tenant_id,
            process_definition_id,
            creation_date,
            completion_date,
            follow_up_date,
            due_date,
            process_instance_variables,
            local_variables,
            user_task_key,
            process_definition_key,
            process_instance_key,
            element_instance_key,
            tags,
            dollar_or,
        } = f;
        if is_suspended.is_some()
            || business_id.is_some()
            || priority.is_some()
            || element_id.is_some()
            || name.is_some()
            || candidate_group.is_some()
            || candidate_user.is_some()
            || process_definition_id.is_some()
            || creation_date.is_some()
            || completion_date.is_some()
            || follow_up_date.is_some()
            || due_date.is_some()
            || process_instance_variables.is_some()
            || local_variables.is_some()
            || process_definition_key.is_some()
            || tags.is_some()
            || dollar_or.as_ref().is_some_and(|o| !o.is_empty())
        {
            return None;
        }
        let process_instance_key_set = process_instance_key.is_some();
        let assignee_set = assignee.is_some();
        let bounded_by_key = user_task_key.is_some() || element_instance_key.is_some();
        let mut preds = Vec::new();
        match tenant_id {
            None => {}
            Some(models::StringFilterProperty::String(t)) if t == "<default>" => {}
            Some(_) => return None,
        }
        if let Some(k) = user_task_key {
            preds.push(eq("userTaskKey", canonical_key(&k.0)?));
        }
        match process_instance_key {
            None => {}
            Some(models::ProcessInstanceKeyFilterProperty::ProcessInstanceKey(k)) => {
                preds.push(eq("processInstanceKey", canonical_key(&k.0)?))
            }
            Some(_) => return None,
        }
        if let Some(k) = element_instance_key {
            preds.push(eq("elementInstanceKey", canonical_key(&k.0)?));
        }
        match state {
            None => {}
            Some(models::UserTaskStateFilterProperty::UserTaskStateEnum(e)) => {
                let code = match e {
                    models::UserTaskStateEnum::Created => USER_TASK_STATE_CREATED,
                    models::UserTaskStateEnum::Completed => USER_TASK_STATE_COMPLETED,
                    models::UserTaskStateEnum::Canceled => USER_TASK_STATE_CANCELED,
                    _ => return None,
                };
                preds.push(eq("state", code));
            }
            Some(_) => return None,
        }
        match assignee {
            None => {}
            // An empty assignee matches the unassigned (NULL) rows in the
            // matcher, which a SQL equality never does.
            Some(models::StringFilterProperty::String(a)) if !a.is_empty() => preds.push(
                Predicate::new("assignee", Op::Eq, vec![Value::Text(a.clone())]),
            ),
            Some(_) => return None,
        }
        // No index leads with both `instance_key` and `assignee`, so an
        // instance + assignee intersection would walk one side's whole
        // population filtering the other (and can exhaust the execution
        // budget) unless a task or element-instance key bounds it: defer it.
        if process_instance_key_set && assignee_set && !bounded_by_key {
            return None;
        }
        Some(preds)
    }

    /// The request's sort list, as the in-memory pipeline reads it.
    fn sort_list(body: Option<&models::UserTaskSearchQuery>) -> Vec<query::SortKey> {
        query::sort_keys(
            body.and_then(|q| q.sort.as_ref()),
            |r: &models::UserTaskSearchQuerySortRequest| (r.field.clone(), r.order),
        )
    }

    /// The single sort, if the layer serves it exactly: none (key order) or
    /// `creationDate`.
    fn sort(body: Option<&models::UserTaskSearchQuery>) -> Option<Option<Sort>> {
        let keys = sort_list(body);
        match keys.as_slice() {
            [] => Some(None),
            [k] if k.field == "creationDate" => Some(Some(Sort {
                field: k.field.clone(),
                descending: k.descending,
            })),
            // Honoured by the in-memory pipeline (`user_task_sort_val`).
            _ => None,
        }
    }

    fn sort_value(row: &UserTaskRow, sort: &Option<Sort>) -> Value {
        match sort.as_ref().map(|s| s.field.as_str()) {
            // Stored saturated, so the clamped mapper value is the SQL value.
            Some("creationDate") => Value::Int(row.created_at_ms as i64),
            _ => Value::Int(row.key as i64),
        }
    }

    fn fetch<S: ReadSource + ?Sized>(store: &S, keys: &[u64]) -> Vec<UserTaskRow> {
        layer::fetch_in_order(
            keys,
            |r: &UserTaskRow| r.key,
            |keys| {
                store.user_tasks_matching(&RowPushdown {
                    keys: Some(keys),
                    ..RowPushdown::default()
                })
            },
        )
    }

    /// Runs the search on the layer, or `None` for the in-memory pipeline.
    pub(crate) fn search<S: ReadSource + ?Sized>(
        store: &S,
        body: Option<&models::UserTaskSearchQuery>,
    ) -> Result<Option<(models::UserTaskSearchQueryResult, QueryStats)>, LayerError> {
        let filter = body.and_then(|q| q.filter.as_ref());
        let Some(predicates) = filter.map_or(Some(Vec::new()), predicates) else {
            return Ok(None);
        };
        let Some(sort) = sort(body) else {
            return Ok(None);
        };
        let Some((after, limit)) = query::keyset_window::<u64>(body.and_then(|q| q.page.as_ref()))
            .map_err(LayerError::Cursor)?
        else {
            return Ok(None);
        };
        // No pushed filter references variables or suspension, so the
        // matcher needs no variable index.
        let vars = UserTaskVariableIndex::default();
        let keys = sort_list(body);
        let served = layer::serve(
            store,
            layer::Request {
                resource: &USER_TASKS,
                predicates,
                sort,
                after,
                pinned: query::pinned_values(
                    body.and_then(|q| q.page.as_ref()),
                    &keys,
                    nanobpmn_search::user_task::user_task_sort_field,
                ),
                limit,
                fetch: &|keys| fetch(store, keys),
                keep: &|r| filter.is_none_or(|f| match_user_task_filter(r, f, &vars)),
                position: &|r, sort| (r.key, sort_value(r, sort)),
                residual: None,
                scan_budget: None,
            },
        )?;
        let rows = served.rows;
        let mut response = query::pinned_page_response(
            served.total,
            &keys,
            "userTaskKey",
            &rows,
            |r| r.key,
            nanobpmn_search::user_task::user_task_sort_val,
        );
        response.has_more_total_items = served.has_more_total;
        let roots = RootResolver::new(|k| store.process_instance(k));
        let items = rows.iter().map(|t| user_task_result(t, &roots)).collect();
        Ok(Some((
            models::UserTaskSearchQueryResult::new(response, items),
            served.stats,
        )))
    }
}

/// `searchVariables` on the read-model query layer (#4137): the same shape
/// as [`incidents_layer`] over the declared
/// [`VARIABLES`](nanobpmn_read_model::query::resources::remaining::VARIABLES)
/// fields (#4364). Pushed: `$eq`, `$neq`, `$in` and `$notIn` (and `$exists`)
/// on `variableKey`, `processInstanceKey`, `scopeKey` and `name`, a plain,
/// `$eq` or `$in` `value` (#4342), a caller's read scope as an indexed `$in`
/// on the process id, every sort (several criteria, either direction) and
/// forward, backward and offset paging. `$like`, the other `value`
/// operators, `isTruncated` and an oversized list are a residual: the full
/// matcher decides each candidate SQL admits, under [`VALUE_SCAN_BUDGET`]. A
/// `tenantId` other than `<default>` yields `None` (the in-memory pipeline
/// answers it); so does a search whose sort, paging or read scope runs past
/// the budget while its filter needs no residual, as the in-memory pipeline
/// answered every such search before (#4364).
pub(crate) mod variables_layer {
    use nanobpmn_engine_core::identity::read_scope::ReadScope;
    use nanobpmn_read_model::PUSHDOWN_MAX_IN;
    use nanobpmn_read_model::query::resources::remaining::VARIABLES;
    use nanobpmn_read_model::query::{Op, Predicate, QueryStats, ReadModelError, Sort, Value};
    use nanobpmn_read_model::{ReadStore, VariablePushdown, VariableRow};
    use nanobpmn_search::source::ReadSource;
    use nanobpmn_search::variable::{match_variable_filter, variable_search_result};
    use nanobpmn_search::{models, query};

    use super::layer::{self, LayerError, Window, canonical_key};

    /// Candidate rows one residual selection may read (#4342): a `value`,
    /// `isTruncated` or `$like` search that would read more fails with a
    /// 400 asking the caller to narrow it, instead of scanning the store.
    pub(crate) const VALUE_SCAN_BUDGET: usize = 200_000;

    /// A predicate no resource field pushes down (`value` declares only
    /// `$eq`/`$in`), so the compiler hands it to the residual, which runs
    /// the full matcher. It marks a search whose filter or read scope SQL
    /// cannot decide exactly; `value` is `NOT NULL`, so it is always true.
    pub(crate) fn residual_marker() -> Predicate {
        Predicate::new("value", Op::IsNotNull, Vec::new())
    }

    /// A predicate no row satisfies (an empty `$in` compiles to SQL `0`).
    fn nothing(field: &str) -> Predicate {
        Predicate::new(field, Op::In, Vec::new())
    }

    /// One field's operators (`Ops` of the matcher, whose conjunction every
    /// stored, never-absent value must satisfy) as SQL predicates, with
    /// `conv` mapping an operand to the column's value (`None`: no stored
    /// value can equal it, e.g. a non-canonical key spelling). Returns
    /// whether SQL decides them exactly: a `$like`, or a list past
    /// [`PUSHDOWN_MAX_IN`] (which would overflow SQLite's binds), pushes
    /// nothing and is left to the residual matcher.
    #[allow(clippy::too_many_arguments)]
    fn field_predicates(
        field: &str,
        eq: Option<&String>,
        neq: Option<&String>,
        exists: Option<bool>,
        in_: Option<&Vec<String>>,
        not_in: Option<&Vec<String>>,
        like: bool,
        conv: fn(&str) -> Option<Value>,
        out: &mut Vec<Predicate>,
    ) -> bool {
        let mut exact = !like;
        if exists == Some(false) {
            out.push(nothing(field));
        }
        if let Some(e) = eq {
            out.push(match conv(e) {
                Some(v) => Predicate::new(field, Op::Eq, vec![v]),
                None => nothing(field),
            });
        }
        if let Some(v) = neq.and_then(|n| conv(n)) {
            out.push(Predicate::new(field, Op::Neq, vec![v]));
        }
        if let Some(list) = in_ {
            if list.len() <= PUSHDOWN_MAX_IN {
                let values = list.iter().filter_map(|s| conv(s)).collect();
                out.push(Predicate::new(field, Op::In, values));
            } else {
                exact = false;
            }
        }
        if let Some(list) = not_in {
            if list.len() <= PUSHDOWN_MAX_IN {
                let values: Vec<Value> = list.iter().filter_map(|s| conv(s)).collect();
                if !values.is_empty() {
                    out.push(Predicate::new(field, Op::NotIn, values));
                }
            } else {
                exact = false;
            }
        }
        exact
    }

    fn key_value(s: &str) -> Option<Value> {
        canonical_key(s).map(Value::Int)
    }

    fn text_value(s: &str) -> Option<Value> {
        Some(Value::Text(s.to_owned()))
    }

    /// An advanced key filter's operators, by [`field_predicates`].
    /// Destructured without `..`: a new operator must be classified here.
    macro_rules! key_predicates {
        ($field:expr, $a:expr, $ty:path, $out:expr) => {{
            let $ty {
                dollar_eq,
                dollar_neq,
                dollar_exists,
                dollar_in,
                dollar_not_in,
            } = $a;
            let in_: Option<Vec<String>> = dollar_in
                .as_ref()
                .map(|l| l.iter().map(|k| k.0.clone()).collect());
            let not_in: Option<Vec<String>> = dollar_not_in
                .as_ref()
                .map(|l| l.iter().map(|k| k.0.clone()).collect());
            field_predicates(
                $field,
                dollar_eq.as_ref().map(|k| &k.0),
                dollar_neq.as_ref().map(|k| &k.0),
                *dollar_exists,
                in_.as_ref(),
                not_in.as_ref(),
                false,
                key_value,
                $out,
            )
        }};
    }

    /// A string filter as [`field_predicates`] over `conv`.
    fn string_predicates(
        field: &str,
        f: &models::StringFilterProperty,
        conv: fn(&str) -> Option<Value>,
        out: &mut Vec<Predicate>,
    ) -> bool {
        match f {
            models::StringFilterProperty::String(s) => {
                field_predicates(field, Some(s), None, None, None, None, false, conv, out)
            }
            models::StringFilterProperty::AdvancedStringFilter(a) => {
                let models::AdvancedStringFilter {
                    dollar_eq,
                    dollar_neq,
                    dollar_exists,
                    dollar_in,
                    dollar_not_in,
                    dollar_like,
                } = a;
                field_predicates(
                    field,
                    dollar_eq.as_ref(),
                    dollar_neq.as_ref(),
                    *dollar_exists,
                    dollar_in.as_ref(),
                    dollar_not_in.as_ref(),
                    dollar_like.is_some(),
                    conv,
                    out,
                )
            }
        }
    }

    /// The `value` filter as SQL predicates, and whether SQL decides it
    /// exactly: a plain value, `$eq` alone, or `$in` alone with at most
    /// [`PUSHDOWN_MAX_IN`] entries (an empty list compiles to SQL `0`) is
    /// exact and needs no residual. Any other form pushes nothing and is
    /// left to the residual matcher (`value` declares no other operator).
    fn value_predicates(v: &models::StringFilterProperty) -> (Vec<Predicate>, bool) {
        let only_eq_or_in = match v {
            models::StringFilterProperty::String(_) => true,
            models::StringFilterProperty::AdvancedStringFilter(a) => {
                let models::AdvancedStringFilter {
                    dollar_eq,
                    dollar_neq,
                    dollar_exists,
                    dollar_in,
                    dollar_not_in,
                    dollar_like,
                } = a;
                dollar_neq.is_none()
                    && dollar_exists.is_none()
                    && dollar_not_in.is_none()
                    && dollar_like.is_none()
                    && (dollar_eq.is_some() != dollar_in.is_some())
            }
        };
        if !only_eq_or_in {
            return (Vec::new(), false);
        }
        let mut out = Vec::new();
        if string_predicates("value", v, text_value, &mut out) {
            (out, true)
        } else {
            (Vec::new(), false)
        }
    }

    /// The filter as layer predicates, or `None` when some part of it is not
    /// exactly expressible. A form SQL cannot decide exactly (`$like`, an
    /// oversized list, most `value` operators, `isTruncated`) adds the
    /// [`residual_marker`]. Destructured without `..`: a new filter field
    /// must be classified here.
    pub(crate) fn predicates(f: &models::VariableFilter) -> Option<Vec<Predicate>> {
        let models::VariableFilter {
            name,
            value,
            tenant_id,
            is_truncated,
            variable_key,
            scope_key,
            process_instance_key,
        } = f;
        if tenant_id.as_ref().is_some_and(|t| t != "<default>") {
            return None;
        }
        let mut preds = Vec::new();
        let mut exact = true;
        if let Some(v) = value {
            let (pushed, value_exact) = value_predicates(v);
            preds.extend(pushed);
            exact &= value_exact;
        }
        exact &= match variable_key {
            None => true,
            Some(models::VariableKeyFilterProperty::VariableKey(k)) => field_predicates(
                "variableKey",
                Some(&k.0),
                None,
                None,
                None,
                None,
                false,
                key_value,
                &mut preds,
            ),
            Some(models::VariableKeyFilterProperty::AdvancedVariableKeyFilter(a)) => {
                key_predicates!(
                    "variableKey",
                    a,
                    models::AdvancedVariableKeyFilter,
                    &mut preds
                )
            }
        };
        exact &= match process_instance_key {
            None => true,
            Some(models::ProcessInstanceKeyFilterProperty::ProcessInstanceKey(k)) => {
                field_predicates(
                    "processInstanceKey",
                    Some(&k.0),
                    None,
                    None,
                    None,
                    None,
                    false,
                    key_value,
                    &mut preds,
                )
            }
            Some(models::ProcessInstanceKeyFilterProperty::AdvancedProcessInstanceKeyFilter(a)) => {
                key_predicates!(
                    "processInstanceKey",
                    a,
                    models::AdvancedProcessInstanceKeyFilter,
                    &mut preds
                )
            }
        };
        exact &= match scope_key {
            None => true,
            Some(models::ScopeKeyFilterProperty::ScopeKey(k)) => field_predicates(
                "scopeKey",
                Some(&k.0),
                None,
                None,
                None,
                None,
                false,
                key_value,
                &mut preds,
            ),
            Some(models::ScopeKeyFilterProperty::AdvancedScopeKeyFilter(a)) => {
                key_predicates!("scopeKey", a, models::AdvancedScopeKeyFilter, &mut preds)
            }
        };
        exact &= match name {
            None => true,
            Some(n) => string_predicates("name", n, text_value, &mut preds),
        };
        if !exact || is_truncated.is_some() {
            preds.push(residual_marker());
        }
        Some(preds)
    }

    /// The request's sort list, as the in-memory pipeline reads it.
    fn sort_list(body: Option<&models::VariableSearchQuery>) -> Vec<query::SortKey> {
        query::sort_keys(
            body.and_then(|q| q.sort.as_ref()),
            |r: &models::VariableSearchQuerySortRequest| (r.field.clone(), r.order),
        )
    }

    /// The position the request's cursor pins, as values of the normalized
    /// `sort`: the cursor holds one per criterion of the request.
    fn pinned(
        page: Option<&models::SearchQueryPageRequest>,
        window: &Window,
        keys: &[query::SortKey],
        sort: &[Sort],
    ) -> Option<Vec<Value>> {
        let (Window::After(Some(key)) | Window::Before(key)) = window else {
            return None;
        };
        let key = Value::Int(*key as i64);
        let values =
            query::pinned_values(page, keys, nanobpmn_search::variable::variable_sort_field)?;
        if sort.is_empty() {
            return Some(vec![key]);
        }
        sort.iter()
            .map(|s| {
                if s.field == "variableKey" {
                    return Some(key.clone());
                }
                let at = keys.iter().position(|k| k.field == s.field)?;
                values.get(at).cloned()
            })
            .collect()
    }

    /// The sort as layer criteria, matching the in-memory `sort_items` over
    /// `variable_sort_val`: `tenantId` is the same for every row, so it
    /// never decides and is dropped; an unknown field projects the key, so
    /// it sorts as `variableKey`; criteria after the (unique) key, or
    /// repeating an earlier field, never decide either. A sort that ends as
    /// `variableKey` ascending is key order (no criteria).
    pub(crate) fn sort(body: Option<&models::VariableSearchQuery>) -> Vec<Sort> {
        let keys = sort_list(body);
        let mut out: Vec<Sort> = Vec::new();
        for k in keys {
            let field = match k.field.as_str() {
                "tenantId" => continue,
                f @ ("name" | "value" | "scopeKey" | "processInstanceKey" | "variableKey") => f,
                _ => "variableKey",
            };
            if out.iter().any(|s| s.field == field) {
                continue;
            }
            out.push(Sort {
                field: field.to_owned(),
                descending: k.descending,
            });
            if field == "variableKey" {
                break;
            }
        }
        if matches!(out.last(), Some(s) if s.field == "variableKey" && !s.descending) {
            out.pop();
        }
        out
    }

    /// The row's values under `sort` (the cursor position).
    pub(super) fn position(row: &VariableRow, sort: &[Sort]) -> (u64, Vec<Value>) {
        if sort.is_empty() {
            return (row.key, vec![Value::Int(row.key as i64)]);
        }
        let values = sort
            .iter()
            .map(|s| match s.field.as_str() {
                "name" => Value::Text(row.name.clone()),
                "value" => Value::Text(row.value.clone()),
                "scopeKey" => Value::Int(row.scope_key as i64),
                "processInstanceKey" => Value::Int(row.instance_key as i64),
                _ => Value::Int(row.key as i64),
            })
            .collect();
        (row.key, values)
    }

    pub(super) fn fetch<S: ReadSource + ?Sized>(store: &S, keys: &[u64]) -> Vec<VariableRow> {
        layer::fetch_in_order(
            keys,
            |r: &VariableRow| r.key,
            |keys| {
                store.variables_matching(&VariablePushdown {
                    keys: Some(keys),
                    ..VariablePushdown::default()
                })
            },
        )
    }

    /// Runs the search on the layer, or `None` for the in-memory pipeline.
    #[cfg(test)]
    pub(crate) fn search<S: ReadSource + ?Sized>(
        store: &S,
        truncate: bool,
        body: Option<&models::VariableSearchQuery>,
    ) -> Result<Option<(models::VariableSearchQueryResult, QueryStats)>, LayerError> {
        search_visible(store, truncate, body, &ReadScope::All)
    }

    /// [`search`] for a caller who may read only the variables of the
    /// processes `visible` admits (#2704): the scope is an indexed `$in` on
    /// the process id (#4364), so totals and pages count only visible
    /// variables without a residual.
    pub(crate) fn search_visible<S: ReadSource + ?Sized>(
        store: &S,
        truncate: bool,
        body: Option<&models::VariableSearchQuery>,
        visible: &ReadScope,
    ) -> Result<Option<(models::VariableSearchQueryResult, QueryStats)>, LayerError> {
        search_with_budget(store, truncate, body, visible, VALUE_SCAN_BUDGET)
    }

    /// [`search_visible`] with the residual's row budget given.
    pub(crate) fn search_with_budget<S: ReadSource + ?Sized>(
        store: &S,
        truncate: bool,
        body: Option<&models::VariableSearchQuery>,
        visible: &ReadScope,
        budget: usize,
    ) -> Result<Option<(models::VariableSearchQueryResult, QueryStats)>, LayerError> {
        let filter = body.and_then(|q| q.filter.as_ref());
        let Some(mut predicates) = filter.map_or(Some(Vec::new()), predicates) else {
            return Ok(None);
        };
        // Whether the filter itself needs the residual (a form SQL cannot
        // decide); only such a search may answer the budget 400.
        let filter_residual = predicates.contains(&residual_marker());
        match visible {
            ReadScope::All => {}
            ReadScope::Only(ids) if ids.len() <= PUSHDOWN_MAX_IN => {
                predicates.push(Predicate::new(
                    "processDefinitionId",
                    Op::In,
                    ids.iter().map(|id| Value::Text(id.clone())).collect(),
                ));
            }
            // Past the bind limit the scope is decided by the residual.
            ReadScope::Only(_) => {
                if !filter_residual {
                    predicates.push(residual_marker());
                }
            }
        }
        let has_residual = predicates.contains(&residual_marker());
        let matches = |r: &VariableRow| {
            visible.admits(&r.process_definition_id)
                && filter.is_none_or(|f| match_variable_filter(r, f, truncate))
        };
        let residual = |conn: &nanobpmn_read_model::query::rusqlite::Connection, key: i64| {
            #[cfg(test)]
            super::variable_search_tests::residual_hook();
            Ok(ReadStore::variable_on(conn, key)?.is_some_and(|r| matches(&r)))
        };
        let sort = sort(body);
        let page = body.and_then(|q| q.page.as_ref());
        let (window, limit) = query::page_window::<u64>(page).map_err(LayerError::Cursor)?;
        let keys = sort_list(body);
        let pinned = pinned(page, &window, &keys, &sort);
        // Shapes the in-memory pipeline answered before they moved to the
        // layer (#4364): past the budget they fall back to it rather than
        // turn a search that answered into a 400.
        // Every explicit sort is such a shape (the in-memory pipeline sorted
        // them all), whether or not an index serves its order: an indexed
        // sort can still exhaust the budget scanning past non-matches.
        // Judged on the request, not the normalized sort: an explicit sort
        // that normalizes away (e.g. `tenantId`) was still such a shape.
        let shape_fallback = body.is_some_and(|q| q.sort.as_ref().is_some_and(|s| !s.is_empty()))
            || matches!(window, Window::Before(_) | Window::Offset(1..))
            || !visible.is_all();
        let served = match layer::serve_window(
            store,
            layer::WindowRequest {
                resource: &VARIABLES,
                predicates,
                sort: sort.clone(),
                window,
                pinned,
                limit,
                fetch: &|keys| fetch(store, keys),
                keep: &|r| matches(r),
                position: &|r| position(r, &sort),
                residual: has_residual.then_some(&residual as &layer::Residual<'_>),
                scan_budget: Some(budget),
            },
        ) {
            Err(LayerError::Read(ReadModelError::RowBudgetExceeded { .. }))
                if shape_fallback && !filter_residual =>
            {
                return Ok(None);
            }
            other => other?,
        };
        let rows = served.rows;
        let mut response = query::pinned_page_response(
            served.total,
            &keys,
            "variableKey",
            &rows,
            |r| r.key,
            nanobpmn_search::variable::variable_sort_val,
        );
        response.has_more_total_items = served.has_more_total;
        let items = rows
            .iter()
            .map(|v| variable_search_result(v, truncate))
            .collect();
        Ok(Some((
            models::VariableSearchQueryResult::new(response, items),
            served.stats,
        )))
    }
}

/// Whether resource `row` matches the `searchResources` filter `f`: the
/// in-memory pipeline's matcher, and the layer's re-check of fetched rows.
/// `deploymentKey` is not honoured by either path (the layer defers it).
pub(crate) fn match_resource_filter(
    row: &readstore::ResourceMetaRow,
    f: &models::ResourceFilter,
) -> bool {
    query::match_resource_key(&f.resource_key, &row.resource_key.to_string())
        && query::match_string(&f.resource_name, &row.resource_name)
        && query::match_string(&f.resource_id, &row.resource_id)
        && query::match_integer(&f.version, Some(row.version as i64))
        && query::match_string_opt(&f.version_tag, row.version_tag.as_deref())
        && f.tenant_id
            .as_ref()
            .is_none_or(|want| want == &row.tenant_id)
}

/// `searchResources` over every resource row in memory: filter, multi-field
/// sort and cursor/offset pagination. The reference the query layer
/// ([`resources_layer`]) must equal, and the path for what it defers.
pub(crate) fn search_resources_in_memory(
    rows: &[readstore::ResourceMetaRow],
    body: Option<&models::ResourceSearchQuery>,
) -> Result<models::ResourceSearchQueryResult, query::InvalidCursor> {
    let filter = body.and_then(|q| q.filter.as_ref());
    let mut matched: Vec<&readstore::ResourceMetaRow> = rows
        .iter()
        .filter(|row| filter.is_none_or(|f| match_resource_filter(row, f)))
        .collect();
    let sort = query::sort_keys(
        body.and_then(|q| q.sort.as_ref()),
        |r: &models::ResourceSearchQuerySortRequest| (r.field.clone(), r.order),
    );
    query::sort_items(
        &mut matched,
        &sort,
        |row, field| resource_sort_val(row, field),
        |row| row.resource_key,
    );
    let sorted: Vec<(u64, &readstore::ResourceMetaRow)> = matched
        .into_iter()
        .map(|row| (row.resource_key, row))
        .collect();
    let page = query::paginate(sorted, body.and_then(|q| q.page.as_ref()))?;
    let items: Vec<models::ResourceResult> = page.items.into_iter().map(resource_result).collect();
    Ok(models::ResourceSearchQueryResult::new(page.response, items))
}

/// `searchResources` on the read-model query layer (#4139): the same shape
/// as [`audit_logs_layer`] over the declared
/// [`RESOURCE_META`](nanobpmn_read_model::query::resources::remaining::RESOURCE_META)
/// fields. Pushed: plain or `$eq` `resourceKey`, plain `resourceId`,
/// `resourceName`, `versionTag` and `tenantId`, a plain `version`, sorted by
/// key or by one of `resourceId`, `resourceName`, `version`, `tenantId`.
/// Everything else (other operators, `deploymentKey`, other or several sorts,
/// offset or backward paging) yields `None` and the in-memory pipeline
/// answers it.
pub(crate) mod resources_layer {
    use nanobpmn_read_model::ResourceMetaRow;
    use nanobpmn_read_model::query::resources::remaining::{ADMITTED, RESOURCE_META};
    use nanobpmn_read_model::query::{Op, Predicate, QueryStats, Sort, Value};
    use nanobpmn_search::source::ReadSource;
    use nanobpmn_search::{models, query};

    use super::layer::{self, LayerError, canonical_key, eq};

    fn text(field: &str, v: &str) -> Predicate {
        Predicate::new(field, Op::Eq, vec![Value::Text(v.to_string())])
    }

    /// A plain string filter as an equality; any advanced form defers.
    fn plain(f: &Option<models::StringFilterProperty>) -> Option<Option<&str>> {
        match f {
            None => Some(None),
            Some(models::StringFilterProperty::String(s)) => Some(Some(s.as_str())),
            Some(models::StringFilterProperty::AdvancedStringFilter(_)) => None,
        }
    }

    /// The filter as layer predicates, or `None` when some part of it is not
    /// exactly expressible. Destructured without `..`: a new filter field
    /// must be classified here.
    pub(crate) fn predicates(f: &models::ResourceFilter) -> Option<Vec<Predicate>> {
        let models::ResourceFilter {
            resource_key,
            resource_name,
            resource_id,
            version,
            version_tag,
            deployment_key,
            tenant_id,
        } = f;
        // Not honoured by the in-memory pipeline; deferring keeps the
        // route's results unchanged.
        if deployment_key.is_some() {
            return None;
        }
        let mut preds = Vec::new();
        match resource_key {
            None => {}
            Some(models::ResourceKeyFilterProperty::ResourceKey(k)) => {
                preds.push(eq("resourceKey", canonical_key(&k.0)?))
            }
            Some(models::ResourceKeyFilterProperty::AdvancedResourceKeyFilter(a)) => {
                let models::AdvancedResourceKeyFilter {
                    dollar_eq,
                    dollar_neq,
                    dollar_exists,
                    dollar_in,
                    dollar_not_in,
                } = a;
                if dollar_neq.is_some()
                    || dollar_exists.is_some()
                    || dollar_in.is_some()
                    || dollar_not_in.is_some()
                {
                    return None;
                }
                preds.push(eq("resourceKey", canonical_key(&dollar_eq.as_ref()?.0)?))
            }
        }
        for (field, value) in [
            ("resourceId", plain(resource_id)?),
            ("resourceName", plain(resource_name)?),
            ("versionTag", plain(version_tag)?),
        ] {
            if let Some(v) = value {
                preds.push(text(field, v));
            }
        }
        match version {
            None => {}
            Some(models::IntegerFilterProperty::I32(v)) => preds.push(eq("version", *v as i64)),
            Some(models::IntegerFilterProperty::AdvancedIntegerFilter(_)) => return None,
        }
        if let Some(t) = tenant_id {
            preds.push(text("tenantId", t));
        }
        // Filter × sort admission is checked together in `admitted`.
        Some(preds)
    }

    /// Whether the fallback reads by an exact key (at most one row per shard)
    /// rather than scanning, so it needs no scan admission (#4392).
    pub(crate) fn fallback_is_selective(filter: Option<&models::ResourceFilter>) -> bool {
        // Derived from what [`pushdown`] actually pushes: a key `predicates`
        // rejects (a non-canonical spelling such as `"07"`) is dropped there,
        // so the read would scan and must take scan admission.
        filter.is_some_and(|f| pushdown(f).iter().any(|p| p.field == "resourceKey"))
    }

    /// The `resourceKey` part of [`pushdown`]: an `$eq` key alone, so it
    /// pins at most one row (#4311).
    fn pushdown_key(f: &models::ResourceFilter) -> Option<models::ResourceKeyFilterProperty> {
        match &f.resource_key {
            Some(models::ResourceKeyFilterProperty::AdvancedResourceKeyFilter(a)) => {
                match &a.dollar_eq {
                    Some(k) => Some(models::ResourceKeyFilterProperty::ResourceKey(k.clone())),
                    None => f.resource_key.clone(),
                }
            }
            other => other.clone(),
        }
    }

    /// The parts of `f` SQL expresses, each classified on its own by
    /// [`predicates`] (#4311): a superset of the filter's rows, which the
    /// in-memory fallback's matcher then narrows.
    pub(crate) fn pushdown(f: &models::ResourceFilter) -> Vec<Predicate> {
        let none = models::ResourceFilter::new;
        // An `$eq` key pins at most one row even beside sibling operators,
        // which the matcher then applies: push it alone so the fallback
        // reads that row instead of scanning the table (#4311).
        let key = pushdown_key(f);
        [
            models::ResourceFilter {
                resource_key: key,
                ..none()
            },
            models::ResourceFilter {
                resource_id: f.resource_id.clone(),
                ..none()
            },
            models::ResourceFilter {
                resource_name: f.resource_name.clone(),
                ..none()
            },
            models::ResourceFilter {
                version: f.version.clone(),
                ..none()
            },
            models::ResourceFilter {
                version_tag: f.version_tag.clone(),
                ..none()
            },
            models::ResourceFilter {
                tenant_id: f.tenant_id.clone(),
                ..none()
            },
        ]
        .iter()
        .filter_map(predicates)
        .flatten()
        .collect()
    }

    /// Whether the filter × sort combination is one an index bounds, so
    /// page selection cannot exhaust its step budget: a `resourceKey` pin
    /// or the `resourceId` + `version` pair (at most one row per tenant),
    /// else exactly a shape in the read model's declared admitted list
    /// (the single source of truth the read-model plan tests prove). Any
    /// other combination (e.g. `resourceId` sorted by `resourceName`)
    /// defers to the in-memory pipeline.
    pub(super) fn admitted(preds: &[Predicate], sort: &Option<Sort>) -> bool {
        let fields: Vec<&str> = preds.iter().map(|p| p.field.as_str()).collect();
        if fields.contains(&"resourceKey") || fields.as_slice() == ["resourceId", "version"] {
            return true;
        }
        let filter = match fields.as_slice() {
            [] => None,
            [f] => Some(*f),
            _ => return false,
        };
        let (sort_field, descending) = match sort {
            None => (None, false),
            Some(s) => (Some(s.field.as_str()), s.descending),
        };
        ADMITTED
            .iter()
            .filter(|(name, _)| *name == RESOURCE_META.name)
            .flat_map(|(_, shapes)| shapes.iter())
            .any(|s| s.filter == filter && s.sort == sort_field && s.descending == descending)
    }

    /// The single sort, if the layer serves it exactly: none or
    /// `resourceKey` ascending (key order), or one of the declared sortable
    /// columns either way.
    fn sort(sort: Option<&Vec<models::ResourceSearchQuerySortRequest>>) -> Option<Option<Sort>> {
        let keys = query::sort_keys(sort, |r: &models::ResourceSearchQuerySortRequest| {
            (r.field.clone(), r.order)
        });
        match keys.as_slice() {
            [] => Some(None),
            [k] if k.field == "resourceKey" && !k.descending => Some(None),
            [k] if matches!(
                k.field.as_str(),
                "resourceId" | "resourceName" | "version" | "tenantId"
            ) =>
            {
                Some(Some(Sort {
                    field: k.field.clone(),
                    descending: k.descending,
                }))
            }
            // Honoured by the in-memory pipeline (`resource_sort_val`),
            // which `None` routes the search to; so are multi-field sorts.
            [k] if matches!(k.field.as_str(), "versionTag" | "deploymentKey") => None,
            _ => None,
        }
    }

    fn sort_value(row: &ResourceMetaRow, sort: &Option<Sort>) -> Value {
        match sort.as_ref().map(|s| s.field.as_str()) {
            Some("resourceId") => Value::Text(row.resource_id.clone()),
            Some("resourceName") => Value::Text(row.resource_name.clone()),
            Some("version") => Value::Int(row.version as i64),
            Some("tenantId") => Value::Text(row.tenant_id.clone()),
            _ => Value::Int(row.resource_key as i64),
        }
    }

    fn fetch<S: ReadSource + ?Sized>(store: &S, keys: &[u64]) -> Vec<ResourceMetaRow> {
        layer::fetch_in_order(
            keys,
            |r: &ResourceMetaRow| r.resource_key,
            |keys| store.resources_meta_by_keys(&keys),
        )
    }

    /// Runs `searchResources` on the layer, or `None` for the in-memory
    /// pipeline.
    pub(crate) fn search<S: ReadSource + ?Sized>(
        store: &S,
        body: Option<&models::ResourceSearchQuery>,
    ) -> Result<Option<(models::ResourceSearchQueryResult, QueryStats)>, LayerError> {
        let filter = body.and_then(|q| q.filter.as_ref());
        let Some(predicates) = filter.map_or(Some(Vec::new()), predicates) else {
            return Ok(None);
        };
        let Some(sort) = sort(body.and_then(|q| q.sort.as_ref())) else {
            return Ok(None);
        };
        if !admitted(&predicates, &sort) {
            return Ok(None);
        }
        // Forward keyset paging (and the first positional page); backward or
        // offset paging stays on the in-memory pipeline.
        let Some((after, limit)) = query::keyset_window::<u64>(body.and_then(|q| q.page.as_ref()))
            .map_err(LayerError::Cursor)?
        else {
            return Ok(None);
        };
        let served = layer::serve(
            store,
            layer::Request {
                resource: &RESOURCE_META,
                predicates,
                sort,
                after,
                // Its rows never change: a key lookup finds the position.
                pinned: None,
                limit,
                fetch: &|keys| fetch(store, keys),
                keep: &|r| filter.is_none_or(|f| super::match_resource_filter(r, f)),
                position: &|r, sort| (r.resource_key, sort_value(r, sort)),
                residual: None,
                scan_budget: None,
            },
        )?;
        let rows = served.rows;
        let mut response = query::page_response(
            served.total,
            rows.first().map(|r| r.resource_key),
            rows.last().map(|r| r.resource_key),
        );
        response.has_more_total_items = served.has_more_total;
        let items = rows.iter().map(super::resource_result).collect();
        Ok(Some((
            models::ResourceSearchQueryResult::new(response, items),
            served.stats,
        )))
    }
}

/// `searchAuditLogs` and `searchUserTaskAuditLogs` on the read-model query
/// layer (#4138): the same shape as [`incidents_layer`] over the declared
/// [`AUDIT_LOGS`](nanobpmn_read_model::query::resources::remaining::AUDIT_LOGS)
/// fields. Pushed: plain or `$eq` equality on `auditLogKey` and
/// `processInstanceKey`, `$eq` / `$in` on `category`, a plain `userTaskKey` (and the user-task route's
/// path key), sorted by key or `timestamp`. Everything else (the other
/// filters, other operators and sorts, offset or backward paging) yields
/// `None` and the in-memory pipeline answers it.
pub(crate) mod audit_logs_layer {
    use nanobpmn_read_model::AuditLogRow;
    use nanobpmn_read_model::query::resources::remaining::AUDIT_LOGS;
    use nanobpmn_read_model::query::{Op, Predicate, QueryStats, Sort, Value};
    use nanobpmn_search::audit_log::{
        audit_log_result, match_audit_log_filter, match_user_task_audit_log_filter,
    };
    use nanobpmn_search::source::ReadSource;
    use nanobpmn_search::{models, query};

    use super::layer::{self, LayerError, canonical_key, eq};

    /// The canonical key an advanced key filter pins with `$eq` alone (any
    /// other operator defers). Destructured without `..`: a new operator
    /// must be classified here.
    macro_rules! key_eq_only {
        ($a:expr, $ty:path) => {{
            let $ty {
                dollar_eq,
                dollar_neq,
                dollar_exists,
                dollar_in,
                dollar_not_in,
            } = $a;
            if dollar_neq.is_some()
                || dollar_exists.is_some()
                || dollar_in.is_some()
                || dollar_not_in.is_some()
            {
                return None;
            }
            canonical_key(&dollar_eq.as_ref()?.0)?
        }};
    }

    /// The category filter as one predicate: `$eq`, `$in` or both (a
    /// restricted caller's scope is an `$in` of its granted categories,
    /// #4136); any other operator defers. One category is an equality, which
    /// the category indexes serve in page order.
    fn category_predicate(c: &models::CategoryFilterProperty) -> Option<Predicate> {
        let mut names: Vec<String> = match c {
            models::CategoryFilterProperty::AuditLogCategoryEnum(c) => vec![c.to_string()],
            models::CategoryFilterProperty::AdvancedCategoryFilter(a) => {
                let models::AdvancedCategoryFilter {
                    dollar_eq,
                    dollar_neq,
                    dollar_exists,
                    dollar_in,
                    dollar_like,
                } = a;
                if dollar_neq.is_some() || dollar_exists.is_some() || dollar_like.is_some() {
                    return None;
                }
                match (dollar_eq, dollar_in) {
                    (None, None) => return None,
                    (Some(eq), None) => vec![eq.to_string()],
                    (eq, Some(in_)) => in_
                        .iter()
                        .filter(|c| eq.as_ref().is_none_or(|eq| eq == *c))
                        .map(ToString::to_string)
                        .collect(),
                }
            }
        };
        names.sort_unstable();
        names.dedup();
        let op = if names.len() == 1 { Op::Eq } else { Op::In };
        Some(Predicate::new(
            "category",
            op,
            names.into_iter().map(Value::Text).collect(),
        ))
    }

    /// The `searchAuditLogs` filter as layer predicates, or `None` when some
    /// part of it is not exactly expressible. Destructured without `..`: a
    /// new filter field must be classified here.
    pub(crate) fn predicates(f: &models::AuditLogFilter) -> Option<Vec<Predicate>> {
        let models::AuditLogFilter {
            audit_log_key,
            process_definition_key,
            process_instance_key,
            element_instance_key,
            operation_type,
            result,
            timestamp,
            actor_id,
            actor_type,
            agent_element_id,
            entity_key,
            entity_type,
            tenant_id,
            category,
            deployment_key,
            form_key,
            resource_key,
            batch_operation_type,
            process_definition_id,
            job_key,
            user_task_key,
            decision_requirements_id,
            decision_requirements_key,
            decision_definition_id,
            decision_definition_key,
            decision_evaluation_key,
            related_entity_key,
            related_entity_type,
            entity_description,
            inbound_channel_type,
            inbound_channel_tool_name,
        } = f;
        if process_definition_key.is_some()
            || element_instance_key.is_some()
            || operation_type.is_some()
            || result.is_some()
            || timestamp.is_some()
            || actor_id.is_some()
            || actor_type.is_some()
            || agent_element_id.is_some()
            || entity_key.is_some()
            || entity_type.is_some()
            || deployment_key.is_some()
            || form_key.is_some()
            || resource_key.is_some()
            || batch_operation_type.is_some()
            || process_definition_id.is_some()
            || job_key.is_some()
            || decision_requirements_id.is_some()
            || decision_requirements_key.is_some()
            || decision_definition_id.is_some()
            || decision_definition_key.is_some()
            || decision_evaluation_key.is_some()
            || related_entity_key.is_some()
            || related_entity_type.is_some()
            || entity_description.is_some()
            || inbound_channel_type.is_some()
            || inbound_channel_tool_name.is_some()
        {
            return None;
        }
        let mut preds = Vec::new();
        match tenant_id {
            None => {}
            // Every Nano entry belongs to the default tenant.
            Some(models::StringFilterProperty::String(t)) if t == "<default>" => {}
            Some(_) => return None,
        }
        if let Some(c) = category {
            preds.push(category_predicate(c)?);
        }
        match audit_log_key {
            None => {}
            Some(models::AuditLogKeyFilterProperty::AuditLogKey(k)) => {
                preds.push(eq("auditLogKey", canonical_key(&k.0)?))
            }
            Some(models::AuditLogKeyFilterProperty::AdvancedAuditLogKeyFilter(a)) => {
                preds.push(eq(
                    "auditLogKey",
                    key_eq_only!(a, models::AdvancedAuditLogKeyFilter),
                ))
            }
        }
        match process_instance_key {
            None => {}
            Some(models::ProcessInstanceKeyFilterProperty::ProcessInstanceKey(k)) => {
                preds.push(eq("processInstanceKey", canonical_key(&k.0)?))
            }
            Some(models::ProcessInstanceKeyFilterProperty::AdvancedProcessInstanceKeyFilter(a)) => {
                preds.push(eq(
                    "processInstanceKey",
                    key_eq_only!(a, models::AdvancedProcessInstanceKeyFilter),
                ))
            }
        }
        match user_task_key {
            None => {}
            Some(models::BasicStringFilterProperty::String(k)) => {
                preds.push(eq("userTaskKey", canonical_key(k)?))
            }
            Some(_) => return None,
        }
        Some(preds)
    }

    /// The indexed parts of `f` SQL expresses, each classified on its own by
    /// [`predicates`] (#4311): a superset of the filter's rows, which the
    /// in-memory fallback's matcher then narrows. `auditLogKey` is left to the
    /// matcher: the stored key is shard-local.
    pub(crate) fn pushdown(f: &models::AuditLogFilter) -> Vec<Predicate> {
        [
            models::AuditLogFilter {
                process_instance_key: f.process_instance_key.clone(),
                ..models::AuditLogFilter::new()
            },
            models::AuditLogFilter {
                user_task_key: f.user_task_key.clone(),
                ..models::AuditLogFilter::new()
            },
            models::AuditLogFilter {
                category: f.category.clone().map(category_pushdown),
                ..models::AuditLogFilter::new()
            },
        ]
        .iter()
        .filter_map(predicates)
        .flatten()
        .collect()
    }

    /// The SQL-expressible part of a category filter: `$neq`, `$exists` and
    /// `$like` are dropped so its `$eq`/`$in` (a restricted caller's granted
    /// categories, #4136) still reach SQL. The pushdown is a superset; the
    /// matcher still applies every requested operator.
    fn category_pushdown(c: models::CategoryFilterProperty) -> models::CategoryFilterProperty {
        match c {
            models::CategoryFilterProperty::AdvancedCategoryFilter(a) => {
                models::CategoryFilterProperty::AdvancedCategoryFilter(
                    models::AdvancedCategoryFilter {
                        dollar_neq: None,
                        dollar_exists: None,
                        dollar_like: None,
                        ..a
                    },
                )
            }
            other => other,
        }
    }

    /// The global `auditLogKey` `f` pins (a bare value, or `$eq` with any siblings): the
    /// fallback then reads that one entry by key rather than scanning (#4311).
    /// The matcher stays authoritative over the fetched row, so a
    /// non-canonical spelling still selects exactly what the filter admits.
    /// Whether [`fallback_rows`] reads by an exact key rather than scanning.
    pub(crate) fn fallback_is_selective(filter: Option<&models::AuditLogFilter>) -> bool {
        filter.and_then(exact_key).is_some()
    }

    /// Whether [`search`] may have to sort the matches of several categories
    /// (no index yields them in page order): it then runs under scan
    /// admission, like a fallback (#4136).
    pub(crate) fn merges_categories(filter: Option<&models::AuditLogFilter>) -> bool {
        filter
            .and_then(|f| f.category.as_ref())
            .and_then(category_predicate)
            .is_some_and(|p| p.values.len() > 1)
    }

    fn exact_key(f: &models::AuditLogFilter) -> Option<u64> {
        match f.audit_log_key.as_ref()? {
            models::AuditLogKeyFilterProperty::AuditLogKey(k) => k.0.parse().ok(),
            // `$eq` pins one key whatever sibling operators accompany it:
            // they are conjunctive, so the matcher over the fetched row
            // applies them (#4311).
            models::AuditLogKeyFilterProperty::AdvancedAuditLogKeyFilter(a) => {
                a.dollar_eq.as_ref()?.0.parse().ok()
            }
        }
    }

    /// The bounded in-memory fallback's rows: those `filter` admits, at most
    /// `cap`, plus whether more match. A filter pinning an exact
    /// `auditLogKey` reads that entry by key, so it finds its row however
    /// large the table is; any other filter scans with its pushed parts.
    pub(crate) fn fallback_rows(
        store: &nano_server_storage::readstore::ReadModel,
        filter: Option<&models::AuditLogFilter>,
        cap: usize,
    ) -> Result<(Vec<AuditLogRow>, bool), nanobpmn_read_model::query::ReadModelError> {
        let keep = |r: &AuditLogRow| filter.is_none_or(|f| match_audit_log_filter(r, f));
        if let Some(key) = filter.and_then(exact_key) {
            let rows: Vec<AuditLogRow> = store
                .audit_logs_by_keys(&[key])
                .into_iter()
                .filter(|r| keep(r))
                .collect();
            return Ok((rows, false));
        }
        store.audit_logs_matching(&filter.map(pushdown).unwrap_or_default(), cap, &keep)
    }

    /// The `searchUserTaskAuditLogs` filter: the layer serves only an empty
    /// one (the path's user task is the pushed predicate). Destructured
    /// without `..`: a new filter field must be classified here.
    fn user_task_filter_is_empty(f: &models::UserTaskAuditLogFilter) -> bool {
        let models::UserTaskAuditLogFilter {
            operation_type,
            result,
            timestamp,
            actor_type,
            actor_id,
        } = f;
        operation_type.is_none()
            && result.is_none()
            && timestamp.is_none()
            && actor_type.is_none()
            && actor_id.is_none()
    }

    /// The single sort, if the layer serves it exactly: none (key order),
    /// `auditLogKey` ascending (the same), or `timestamp` either way.
    fn sort(sort: Option<&Vec<models::AuditLogSearchQuerySortRequest>>) -> Option<Option<Sort>> {
        let keys = query::sort_keys(sort, |r: &models::AuditLogSearchQuerySortRequest| {
            (r.field.clone(), r.order)
        });
        match keys.as_slice() {
            [] => Some(None),
            [k] if k.field == "auditLogKey" && !k.descending => Some(None),
            [k] if k.field == "timestamp" => Some(Some(Sort {
                field: k.field.clone(),
                descending: k.descending,
            })),
            // Honoured by the in-memory pipeline (`audit_log_sort_val`).
            _ => None,
        }
    }

    fn sort_value(row: &AuditLogRow, sort: &Option<Sort>) -> Value {
        match sort.as_ref().map(|s| s.field.as_str()) {
            Some("timestamp") => Value::Int(row.timestamp_ms as i64),
            _ => Value::Int(row.key as i64),
        }
    }

    fn fetch<S: ReadSource + ?Sized>(store: &S, keys: &[u64]) -> Vec<AuditLogRow> {
        layer::fetch_in_order(
            keys,
            |r: &AuditLogRow| r.key,
            |keys| store.audit_logs_by_keys(&keys),
        )
    }

    /// Serves `predicates` sorted by `sort` over `page`, keeping only rows
    /// `keep` still admits.
    fn serve<S: ReadSource + ?Sized>(
        store: &S,
        predicates: Vec<Predicate>,
        sort: Option<Sort>,
        page: Option<&models::SearchQueryPageRequest>,
        keep: &dyn Fn(&AuditLogRow) -> bool,
    ) -> Result<Option<(models::AuditLogSearchQueryResult, QueryStats)>, LayerError> {
        // Forward keyset paging (and the first positional page); backward or
        // offset paging stays on the in-memory pipeline.
        let Some((after, limit)) = query::keyset_window::<u64>(page).map_err(LayerError::Cursor)?
        else {
            return Ok(None);
        };
        let served = layer::serve(
            store,
            layer::Request {
                resource: &AUDIT_LOGS,
                predicates,
                sort,
                after,
                // Its rows never change: a key lookup finds the position.
                pinned: None,
                limit,
                fetch: &|keys| fetch(store, keys),
                keep,
                position: &|r, sort| (r.key, sort_value(r, sort)),
                residual: None,
                scan_budget: None,
            },
        )?;
        let rows = served.rows;
        let mut response = query::page_response(
            served.total,
            rows.first().map(|r| r.key),
            rows.last().map(|r| r.key),
        );
        response.has_more_total_items = served.has_more_total;
        let items = rows.iter().map(audit_log_result).collect();
        Ok(Some((
            models::AuditLogSearchQueryResult::new(response, items),
            served.stats,
        )))
    }

    /// Runs `searchAuditLogs` on the layer, or `None` for the in-memory
    /// pipeline.
    pub(crate) fn search<S: ReadSource + ?Sized>(
        store: &S,
        body: Option<&models::AuditLogSearchQueryRequest>,
    ) -> Result<Option<(models::AuditLogSearchQueryResult, QueryStats)>, LayerError> {
        let filter = body.and_then(|q| q.filter.as_ref());
        let Some(predicates) = filter.map_or(Some(Vec::new()), predicates) else {
            return Ok(None);
        };
        let Some(sort) = sort(body.and_then(|q| q.sort.as_ref())) else {
            return Ok(None);
        };
        serve(
            store,
            predicates,
            sort,
            body.and_then(|q| q.page.as_ref()),
            &|r| filter.is_none_or(|f| match_audit_log_filter(r, f)),
        )
    }

    /// Runs `searchUserTaskAuditLogs` for user task `user_task_key` on the
    /// layer, or `None` for the in-memory pipeline.
    pub(crate) fn search_user_task<S: ReadSource + ?Sized>(
        store: &S,
        user_task_key: u64,
        body: Option<&models::UserTaskAuditLogSearchQueryRequest>,
    ) -> Result<Option<(models::AuditLogSearchQueryResult, QueryStats)>, LayerError> {
        let filter = body.and_then(|q| q.filter.as_ref());
        if !filter.is_none_or(user_task_filter_is_empty) {
            return Ok(None);
        }
        let Some(sort) = sort(body.and_then(|q| q.sort.as_ref())) else {
            return Ok(None);
        };
        serve(
            store,
            vec![eq("userTaskKey", user_task_key as i64)],
            sort,
            body.and_then(|q| q.page.as_ref()),
            &|r| {
                r.facts.user_task_key == Some(user_task_key)
                    && filter.is_none_or(|f| match_user_task_audit_log_filter(r, f))
            },
        )
    }
}

#[cfg(test)]
mod incidents_layer_tests {
    use nanobpmn_engine_core::{Event, IncidentKind};
    use nanobpmn_read_model::ReadStore;
    use nanobpmn_read_model::query::ReadModelError;
    use nanobpmn_search::models;
    use serde_json::{Value, json};

    use super::incidents_layer;

    fn store() -> ReadStore {
        let s = ReadStore::open(None).unwrap();
        for k in 1..=30u64 {
            s.export(&[&Event::IncidentRaised {
                incident_key: k,
                instance_key: 100 + k % 4,
                element_instance_key: 1000 + k % 7,
                element_id: "t".into(),
                kind: IncidentKind::JobNoRetries,
                redrive: None,
                reason: "boom".into(),
                job_key: None,
                created_at: 1_000 * (k / 3),
            }])
            .unwrap();
        }
        for k in [3u64, 8, 9, 21] {
            s.export(&[&Event::IncidentResolved {
                incident_key: k,
                instance_key: 100 + k % 4,
                job_key: None,
                resolved_at: 99_999,
                operation_reference: None,
            }])
            .unwrap();
        }
        s
    }

    fn body(filter: &Value, sort: &Value, page: Value) -> models::IncidentSearchQuery {
        let mut q = json!({ "page": page });
        if !filter.is_null() {
            q["filter"] = filter.clone();
        }
        if !sort.is_null() {
            q["sort"] = sort.clone();
        }
        serde_json::from_value(q).unwrap()
    }

    /// Layer answer and in-memory answer as JSON, or `None` when the layer
    /// defers to the in-memory pipeline.
    fn both(s: &ReadStore, q: &models::IncidentSearchQuery) -> Option<(Value, Value)> {
        let legacy = nanobpmn_search::incident::search_incidents(s, Some(q));
        let layer = incidents_layer::search(s, Some(q));
        match (layer, legacy) {
            (Ok(None), _) => None,
            (Ok(Some((l, _))), Ok(r)) => Some((
                serde_json::to_value(l).unwrap(),
                serde_json::to_value(r).unwrap(),
            )),
            (Err(incidents_layer::LayerError::Cursor(a)), Err(b)) => {
                assert_eq!(a.field, b.field);
                Some((Value::Null, Value::Null))
            }
            (l, r) => panic!("layer {l:?} vs in-memory {:?}", r.map(|_| ())),
        }
    }

    fn filters() -> Vec<Value> {
        vec![
            Value::Null,
            json!({}),
            json!({ "incidentKey": "5" }),
            json!({ "incidentKey": "999" }),
            json!({ "processInstanceKey": "101" }),
            json!({ "elementInstanceKey": "1003" }),
            json!({ "state": "ACTIVE" }),
            json!({ "state": "RESOLVED" }),
            json!({ "tenantId": "<default>" }),
            json!({ "state": "ACTIVE", "processInstanceKey": "102" }),
            json!({ "state": "RESOLVED", "elementInstanceKey": "1001", "tenantId": "<default>" }),
        ]
    }

    fn sorts() -> Vec<Value> {
        let mut out = vec![Value::Null];
        for f in [
            "incidentKey",
            "processInstanceKey",
            "elementInstanceKey",
            "creationTime",
        ] {
            for o in ["ASC", "DESC"] {
                out.push(json!([{ "field": f, "order": o }]));
            }
        }
        out
    }

    /// Every declared operator, sort and page size: identical results, order
    /// and pagination (cursors, totals) to the in-memory pipeline.
    #[test]
    fn layer_matches_the_in_memory_pipeline() {
        let s = store();
        for filter in filters() {
            for sort in sorts() {
                for limit in [1u64, 4, 7, 100] {
                    let first = body(&filter, &sort, json!({ "limit": limit }));
                    let (l, r) = both(&s, &first)
                        .unwrap_or_else(|| panic!("layer deferred {filter} {sort}"));
                    assert_eq!(l, r, "{filter} {sort} limit {limit}");
                    let mut end = l["page"]["endCursor"].clone();
                    let mut pages = 0;
                    while let Some(after) = end.as_str().map(str::to_owned) {
                        let q = body(&filter, &sort, json!({ "limit": limit, "after": after }));
                        let (l, r) = both(&s, &q).expect("cursor page deferred");
                        assert_eq!(l, r, "{filter} {sort} limit {limit} after {after}");
                        end = l["page"]["endCursor"].clone();
                        pages += 1;
                        assert!(pages <= 31, "paging does not terminate");
                    }
                }
            }
        }
    }

    #[test]
    fn a_cursor_outside_the_result_is_rejected_like_the_in_memory_pipeline() {
        let s = store();
        // Key 999 does not exist; key 3 is resolved, outside an ACTIVE filter.
        for (filter, key) in [(json!({}), 999u64), (json!({ "state": "ACTIVE" }), 3)] {
            let after = nanobpmn_search::query::encode_cursor(key);
            let q = body(&filter, &Value::Null, json!({ "limit": 2, "after": after }));
            assert_eq!(both(&s, &q), Some((Value::Null, Value::Null)));
        }
    }

    /// What the layer cannot express exactly defers to the in-memory pipeline.
    #[test]
    fn inexpressible_requests_defer() {
        let s = store();
        for q in [
            body(
                &json!({ "incidentKey": "05" }),
                &Value::Null,
                json!({ "limit": 2 }),
            ),
            body(
                &json!({ "state": "PENDING" }),
                &Value::Null,
                json!({ "limit": 2 }),
            ),
            body(
                &json!({ "errorType": "JOB_NO_RETRIES" }),
                &Value::Null,
                json!({ "limit": 2 }),
            ),
            body(
                &json!({ "tenantId": "other" }),
                &Value::Null,
                json!({ "limit": 2 }),
            ),
            body(
                &Value::Null,
                &json!([{ "field": "state" }]),
                json!({ "limit": 2 }),
            ),
            body(&Value::Null, &Value::Null, json!({ "from": 2, "limit": 2 })),
        ] {
            assert!(matches!(incidents_layer::search(&s, Some(&q)), Ok(None)));
        }
    }

    #[test]
    fn total_is_capped_with_has_more_total_items() {
        let s = ReadStore::open(None).unwrap();
        let n = incidents_layer::TOTAL_CAP as u64 + 3;
        for k in 1..=n {
            s.export(&[&Event::IncidentRaised {
                incident_key: k,
                instance_key: 7,
                element_instance_key: k,
                element_id: "t".into(),
                kind: IncidentKind::JobNoRetries,
                redrive: None,
                reason: "boom".into(),
                job_key: None,
                created_at: k,
            }])
            .unwrap();
        }
        let q = body(&Value::Null, &Value::Null, json!({ "limit": 1 }));
        let (r, stats) = incidents_layer::search(&s, Some(&q)).unwrap().unwrap();
        assert_eq!(r.page.total_items, incidents_layer::TOTAL_CAP as i64);
        assert!(r.page.has_more_total_items);
        assert_eq!(stats.rows_returned, 1);
    }

    /// A store that resolves `incident` right after the page's key selection
    /// (the second `select_keys`, after the count), i.e. between selection
    /// and the row fetch.
    struct ResolveAfterSelect {
        store: ReadStore,
        incident: u64,
        /// An instance whose history (incidents included) is deleted at the
        /// same moment, so its selected rows vanish before the fetch.
        delete_instance: Option<u64>,
        calls: std::cell::Cell<usize>,
        /// Page selections (after the count) whose every selected incident
        /// is resolved before the fetch.
        resolve_selected: usize,
    }

    /// The view the `ReadSource` impl delegates to: every read goes to the
    /// store (through `Deref`) except `select_keys`, which is hooked. It is a
    /// separate type so the delegation never resolves back to the trait impl.
    struct Hooked<'a>(&'a ResolveAfterSelect);

    impl std::ops::Deref for Hooked<'_> {
        type Target = ReadStore;
        fn deref(&self) -> &ReadStore {
            &self.0.store
        }
    }

    impl Hooked<'_> {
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
            let this = self.0;
            let out = this.store.select_keys(resource, spec, opts, residual);
            this.calls.set(this.calls.get() + 1);
            if this.calls.get() >= 2
                && this.calls.get() < 2 + this.resolve_selected
                && let Ok((page, _)) = &out
            {
                for &k in &page.items {
                    let k = k as u64;
                    this.store
                        .export(&[&Event::IncidentResolved {
                            incident_key: k,
                            instance_key: 100 + k % 4,
                            job_key: None,
                            resolved_at: 99_999,
                            operation_reference: None,
                        }])
                        .unwrap();
                }
            }
            if this.calls.get() == 2 {
                this.store
                    .export(&[&Event::IncidentResolved {
                        incident_key: this.incident,
                        instance_key: 100 + this.incident % 4,
                        job_key: None,
                        resolved_at: 99_999,
                        operation_reference: None,
                    }])
                    .unwrap();
                if let Some(instance_key) = this.delete_instance {
                    this.store
                        .export(&[&Event::ProcessInstanceHistoryDeleted { instance_key }])
                        .unwrap();
                }
            }
            out
        }
    }

    nanobpmn_search::impl_read_source!(ResolveAfterSelect, |s| Hooked(s));

    /// An incident resolved between key selection and the row fetch is never
    /// served by an `ACTIVE` search as `RESOLVED`.
    #[test]
    fn active_search_never_serves_a_row_resolved_after_selection() {
        let racy = ResolveAfterSelect {
            store: store(),
            incident: 1,
            delete_instance: None,
            calls: std::cell::Cell::new(0),
            resolve_selected: 0,
        };
        let q = body(
            &json!({ "state": "ACTIVE" }),
            &Value::Null,
            json!({ "limit": 5 }),
        );
        let (res, _) = incidents_layer::search(&racy, Some(&q)).unwrap().unwrap();
        assert!(racy.calls.get() >= 2, "count + page selection (+ refill)");
        let v = serde_json::to_value(res).unwrap();
        let items = v["items"].as_array().unwrap();
        assert!(!items.is_empty());
        for it in items {
            assert_eq!(it["state"], "ACTIVE", "{it}");
            assert_ne!(it["incidentKey"], "1", "{it}");
        }
    }

    /// With `limit: 1`, resolving the only selected row must not end paging:
    /// the page refills from the next ACTIVE incident and keeps a cursor.
    #[test]
    fn active_one_row_page_refills_when_its_only_row_is_resolved() {
        let racy = ResolveAfterSelect {
            store: store(),
            incident: 1,
            delete_instance: None,
            calls: std::cell::Cell::new(0),
            resolve_selected: 0,
        };
        let q = body(
            &json!({ "state": "ACTIVE" }),
            &Value::Null,
            json!({ "limit": 1 }),
        );
        let (res, _) = incidents_layer::search(&racy, Some(&q)).unwrap().unwrap();
        let v = serde_json::to_value(res).unwrap();
        let items = v["items"].as_array().unwrap();
        assert_eq!(items.len(), 1, "{v}");
        assert_eq!(items[0]["state"], "ACTIVE");
        assert_ne!(items[0]["incidentKey"], "1");
        assert!(!v["page"]["endCursor"].is_null(), "{v}");
    }

    /// A page whose first selected row is resolved and whose last selected
    /// row is deleted between selection and fetch still resumes from the
    /// last *fetched* selected row: paging never ends while ACTIVE rows remain.
    #[test]
    fn active_page_refills_when_its_last_selected_row_is_deleted() {
        // Incident 2 belongs to instance 102 (with 6, 10, 14, ...).
        let racy = ResolveAfterSelect {
            store: store(),
            incident: 1,
            delete_instance: Some(102),
            calls: std::cell::Cell::new(0),
            resolve_selected: 0,
        };
        let q = body(
            &json!({ "state": "ACTIVE" }),
            &Value::Null,
            json!({ "limit": 2 }),
        );
        let (res, _) = incidents_layer::search(&racy, Some(&q)).unwrap().unwrap();
        let v = serde_json::to_value(res).unwrap();
        let items = v["items"].as_array().unwrap();
        assert!(!items.is_empty(), "{v}");
        assert_eq!(items[0]["incidentKey"], "4", "{v}");
        for it in items {
            assert_eq!(it["state"], "ACTIVE", "{it}");
        }
        assert!(!v["page"]["endCursor"].is_null(), "{v}");
    }

    /// Every selected row deleted before the fetch (limit 1) still resumes
    /// from the selection's cursor instead of ending the page empty.
    #[test]
    fn active_page_refills_when_every_selected_row_is_deleted() {
        // Incident 1 belongs to instance 101 (with 5, 9, ...).
        let racy = ResolveAfterSelect {
            store: store(),
            incident: 3,
            delete_instance: Some(101),
            calls: std::cell::Cell::new(0),
            resolve_selected: 0,
        };
        let q = body(
            &json!({ "state": "ACTIVE" }),
            &Value::Null,
            json!({ "limit": 1 }),
        );
        let (res, _) = incidents_layer::search(&racy, Some(&q)).unwrap().unwrap();
        let v = serde_json::to_value(res).unwrap();
        let items = v["items"].as_array().unwrap();
        assert_eq!(items.len(), 1, "{v}");
        assert_eq!(items[0]["state"], "ACTIVE", "{v}");
        assert_ne!(items[0]["incidentKey"], "1", "{v}");
        assert!(!v["page"]["endCursor"].is_null(), "{v}");
    }

    /// Every selection of more refills than the cap is resolved before the
    /// fetch: the page still never ends empty with a null cursor while
    /// ACTIVE incidents remain.
    #[test]
    fn active_page_never_ends_empty_when_every_refill_is_dropped() {
        let racy = ResolveAfterSelect {
            store: store(),
            incident: 0,
            delete_instance: None,
            calls: std::cell::Cell::new(0),
            resolve_selected: incidents_layer::MAX_REFILLS + 1,
        };
        let q = body(
            &json!({ "state": "ACTIVE" }),
            &Value::Null,
            json!({ "limit": 1 }),
        );
        let (res, _) = incidents_layer::search(&racy, Some(&q)).unwrap().unwrap();
        let v = serde_json::to_value(res).unwrap();
        let items = v["items"].as_array().unwrap();
        assert_eq!(items.len(), 1, "{v}");
        assert_eq!(items[0]["state"], "ACTIVE", "{v}");
        assert!(!v["page"]["endCursor"].is_null(), "{v}");
    }

    /// A request whose every selection is dropped before the fetch stops at
    /// the request-wide selection budget with a read-budget error: it never
    /// loops unboundedly and never ends empty with a null cursor.
    #[test]
    fn active_page_fails_closed_when_the_selection_budget_expires() {
        let racy = ResolveAfterSelect {
            store: store(),
            incident: 0,
            delete_instance: None,
            calls: std::cell::Cell::new(0),
            resolve_selected: usize::MAX / 2,
        };
        let q = body(
            &json!({ "state": "ACTIVE" }),
            &Value::Null,
            json!({ "limit": 1 }),
        );
        let err = incidents_layer::search(&racy, Some(&q)).unwrap_err();
        assert!(
            matches!(
                err,
                incidents_layer::LayerError::Read(ReadModelError::RowBudgetExceeded {
                    budget: incidents_layer::MAX_SELECTIONS
                })
            ),
            "{err:?}"
        );
        assert!(
            racy.calls.get() <= incidents_layer::MAX_SELECTIONS + 2,
            "{}",
            racy.calls.get()
        );
    }
}

#[cfg(test)]
mod user_tasks_layer_tests {
    use nanobpmn_engine_core::Event;
    use nanobpmn_read_model::ReadStore;
    use nanobpmn_read_model::query::ReadModelError;
    use nanobpmn_search::models;
    use serde_json::{Value, json};

    use super::{layer, user_tasks_layer};

    fn created(k: u64) -> Event {
        Event::UserTaskCreated {
            user_task_key: k,
            instance_key: 100 + k % 4,
            element_instance_key: 1000 + k % 7,
            element_id: "t".into(),
            // Ties on creation time exercise the key tie-break.
            created_at: 1_000 * (k / 3),
            assignee: match k % 3 {
                0 => None,
                1 => Some("ann".into()),
                _ => Some("bob".into()),
            },
            candidate_groups: vec![],
            candidate_users: vec![],
            due_date: None,
            follow_up_date: None,
            priority: 50,
            form_key: None,
            external_form_reference: None,
        }
    }

    fn complete(k: u64) -> Event {
        Event::UserTaskCompleted {
            user_task_key: k,
            instance_key: 100 + k % 4,
            completed_at: 99_999,
        }
    }

    fn store() -> ReadStore {
        let s = ReadStore::open(None).unwrap();
        for k in 1..=30u64 {
            s.export(&[&created(k)]).unwrap();
        }
        for k in [3u64, 8, 9, 21] {
            s.export(&[&complete(k)]).unwrap();
        }
        s.export(&[&Event::UserTaskCanceled {
            user_task_key: 11,
            instance_key: 103,
            canceled_at: 99_999,
        }])
        .unwrap();
        s
    }

    fn body(filter: &Value, sort: &Value, page: Value) -> models::UserTaskSearchQuery {
        let mut q = json!({ "page": page });
        if !filter.is_null() {
            q["filter"] = filter.clone();
        }
        if !sort.is_null() {
            q["sort"] = sort.clone();
        }
        serde_json::from_value(q).unwrap()
    }

    fn both(s: &ReadStore, q: &models::UserTaskSearchQuery) -> Option<(Value, Value)> {
        let legacy = nanobpmn_search::user_task::search_user_tasks(s, Some(q));
        let layer = user_tasks_layer::search(s, Some(q));
        match (layer, legacy) {
            (Ok(None), _) => None,
            (Ok(Some((l, _))), Ok(r)) => Some((
                serde_json::to_value(l).unwrap(),
                serde_json::to_value(r).unwrap(),
            )),
            (Err(layer::LayerError::Cursor(a)), Err(b)) => {
                assert_eq!(a.field, b.field);
                Some((Value::Null, Value::Null))
            }
            (l, r) => panic!("layer {l:?} vs in-memory {:?}", r.map(|_| ())),
        }
    }

    fn filters() -> Vec<Value> {
        vec![
            Value::Null,
            json!({}),
            json!({ "$or": [] }),
            json!({ "userTaskKey": "5" }),
            json!({ "userTaskKey": "999" }),
            json!({ "processInstanceKey": "101" }),
            json!({ "elementInstanceKey": "1003" }),
            json!({ "state": "CREATED" }),
            json!({ "state": "COMPLETED" }),
            json!({ "state": "CANCELED" }),
            json!({ "assignee": "ann" }),
            json!({ "assignee": "nobody" }),
            json!({ "tenantId": "<default>" }),
            json!({ "state": "CREATED", "processInstanceKey": "102" }),
            json!({ "state": "CREATED", "assignee": "bob" }),
            json!({ "processInstanceKey": "101", "assignee": "ann", "userTaskKey": "5" }),
            json!({ "state": "COMPLETED", "elementInstanceKey": "1001", "tenantId": "<default>" }),
        ]
    }

    fn sorts() -> Vec<Value> {
        let mut out = vec![Value::Null];
        for o in ["ASC", "DESC"] {
            out.push(json!([{ "field": "creationDate", "order": o }]));
        }
        out
    }

    /// Every pushed filter, sort and page size: identical results, order and
    /// pagination (cursors, totals) to the in-memory pipeline.
    #[test]
    fn layer_matches_the_in_memory_pipeline() {
        let s = store();
        for filter in filters() {
            for sort in sorts() {
                for limit in [1u64, 4, 7, 100] {
                    let first = body(&filter, &sort, json!({ "limit": limit }));
                    let (l, r) = both(&s, &first)
                        .unwrap_or_else(|| panic!("layer deferred {filter} {sort}"));
                    assert_eq!(l, r, "{filter} {sort} limit {limit}");
                    let mut end = l["page"]["endCursor"].clone();
                    let mut pages = 0;
                    while let Some(after) = end.as_str().map(str::to_owned) {
                        let q = body(&filter, &sort, json!({ "limit": limit, "after": after }));
                        let (l, r) = both(&s, &q).expect("cursor page deferred");
                        assert_eq!(l, r, "{filter} {sort} limit {limit} after {after}");
                        end = l["page"]["endCursor"].clone();
                        pages += 1;
                        assert!(pages <= 31, "paging does not terminate");
                    }
                }
            }
        }
    }

    #[test]
    fn a_cursor_outside_the_result_is_rejected_like_the_in_memory_pipeline() {
        let s = store();
        // Key 999 does not exist; key 3 is completed, outside a CREATED filter.
        for (filter, key) in [(json!({}), 999u64), (json!({ "state": "CREATED" }), 3)] {
            let after = nanobpmn_search::query::encode_cursor(key);
            let q = body(&filter, &Value::Null, json!({ "limit": 2, "after": after }));
            assert_eq!(both(&s, &q), Some((Value::Null, Value::Null)));
        }
    }

    /// What the layer cannot express exactly defers to the in-memory pipeline.
    #[test]
    fn inexpressible_requests_defer() {
        let s = store();
        let page = || json!({ "limit": 2 });
        for (filter, sort) in [
            (json!({ "userTaskKey": "05" }), Value::Null),
            (json!({ "state": "CREATING" }), Value::Null),
            (json!({ "assignee": "" }), Value::Null),
            (json!({ "assignee": { "$like": "a*" } }), Value::Null),
            (json!({ "tenantId": "other" }), Value::Null),
            (json!({ "isSuspended": false }), Value::Null),
            (json!({ "elementId": "t" }), Value::Null),
            (json!({ "candidateGroup": "g" }), Value::Null),
            (
                json!({ "processInstanceVariables": [{ "name": "x", "value": "1" }] }),
                Value::Null,
            ),
            (json!({ "$or": [{ "assignee": "ann" }] }), Value::Null),
            (
                json!({ "processInstanceKey": "101", "assignee": "ann" }),
                Value::Null,
            ),
            (
                json!({ "processInstanceKey": "101", "state": "CREATED", "assignee": "ann" }),
                Value::Null,
            ),
            (Value::Null, json!([{ "field": "priority" }])),
            (
                Value::Null,
                json!([{ "field": "creationDate" }, { "field": "priority" }]),
            ),
        ] {
            let q = body(&filter, &sort, page());
            assert!(
                matches!(user_tasks_layer::search(&s, Some(&q)), Ok(None)),
                "{filter} {sort}"
            );
        }
        let q = body(&Value::Null, &Value::Null, json!({ "from": 2, "limit": 2 }));
        assert!(matches!(user_tasks_layer::search(&s, Some(&q)), Ok(None)));
    }

    #[test]
    fn total_is_capped_with_has_more_total_items() {
        let s = ReadStore::open(None).unwrap();
        let n = layer::TOTAL_CAP as u64 + 3;
        for k in 1..=n {
            s.export(&[&created(k)]).unwrap();
        }
        let q = body(&Value::Null, &Value::Null, json!({ "limit": 1 }));
        let (r, stats) = user_tasks_layer::search(&s, Some(&q)).unwrap().unwrap();
        assert_eq!(r.page.total_items, layer::TOTAL_CAP as i64);
        assert!(r.page.has_more_total_items);
        assert_eq!(stats.rows_returned, 1);
    }

    /// A store that completes tasks right after page key selections (the
    /// count is the first `select_keys`), i.e. between selection and fetch.
    struct CompleteAfterSelect {
        store: ReadStore,
        /// Completed after the first page selection.
        task: u64,
        calls: std::cell::Cell<usize>,
        /// Page selections whose every selected task is completed.
        complete_selected: usize,
    }

    struct Hooked<'a>(&'a CompleteAfterSelect);

    impl std::ops::Deref for Hooked<'_> {
        type Target = ReadStore;
        fn deref(&self) -> &ReadStore {
            &self.0.store
        }
    }

    impl Hooked<'_> {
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
            ReadModelError,
        > {
            let this = self.0;
            let out = this.store.select_keys(resource, spec, opts, residual);
            this.calls.set(this.calls.get() + 1);
            if this.calls.get() >= 2
                && this.calls.get() < 2 + this.complete_selected
                && let Ok((page, _)) = &out
            {
                for &k in &page.items {
                    this.store.export(&[&complete(k as u64)]).unwrap();
                }
            }
            if this.calls.get() == 2 && this.task != 0 {
                this.store.export(&[&complete(this.task)]).unwrap();
            }
            out
        }
    }

    nanobpmn_search::impl_read_source!(CompleteAfterSelect, |s| Hooked(s));

    fn racy(task: u64, complete_selected: usize) -> CompleteAfterSelect {
        CompleteAfterSelect {
            store: store(),
            task,
            calls: std::cell::Cell::new(0),
            complete_selected,
        }
    }

    fn created_filter() -> Value {
        json!({ "state": "CREATED" })
    }

    /// A task completed between key selection and the row fetch is never
    /// served by a `CREATED` search as `COMPLETED`.
    #[test]
    fn created_search_never_serves_a_task_completed_after_selection() {
        let r = racy(1, 0);
        let q = body(&created_filter(), &Value::Null, json!({ "limit": 5 }));
        let (res, _) = user_tasks_layer::search(&r, Some(&q)).unwrap().unwrap();
        assert!(r.calls.get() >= 2, "count + page selection (+ refill)");
        let v = serde_json::to_value(res).unwrap();
        let items = v["items"].as_array().unwrap();
        assert_eq!(items.len(), 5, "{v}");
        for it in items {
            assert_eq!(it["state"], "CREATED", "{it}");
            assert_ne!(it["userTaskKey"], "1", "{it}");
        }
    }

    /// With `limit: 1`, completing the only selected task refills the page
    /// from the next open task and keeps a cursor.
    #[test]
    fn one_row_page_refills_when_its_only_task_is_completed() {
        let r = racy(1, 0);
        let q = body(&created_filter(), &Value::Null, json!({ "limit": 1 }));
        let (res, _) = user_tasks_layer::search(&r, Some(&q)).unwrap().unwrap();
        let v = serde_json::to_value(res).unwrap();
        let items = v["items"].as_array().unwrap();
        assert_eq!(items.len(), 1, "{v}");
        assert_eq!(items[0]["userTaskKey"], "2", "{v}");
        assert!(!v["page"]["endCursor"].is_null(), "{v}");
    }

    /// Every refill past the cap dropped: the page still never ends empty
    /// with a null cursor while open tasks remain.
    #[test]
    fn page_never_ends_empty_when_every_refill_is_dropped() {
        let r = racy(0, layer::MAX_REFILLS + 1);
        let q = body(&created_filter(), &Value::Null, json!({ "limit": 1 }));
        let (res, _) = user_tasks_layer::search(&r, Some(&q)).unwrap().unwrap();
        let v = serde_json::to_value(res).unwrap();
        let items = v["items"].as_array().unwrap();
        assert_eq!(items.len(), 1, "{v}");
        assert_eq!(items[0]["state"], "CREATED", "{v}");
        assert!(!v["page"]["endCursor"].is_null(), "{v}");
    }

    /// Every selection dropped: the request stops at the selection budget
    /// with a read-budget error, never looping or ending with a null cursor.
    #[test]
    fn page_fails_closed_when_the_selection_budget_expires() {
        let r = racy(0, usize::MAX / 2);
        let q = body(&created_filter(), &Value::Null, json!({ "limit": 1 }));
        let err = user_tasks_layer::search(&r, Some(&q)).unwrap_err();
        assert!(
            matches!(
                err,
                layer::LayerError::Read(ReadModelError::RowBudgetExceeded {
                    budget: layer::MAX_SELECTIONS
                })
            ),
            "{err:?}"
        );
        assert!(
            r.calls.get() <= layer::MAX_SELECTIONS + 2,
            "{}",
            r.calls.get()
        );
    }
}

#[cfg(test)]
mod variables_layer_tests {
    use std::collections::BTreeMap;

    use nanobpmn_engine_core::{Event, Value as FeelValue};
    use nanobpmn_read_model::query::ReadModelError;
    use nanobpmn_read_model::{ReadStore, VARIABLE_VALUE_PREVIEW_LEN};
    use nanobpmn_search::models;
    use serde_json::{Value, json};

    use super::{layer, variables_layer};

    /// Instance of scope `scope` (scopes 1000..1005 over instances 100..102;
    /// scope 1000 + i is instance 100 + i % 3).
    fn instance_of(scope: u64) -> u64 {
        100 + (scope - 1000) % 3
    }

    fn set(scope: u64, vars: &[(&str, FeelValue)]) -> Event {
        let variables: BTreeMap<String, FeelValue> = vars
            .iter()
            .map(|(n, v)| (n.to_string(), v.clone()))
            .collect();
        Event::ScopedVariablesUpdated {
            instance_key: instance_of(scope),
            scope_key: scope,
            variables,
        }
    }

    fn store() -> ReadStore {
        let s = ReadStore::open(None).unwrap();
        for scope in 1000..1006u64 {
            for i in 0..5i64 {
                s.export(&[&set(
                    scope,
                    &[
                        (&format!("v{i}"), FeelValue::Int(i)),
                        ("x", FeelValue::Str(format!("s{scope}"))),
                    ],
                )])
                .unwrap();
            }
        }
        // A value long enough to be truncated.
        s.export(&[&set(
            1001,
            &[(
                "big",
                FeelValue::Str("y".repeat(VARIABLE_VALUE_PREVIEW_LEN + 5)),
            )],
        )])
        .unwrap();
        s
    }

    fn body(filter: &Value, sort: &Value, page: Value) -> models::VariableSearchQuery {
        let mut q = json!({ "page": page });
        if !filter.is_null() {
            q["filter"] = filter.clone();
        }
        if !sort.is_null() {
            q["sort"] = sort.clone();
        }
        serde_json::from_value(q).unwrap()
    }

    fn both(
        s: &ReadStore,
        truncate: bool,
        q: &models::VariableSearchQuery,
    ) -> Option<(Value, Value)> {
        let legacy = nanobpmn_search::variable::search_variables(s, truncate, Some(q));
        let layer = variables_layer::search(s, truncate, Some(q));
        match (layer, legacy) {
            (Ok(None), _) => None,
            (Ok(Some((l, _))), Ok(r)) => Some((
                serde_json::to_value(l).unwrap(),
                serde_json::to_value(r).unwrap(),
            )),
            (Err(layer::LayerError::Cursor(a)), Err(b)) => {
                assert_eq!(a.field, b.field);
                Some((Value::Null, Value::Null))
            }
            (l, r) => panic!("layer {l:?} vs in-memory {:?}", r.map(|_| ())),
        }
    }

    /// Some stored variable's key (as the API spells it).
    fn a_key(s: &ReadStore) -> String {
        let q = body(
            &json!({ "scopeKey": "1002", "name": "v3" }),
            &Value::Null,
            json!({}),
        );
        let r = nanobpmn_search::variable::search_variables(s, true, Some(&q)).unwrap();
        r.items[0].variable_key.0.clone()
    }

    fn filters(key: &str) -> Vec<Value> {
        vec![
            Value::Null,
            json!({}),
            json!({ "variableKey": key }),
            json!({ "variableKey": { "$eq": key } }),
            json!({ "variableKey": "999" }),
            json!({ "processInstanceKey": "101" }),
            json!({ "processInstanceKey": { "$eq": "102" } }),
            json!({ "scopeKey": "1001" }),
            json!({ "scopeKey": { "$eq": "1004" } }),
            json!({ "name": "x" }),
            json!({ "name": { "$eq": "v2" } }),
            json!({ "name": "nope" }),
            json!({ "name": "big" }),
            json!({ "tenantId": "<default>" }),
            json!({ "processInstanceKey": "101", "scopeKey": "1001" }),
            json!({ "processInstanceKey": "101", "scopeKey": "1002" }),
            json!({ "processInstanceKey": "100", "name": "x" }),
            json!({ "scopeKey": "1003", "name": "v1", "tenantId": "<default>" }),
            json!({ "variableKey": key, "scopeKey": "1002" }),
            // `value` and `isTruncated` (#4342): SQL equality / `$in`, the
            // rest decided by the residual matcher.
            json!({ "value": "1" }),
            json!({ "value": "\"s1003\"" }),
            json!({ "value": "s1003" }),
            json!({ "value": "nope" }),
            json!({ "value": { "$eq": "4" } }),
            json!({ "value": { "$in": ["0", "\"s1001\"", "7"] } }),
            json!({ "value": { "$in": [] } }),
            json!({ "value": { "$neq": "1" } }),
            json!({ "value": { "$notIn": ["1", "2"] } }),
            json!({ "value": { "$like": "\"s100*" } }),
            json!({ "value": { "$like": "?" } }),
            json!({ "value": { "$exists": true } }),
            json!({ "value": { "$exists": false } }),
            json!({ "value": { "$eq": "1", "$neq": "1" } }),
            json!({ "value": { "$in": ["1", "2"], "$notIn": ["2"] } }),
            json!({ "value": { "$eq": "1", "$like": "*" } }),
            json!({ "isTruncated": true }),
            json!({ "isTruncated": false }),
            json!({ "isTruncated": true, "value": { "$like": "\"y*" } }),
            json!({ "value": "3", "scopeKey": "1004" }),
            json!({ "value": "3", "name": "v3" }),
            json!({ "value": { "$in": ["2", "3"] }, "processInstanceKey": "101" }),
            json!({ "value": "2", "tenantId": "<default>" }),
            // Every operator on the key and name fields (#4364).
            json!({ "variableKey": "05" }),
            json!({ "variableKey": { "$in": [key, "05", "999"] } }),
            json!({ "variableKey": { "$in": [] } }),
            json!({ "variableKey": { "$neq": key } }),
            json!({ "variableKey": { "$neq": "05" } }),
            json!({ "variableKey": { "$notIn": [key, "x"] } }),
            json!({ "variableKey": { "$notIn": [] } }),
            json!({ "variableKey": { "$exists": false } }),
            json!({ "variableKey": { "$exists": true, "$eq": "05" } }),
            json!({ "processInstanceKey": { "$in": ["101", "102"] } }),
            json!({ "processInstanceKey": { "$eq": "101", "$exists": true } }),
            json!({ "processInstanceKey": { "$neq": "101" } }),
            json!({ "processInstanceKey": { "$notIn": ["100", "101"] } }),
            json!({ "scopeKey": { "$notIn": ["1001"] } }),
            json!({ "scopeKey": { "$in": ["1001", "1004", "01003"] } }),
            json!({ "scopeKey": { "$neq": "1002", "$in": ["1002", "1003"] } }),
            json!({ "name": { "$like": "v*" } }),
            json!({ "name": { "$like": "?2" }, "scopeKey": "1003" }),
            json!({ "name": { "$in": ["x", "v1"] } }),
            json!({ "name": { "$in": [] } }),
            json!({ "name": { "$eq": "x", "$neq": "y" } }),
            json!({ "name": { "$neq": "x" } }),
            json!({ "name": { "$notIn": ["x", "v0", "v4"] } }),
            json!({ "name": { "$exists": false } }),
            json!({ "name": { "$exists": true, "$notIn": ["big"] } }),
        ]
    }

    /// Every sort the API accepts: each field, both directions, several
    /// criteria (#4364).
    fn wide_sorts() -> Vec<Value> {
        let mut out = sorts();
        for field in [
            "name",
            "value",
            "scopeKey",
            "processInstanceKey",
            "tenantId",
            "variableKey",
        ] {
            out.push(json!([{ "field": field, "order": "DESC" }]));
            out.push(json!([{ "field": field }]));
        }
        out.extend([
            json!([{ "field": "name" }, { "field": "value", "order": "DESC" }]),
            json!([{ "field": "processInstanceKey", "order": "DESC" }, { "field": "name" }]),
            json!([{ "field": "scopeKey" }, { "field": "variableKey", "order": "DESC" }]),
            json!([{ "field": "tenantId" }, { "field": "value" }, { "field": "name" }]),
            json!([{ "field": "variableKey" }, { "field": "name" }]),
            json!([{ "field": "name" }, { "field": "name", "order": "DESC" }]),
        ]);
        out
    }

    /// Every sort, with forward, backward (`before`) and offset (`from`)
    /// paging: identical pages, order, cursors and totals to the in-memory
    /// pipeline (#4364).
    #[test]
    fn sorts_and_page_windows_match_the_in_memory_pipeline() {
        let s = store();
        let key = a_key(&s);
        let filters = [
            Value::Null,
            json!({ "name": { "$in": ["x", "v1", "big"] } }),
            json!({ "scopeKey": { "$neq": "1002" }, "value": { "$like": "*1*" } }),
            json!({ "variableKey": { "$notIn": [key] }, "processInstanceKey": "101" }),
            json!({ "isTruncated": false, "name": { "$like": "v?" } }),
        ];
        for filter in &filters {
            for sort in wide_sorts() {
                for limit in [3u64, 100] {
                    let mut starts: Vec<String> = Vec::new();
                    let mut after: Option<String> = None;
                    for _ in 0..40 {
                        let mut page = json!({ "limit": limit });
                        if let Some(a) = &after {
                            page["after"] = json!(a);
                        }
                        let (l, r) = both(&s, true, &body(filter, &sort, page))
                            .unwrap_or_else(|| panic!("layer deferred {filter} {sort}"));
                        assert_eq!(l, r, "{filter} {sort} limit {limit} after {after:?}");
                        if let Some(c) = l["page"]["startCursor"].as_str() {
                            starts.push(c.to_owned());
                        }
                        match l["page"]["endCursor"].as_str() {
                            Some(c) => after = Some(c.to_owned()),
                            None => break,
                        }
                    }
                    for before in &starts {
                        let page = json!({ "limit": limit, "before": before });
                        let (l, r) = both(&s, true, &body(filter, &sort, page))
                            .unwrap_or_else(|| panic!("layer deferred {filter} {sort}"));
                        assert_eq!(l, r, "{filter} {sort} limit {limit} before {before}");
                    }
                    for from in [0u64, 1, 2, 7, 29, 1000] {
                        let page = json!({ "limit": limit, "from": from });
                        let (l, r) = both(&s, true, &body(filter, &sort, page))
                            .unwrap_or_else(|| panic!("layer deferred {filter} {sort}"));
                        assert_eq!(l, r, "{filter} {sort} limit {limit} from {from}");
                    }
                }
            }
        }
        // A backward page without a cursor is the first page; a `before`
        // cursor outside the result is rejected like the in-memory pipeline.
        let q = body(
            &Value::Null,
            &Value::Null,
            json!({ "limit": 2, "before": null }),
        );
        let (l, r) = both(&s, true, &q).unwrap();
        assert_eq!(l, r);
        for (filter, key) in [
            (json!({}), 999u64),
            (json!({ "scopeKey": "1001" }), key.parse().unwrap()),
        ] {
            let before = nanobpmn_search::query::encode_cursor(key);
            let q = body(
                &filter,
                &Value::Null,
                json!({ "limit": 2, "before": before }),
            );
            assert_eq!(both(&s, true, &q), Some((Value::Null, Value::Null)));
        }
    }

    fn sorts() -> Vec<Value> {
        vec![
            Value::Null,
            json!([]),
            json!([{ "field": "variableKey" }]),
            json!([{ "field": "variableKey", "order": "ASC" }]),
        ]
    }

    /// Every pushed filter, sort, page size and truncation setting: identical
    /// results, order and pagination (cursors, totals) to the in-memory
    /// pipeline.
    #[test]
    fn layer_matches_the_in_memory_pipeline() {
        let s = store();
        let key = a_key(&s);
        for filter in filters(&key) {
            for sort in sorts() {
                for truncate in [true, false] {
                    for limit in [1u64, 4, 7, 100] {
                        let first = body(&filter, &sort, json!({ "limit": limit }));
                        let (l, r) = both(&s, truncate, &first)
                            .unwrap_or_else(|| panic!("layer deferred {filter} {sort}"));
                        assert_eq!(l, r, "{filter} {sort} limit {limit}");
                        let mut end = l["page"]["endCursor"].clone();
                        let mut pages = 0;
                        while let Some(after) = end.as_str().map(str::to_owned) {
                            let q = body(&filter, &sort, json!({ "limit": limit, "after": after }));
                            let (l, r) = both(&s, truncate, &q).expect("cursor page deferred");
                            assert_eq!(l, r, "{filter} {sort} limit {limit} after {after}");
                            end = l["page"]["endCursor"].clone();
                            pages += 1;
                            assert!(pages <= 70, "paging does not terminate");
                        }
                    }
                }
            }
        }
    }

    /// A caller's read scope (#2704), decided by the residual: identical
    /// results to the in-memory pipeline's scoped match, for every filter.
    #[test]
    fn scoped_layer_matches_the_in_memory_pipeline() {
        use nanobpmn_engine_core::identity::read_scope::ReadScope;
        let s = store();
        let key = a_key(&s);
        let ids: std::collections::BTreeSet<String> = s
            .variables_matching(&nanobpmn_read_model::VariablePushdown::default())
            .into_iter()
            .map(|v| v.process_definition_id)
            .collect();
        let mut scopes = vec![
            ReadScope::none(),
            ReadScope::Only(["zzz".to_string()].into()),
        ];
        scopes.extend(ids.iter().map(|id| ReadScope::Only([id.clone()].into())));
        for visible in scopes {
            for filter in filters(&key) {
                for limit in [1u64, 4, 100] {
                    let mut after: Option<String> = None;
                    for _ in 0..70 {
                        let mut page = json!({ "limit": limit });
                        if let Some(a) = &after {
                            page["after"] = json!(a);
                        }
                        let q = body(&filter, &Value::Null, page);
                        let l = variables_layer::search_visible(&s, true, Some(&q), &visible)
                            .unwrap()
                            .unwrap_or_else(|| panic!("scoped layer deferred {filter}"));
                        let r = nanobpmn_search::variable::search_variables_visible(
                            &s,
                            true,
                            Some(&q),
                            &visible,
                        )
                        .unwrap();
                        let l = serde_json::to_value(l.0).unwrap();
                        assert_eq!(l, serde_json::to_value(r).unwrap(), "{filter} {visible:?}");
                        match l["page"]["endCursor"].as_str() {
                            Some(c) => after = Some(c.to_owned()),
                            None => break,
                        }
                    }
                }
            }
        }
    }

    /// SQL-exact `value` forms (plain, `$eq`, `$in` up to the bind limit,
    /// including an empty list) need no residual, so they never spend the
    /// residual budget; an oversized `$in` pushes nothing to SQL (no bind
    /// overflow) and is decided by the residual (#4342).
    #[test]
    fn value_filters_are_residual_only_when_sql_cannot_decide_them() {
        let pred = |v: Value| {
            let f: models::VariableFilter = serde_json::from_value(json!({ "value": v })).unwrap();
            variables_layer::predicates(&f).unwrap()
        };
        let marker = variables_layer::residual_marker();
        let max = nanobpmn_read_model::PUSHDOWN_MAX_IN;
        let list = |n: usize| (0..n).map(|i| json!(format!("{i}"))).collect::<Vec<_>>();
        for exact in [
            json!("1"),
            json!({ "$eq": "1" }),
            json!({ "$in": [] }),
            json!({ "$in": list(max) }),
        ] {
            let p = pred(exact.clone());
            assert!(!p.contains(&marker), "{exact}");
            assert_eq!(p.len(), 1, "{exact}");
        }
        for residual in [json!({ "$in": list(max + 1) }), json!({ "$like": "1*" })] {
            assert_eq!(pred(residual.clone()), vec![marker.clone()], "{residual}");
        }
        // Exact forms run without a residual: a budget of one row still
        // admits the page's own rows.
        let s = store();
        for v in [
            json!({ "$in": [] }),
            json!({ "$in": list(max) }),
            json!("1"),
        ] {
            let q = body(&json!({ "value": v }), &Value::Null, json!({ "limit": 2 }));
            variables_layer::search_with_budget(
                &s,
                true,
                Some(&q),
                &nanobpmn_engine_core::identity::read_scope::ReadScope::All,
                1,
            )
            .unwrap_or_else(|e| panic!("{v}: {e:?}"))
            .unwrap();
        }
        // An oversized list is served (by the residual), never a bind error.
        let q = body(
            &json!({ "value": { "$in": list(40_000) } }),
            &Value::Null,
            json!({ "limit": 2 }),
        );
        variables_layer::search(&s, true, Some(&q))
            .unwrap()
            .unwrap();
    }

    /// A residual search that would read more candidates than its budget
    /// fails with the budget error (the handler's 400), never a full scan.
    #[test]
    fn a_residual_search_past_its_budget_fails() {
        use nanobpmn_engine_core::identity::read_scope::ReadScope;
        let s = store();
        let q = body(
            &json!({ "value": { "$like": "nothing*" } }),
            &Value::Null,
            json!({ "limit": 2 }),
        );
        assert!(matches!(
            variables_layer::search_with_budget(&s, true, Some(&q), &ReadScope::All, 5),
            Err(layer::LayerError::Read(
                ReadModelError::RowBudgetExceeded { .. }
            ))
        ));
    }

    /// A client-chosen offset never raises the scan allowance (#4387): a
    /// residual search skipping past its budget fails, as it would without
    /// the offset.
    #[test]
    fn an_offset_never_raises_the_scan_budget() {
        use nanobpmn_engine_core::identity::read_scope::ReadScope;
        let s = store();
        let q = body(
            &json!({ "value": { "$like": "*" } }),
            &Value::Null,
            json!({ "limit": 1, "from": 20 }),
        );
        assert!(matches!(
            variables_layer::search_with_budget(&s, true, Some(&q), &ReadScope::All, 5),
            Err(layer::LayerError::Read(
                ReadModelError::RowBudgetExceeded { .. }
            ))
        ));
    }

    /// A large offset skips in bounded chunks yet lands on the same row as
    /// the in-memory pipeline.
    #[test]
    fn a_large_offset_skips_in_chunks_to_the_right_row() {
        use nanobpmn_engine_core::identity::read_scope::ReadScope;
        let s = ReadStore::open(None).unwrap();
        let n = layer::SKIP_CHUNK * 2 + 7;
        let vars: BTreeMap<String, FeelValue> = (0..n)
            .map(|i| (format!("v{i:05}"), FeelValue::Int(i as i64)))
            .collect();
        s.export(&[&Event::ScopedVariablesUpdated {
            instance_key: 100,
            scope_key: 1000,
            variables: vars,
        }])
        .unwrap();
        let from = layer::SKIP_CHUNK * 2 + 3;
        let q = body(
            &json!({}),
            &json!([{ "field": "name" }]),
            json!({ "limit": 2, "from": from }),
        );
        let (l, _) =
            variables_layer::search_with_budget(&s, true, Some(&q), &ReadScope::All, usize::MAX)
                .unwrap()
                .unwrap();
        let names: Vec<&str> = l.items.iter().map(|v| v.name.as_str()).collect();
        assert_eq!(names, [format!("v{from:05}"), format!("v{:05}", from + 1)]);
    }

    /// An explicit indexed sort past the budget, with no residual in the
    /// filter, falls back to the in-memory pipeline that answered it before
    /// (#4364) rather than turning into a 400.
    #[test]
    fn an_indexed_sort_past_its_budget_falls_back() {
        use nanobpmn_engine_core::identity::read_scope::ReadScope;
        let s = store();
        let q = body(
            &json!({ "name": "big" }),
            &json!([{ "field": "name" }]),
            json!({ "limit": 1 }),
        );
        let r = variables_layer::search_with_budget(&s, true, Some(&q), &ReadScope::All, 0);
        assert!(
            !matches!(r, Err(layer::LayerError::Read(_))),
            "an indexed sort must fall back, not fail: {:?}",
            r.as_ref().err().map(|_| ())
        );
    }

    /// An explicit sort that normalizes away (`tenantId`) is still a shape
    /// the in-memory pipeline answered: past the budget it falls back.
    #[test]
    fn a_sort_normalized_away_past_its_budget_falls_back() {
        use nanobpmn_engine_core::identity::read_scope::ReadScope;
        let s = ReadStore::open(None).unwrap();
        let n = layer::SKIP_CHUNK * 30;
        let mut vars: BTreeMap<String, FeelValue> = (0..n)
            .map(|i| (format!("v{i:05}"), FeelValue::Int(i as i64)))
            .collect();
        vars.insert("zz".into(), FeelValue::Str("hit".into()));
        s.export(&[&Event::ScopedVariablesUpdated {
            instance_key: 100,
            scope_key: 1000,
            variables: vars,
        }])
        .unwrap();
        let q = body(
            &json!({ "value": "hit" }),
            &json!([{ "field": "tenantId" }]),
            json!({ "limit": 1 }),
        );
        let r = variables_layer::search_with_budget(&s, true, Some(&q), &ReadScope::All, 0);
        assert!(
            !matches!(r, Err(layer::LayerError::Read(_))),
            "a normalized-away sort must fall back, not fail"
        );
    }

    /// Offset skip selections share one cumulative SQLite execution
    /// allowance: an unindexed sort re-sorted per chunk cannot outspend the
    /// scan budget just because each selection arms a fresh one (#4387).
    #[test]
    fn offset_skips_share_one_execution_allowance() {
        let s = ReadStore::open(None).unwrap();
        let n = layer::SKIP_CHUNK * 30;
        let vars: BTreeMap<String, FeelValue> = (0..n)
            .map(|i| (format!("v{i:05}"), FeelValue::Int(((i * 7919) % n) as i64)))
            .collect();
        s.export(&[&Event::ScopedVariablesUpdated {
            instance_key: 100,
            scope_key: 1000,
            variables: vars,
        }])
        .unwrap();
        let from = n - 2;
        let q = body(
            &json!({}),
            &json!([{ "field": "value" }]),
            json!({ "limit": 1, "from": from }),
        );
        let r = variables_layer::search_with_budget(
            &s,
            true,
            Some(&q),
            &nanobpmn_engine_core::identity::read_scope::ReadScope::All,
            n * 2,
        );
        assert!(
            matches!(
                r,
                Ok(None)
                    | Err(layer::LayerError::Read(
                        ReadModelError::RowBudgetExceeded { .. }
                    ))
            ),
            "cumulative skip work must hit the budget"
        );
    }

    /// A row whose sort value changes between key selection and fetch is
    /// never served at its stale slot: the page stays in sort order.
    #[test]
    fn a_row_moved_after_selection_never_breaks_the_page_order() {
        use nanobpmn_read_model::query::Sort;
        use nanobpmn_read_model::query::resources::remaining::VARIABLES;
        let s = store();
        let sort = vec![Sort {
            field: "value".to_string(),
            descending: false,
        }];
        let fetch = |keys: &[u64]| {
            let mut rows = variables_layer::fetch(&s, keys);
            // The first selected row is updated to sort last.
            if let Some(r) = rows.first_mut() {
                r.value = "\u{10FFFF}".to_string();
            }
            rows
        };
        let served = layer::serve_window(
            &s,
            layer::WindowRequest {
                resource: &VARIABLES,
                predicates: Vec::new(),
                sort: sort.clone(),
                window: layer::Window::After(None),
                pinned: None,
                limit: 3,
                fetch: &fetch,
                keep: &|_| true,
                position: &|r| variables_layer::position(r, &sort),
                residual: None,
                scan_budget: None,
            },
        )
        .unwrap();
        let values: Vec<&str> = served.rows.iter().map(|r| r.value.as_str()).collect();
        let mut sorted = values.clone();
        sorted.sort_unstable();
        assert_eq!(values, sorted);
        assert!(!values.contains(&"\u{10FFFF}"));
    }

    /// A still-matching row that moves between selection and fetch on the
    /// terminal selection is reselected at its new position, never dropped
    /// into an empty page with null cursors (#4387).
    #[test]
    fn a_row_moved_on_the_terminal_selection_is_reselected() {
        use std::cell::Cell;

        use nanobpmn_read_model::query::Sort;
        use nanobpmn_read_model::query::resources::remaining::VARIABLES;
        let s = ReadStore::open(None).unwrap();
        s.export(&[&Event::ScopedVariablesUpdated {
            instance_key: 100,
            scope_key: 1000,
            variables: [("a".to_string(), FeelValue::Int(1))].into_iter().collect(),
        }])
        .unwrap();
        let sort = vec![Sort {
            field: "value".to_string(),
            descending: false,
        }];
        let calls = Cell::new(0u32);
        let fetch = |keys: &[u64]| {
            let mut rows = variables_layer::fetch(&s, keys);
            if calls.get() == 0 {
                // The row's value changes from 1 to 9 after selection.
                for r in &mut rows {
                    r.value = "9".to_string();
                }
            }
            calls.set(calls.get() + 1);
            rows
        };
        let served = layer::serve_window(
            &s,
            layer::WindowRequest {
                resource: &VARIABLES,
                predicates: Vec::new(),
                sort: sort.clone(),
                window: layer::Window::After(None),
                pinned: None,
                limit: 1,
                fetch: &fetch,
                keep: &|_| true,
                position: &|r| variables_layer::position(r, &sort),
                residual: None,
                scan_budget: None,
            },
        )
        .unwrap();
        assert_eq!(served.rows.len(), 1, "the live match must be served");
        assert_eq!(served.rows[0].name, "a");
    }

    /// A refill never serves a key already on the page: a retained row
    /// whose sort value changed between selections can be selected again at
    /// its new position, and is then dropped, not served twice (#4387).
    #[test]
    fn a_refill_never_serves_a_retained_row_twice() {
        use std::cell::Cell;

        use nanobpmn_read_model::query::Sort;
        use nanobpmn_read_model::query::resources::remaining::VARIABLES;
        let s = ReadStore::open(None).unwrap();
        let vars: BTreeMap<String, FeelValue> = [("a", 1), ("b", 2), ("c", 3), ("d", 4)]
            .into_iter()
            .map(|(n, v)| (n.to_string(), FeelValue::Int(v)))
            .collect();
        s.export(&[&Event::ScopedVariablesUpdated {
            instance_key: 100,
            scope_key: 1000,
            variables: vars,
        }])
        .unwrap();
        let sort = vec![Sort {
            field: "value".to_string(),
            descending: false,
        }];
        let calls = Cell::new(0u32);
        let fetch = |keys: &[u64]| {
            let mut rows = variables_layer::fetch(&s, keys);
            if calls.get() == 0 {
                // "c" vanishes before the fetch, and the retained "a" then
                // moves to sort between "c" and "d".
                rows.retain(|r| r.name != "c");
                s.export(&[&Event::ScopedVariablesUpdated {
                    instance_key: 100,
                    scope_key: 1000,
                    variables: [("a".to_string(), FeelValue::Int(35))]
                        .into_iter()
                        .collect(),
                }])
                .unwrap();
            }
            calls.set(calls.get() + 1);
            rows
        };
        let served = layer::serve_window(
            &s,
            layer::WindowRequest {
                resource: &VARIABLES,
                predicates: Vec::new(),
                sort: sort.clone(),
                window: layer::Window::After(None),
                pinned: None,
                limit: 3,
                fetch: &fetch,
                keep: &|_| true,
                position: &|r| variables_layer::position(r, &sort),
                residual: None,
                scan_budget: None,
            },
        )
        .unwrap();
        let names: Vec<&str> = served.rows.iter().map(|r| r.name.as_str()).collect();
        let mut unique = names.clone();
        unique.sort_unstable();
        unique.dedup();
        assert_eq!(unique.len(), names.len(), "duplicate row served: {names:?}");
    }

    /// A scope that admits nothing answers an empty page, never the budget
    /// error, whatever the budget.
    #[test]
    fn an_empty_scope_answers_an_empty_page_within_any_budget() {
        use nanobpmn_engine_core::identity::read_scope::ReadScope;
        let s = store();
        let q = body(&json!({}), &Value::Null, json!({ "limit": 2 }));
        let (r, _) = variables_layer::search_with_budget(&s, true, Some(&q), &ReadScope::none(), 5)
            .unwrap()
            .unwrap();
        assert!(r.items.is_empty());
        assert_eq!(r.page.total_items, 0);
        assert!(!r.page.has_more_total_items);
    }

    /// An empty scope still rejects an `after` cursor, as the in-memory
    /// pipeline does for a cursor absent from its (empty) result.
    #[test]
    fn an_empty_scope_rejects_an_after_cursor() {
        use nanobpmn_engine_core::identity::read_scope::ReadScope;
        let s = store();
        let key: u64 = a_key(&s).parse().unwrap();
        let after = nanobpmn_search::query::encode_cursor(key);
        let q = body(
            &json!({}),
            &Value::Null,
            json!({ "limit": 2, "after": after }),
        );
        assert!(matches!(
            variables_layer::search_with_budget(&s, true, Some(&q), &ReadScope::none(), 5),
            Err(layer::LayerError::Cursor(_))
        ));
        assert!(
            nanobpmn_search::variable::search_variables_visible(
                &s,
                true,
                Some(&q),
                &ReadScope::none()
            )
            .is_err()
        );
    }

    /// A read scope is an indexed predicate (#4364), not a residual: a
    /// scoped search is served on the layer within any budget, never the
    /// in-memory fallback.
    #[test]
    fn a_read_scope_is_served_without_a_residual() {
        use nanobpmn_engine_core::identity::read_scope::ReadScope;
        let s = store();
        for visible in [
            ReadScope::Only(["zzz".to_string()].into()),
            ReadScope::Only(process_ids(&s)),
        ] {
            for page in [json!({ "limit": 2 }), json!({ "limit": 2, "from": 3 })] {
                let q = body(&json!({}), &Value::Null, page);
                let (l, _) = variables_layer::search_with_budget(&s, true, Some(&q), &visible, 1)
                    .unwrap()
                    .unwrap_or_else(|| panic!("scoped search fell back {visible:?}"));
                let r = nanobpmn_search::variable::search_variables_visible(
                    &s,
                    true,
                    Some(&q),
                    &visible,
                )
                .unwrap();
                assert_eq!(
                    serde_json::to_value(l).unwrap(),
                    serde_json::to_value(r).unwrap()
                );
            }
        }
    }

    /// A scope past the bind limit is decided by the residual and still
    /// answers like the in-memory pipeline.
    #[test]
    fn an_oversized_scope_matches_the_in_memory_pipeline() {
        use nanobpmn_engine_core::identity::read_scope::ReadScope;
        let s = store();
        let mut ids = process_ids(&s);
        ids.extend((0..=nanobpmn_read_model::PUSHDOWN_MAX_IN).map(|i| format!("p{i}")));
        let visible = ReadScope::Only(ids);
        let q = body(&json!({ "name": "x" }), &Value::Null, json!({ "limit": 4 }));
        let (l, _) = variables_layer::search_visible(&s, true, Some(&q), &visible)
            .unwrap()
            .unwrap();
        let r = nanobpmn_search::variable::search_variables_visible(&s, true, Some(&q), &visible)
            .unwrap();
        assert_eq!(
            serde_json::to_value(l).unwrap(),
            serde_json::to_value(r).unwrap()
        );
    }

    /// The stored rows' process ids.
    fn process_ids(s: &ReadStore) -> std::collections::BTreeSet<String> {
        s.variables_matching(&nanobpmn_read_model::VariablePushdown::default())
            .into_iter()
            .map(|v| v.process_definition_id)
            .collect()
    }

    /// A scoped search whose filter itself needs the residual keeps the
    /// budget error (the handler's 400).
    #[test]
    fn a_scoped_value_search_past_its_budget_fails() {
        use nanobpmn_engine_core::identity::read_scope::ReadScope;
        let s = store();
        let visible = ReadScope::Only(process_ids(&s));
        let q = body(
            &json!({ "value": { "$like": "nothing*" } }),
            &Value::Null,
            json!({ "limit": 2 }),
        );
        assert!(matches!(
            variables_layer::search_with_budget(&s, true, Some(&q), &visible, 5),
            Err(layer::LayerError::Read(
                ReadModelError::RowBudgetExceeded { .. }
            ))
        ));
    }

    /// When only the count runs past the budget, the page is still served
    /// and the total is reported as a lower bound.
    #[test]
    fn a_count_past_the_budget_reports_a_lower_bound() {
        use nanobpmn_engine_core::identity::read_scope::ReadScope;
        let s = ReadStore::open(None).unwrap();
        let n = layer::TOTAL_CAP + 3;
        let vars: Vec<(String, FeelValue)> = (0..n)
            .map(|i| (format!("n{i:06}"), FeelValue::Int(i as i64 % 2)))
            .collect();
        let refs: Vec<(&str, FeelValue)> =
            vars.iter().map(|(n, v)| (n.as_str(), v.clone())).collect();
        s.export(&[&set(1000, &refs)]).unwrap();
        let q = body(
            &json!({ "value": { "$like": "0" } }),
            &Value::Null,
            json!({ "limit": 2 }),
        );
        // Half the rows match: the page finds its rows well inside the
        // budget, the count reads every row, past it.
        let (r, _) = variables_layer::search_with_budget(&s, true, Some(&q), &ReadScope::All, 50)
            .unwrap()
            .unwrap();
        assert_eq!(r.items.len(), 2);
        assert!(r.items.iter().all(|i| i.value == "0"));
        assert_eq!(r.page.total_items, 2);
        assert!(r.page.has_more_total_items);
    }

    /// A SQL-exact value filter keeps the scan allowance without a
    /// residual (#4342): sparse matches far past the page size are found
    /// rather than failing the page's row budget.
    #[test]
    fn exact_value_filters_keep_the_scan_budget_for_sparse_matches() {
        use nanobpmn_engine_core::identity::read_scope::ReadScope;
        let s = ReadStore::open(None).unwrap();
        let n = 20_000;
        let vars: Vec<(String, FeelValue)> = (0..n)
            .map(|i| {
                let v = if (15_000..15_003).contains(&i) { 7 } else { 0 };
                (format!("n{i:06}"), FeelValue::Int(v))
            })
            .collect();
        let refs: Vec<(&str, FeelValue)> =
            vars.iter().map(|(n, v)| (n.as_str(), v.clone())).collect();
        s.export(&[&set(1000, &refs)]).unwrap();
        for v in [json!("7"), json!({ "$eq": "7" }), json!({ "$in": ["7"] })] {
            let q = body(&json!({ "value": v }), &Value::Null, json!({ "limit": 2 }));
            let (r, _) =
                variables_layer::search_with_budget(&s, true, Some(&q), &ReadScope::All, 50_000)
                    .unwrap_or_else(|e| panic!("{v}: {e:?}"))
                    .unwrap();
            assert_eq!(r.items.len(), 2, "{v}");
            assert!(r.items.iter().all(|i| i.value == "7"), "{v}");
            assert_eq!(r.page.total_items, 3, "{v}");
        }
    }

    #[test]
    fn a_cursor_outside_the_result_is_rejected_like_the_in_memory_pipeline() {
        let s = store();
        let key: u64 = a_key(&s).parse().unwrap();
        // Key 999 does not exist; `key` is in scope 1002, outside scope 1001.
        for (filter, key) in [(json!({}), 999u64), (json!({ "scopeKey": "1001" }), key)] {
            let after = nanobpmn_search::query::encode_cursor(key);
            let q = body(&filter, &Value::Null, json!({ "limit": 2, "after": after }));
            assert_eq!(both(&s, true, &q), Some((Value::Null, Value::Null)));
        }
    }

    /// Only a tenant the store never holds defers to the in-memory
    /// pipeline (which answers it with no rows).
    #[test]
    fn inexpressible_requests_defer() {
        let s = store();
        let q = body(
            &json!({ "tenantId": "other" }),
            &Value::Null,
            json!({ "limit": 2 }),
        );
        assert!(matches!(
            variables_layer::search(&s, true, Some(&q)),
            Ok(None)
        ));
    }

    #[test]
    fn total_is_capped_with_has_more_total_items() {
        let s = ReadStore::open(None).unwrap();
        let n = layer::TOTAL_CAP + 3;
        let vars: Vec<(String, FeelValue)> = (0..n)
            .map(|i| (format!("n{i}"), FeelValue::Int(1)))
            .collect();
        let refs: Vec<(&str, FeelValue)> =
            vars.iter().map(|(n, v)| (n.as_str(), v.clone())).collect();
        s.export(&[&set(1000, &refs)]).unwrap();
        let q = body(&Value::Null, &Value::Null, json!({ "limit": 1 }));
        let (r, stats) = variables_layer::search(&s, true, Some(&q))
            .unwrap()
            .unwrap();
        assert_eq!(r.page.total_items, layer::TOTAL_CAP as i64);
        assert!(r.page.has_more_total_items);
        assert_eq!(stats.rows_returned, 1);
    }

    /// A store that deletes instance histories (their variables included)
    /// right after page key selections (the count is the first
    /// `select_keys`), i.e. between selection and fetch.
    struct DeleteAfterSelect {
        store: ReadStore,
        /// Page selections whose selected variables' instances are deleted.
        delete_selected: usize,
        calls: std::cell::Cell<usize>,
    }

    struct Hooked<'a>(&'a DeleteAfterSelect);

    impl std::ops::Deref for Hooked<'_> {
        type Target = ReadStore;
        fn deref(&self) -> &ReadStore {
            &self.0.store
        }
    }

    impl Hooked<'_> {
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
            ReadModelError,
        > {
            let this = self.0;
            let out = this.store.select_keys(resource, spec, opts, residual);
            this.calls.set(this.calls.get() + 1);
            if this.calls.get() >= 2
                && this.calls.get() < 2 + this.delete_selected
                && let Ok((page, _)) = &out
            {
                let rows = this
                    .store
                    .variables_matching(&nanobpmn_read_model::VariablePushdown {
                        keys: Some(page.items.iter().map(|k| *k as u64).collect()),
                        ..Default::default()
                    });
                for r in rows {
                    this.store
                        .export(&[&Event::ProcessInstanceHistoryDeleted {
                            instance_key: r.instance_key,
                        }])
                        .unwrap();
                }
            }
            out
        }
    }

    nanobpmn_search::impl_read_source!(DeleteAfterSelect, |s| Hooked(s));

    fn racy(delete_selected: usize) -> DeleteAfterSelect {
        DeleteAfterSelect {
            store: store(),
            delete_selected,
            calls: std::cell::Cell::new(0),
        }
    }

    /// The first selection's variables vanish before the fetch: the page
    /// refills from the remaining instances and keeps a cursor, serving
    /// only rows that still exist.
    #[test]
    fn page_refills_when_its_selected_variables_are_deleted() {
        let r = racy(1);
        let q = body(&json!({ "name": "x" }), &Value::Null, json!({ "limit": 1 }));
        let (res, _) = variables_layer::search(&r, true, Some(&q))
            .unwrap()
            .unwrap();
        assert!(r.calls.get() >= 3, "count + selection + refill");
        let v = serde_json::to_value(res).unwrap();
        let items = v["items"].as_array().unwrap();
        assert_eq!(items.len(), 1, "{v}");
        assert_eq!(items[0]["name"], "x", "{v}");
        assert!(!v["page"]["endCursor"].is_null(), "{v}");
        // The served row still exists.
        let key: u64 = items[0]["variableKey"].as_str().unwrap().parse().unwrap();
        assert_eq!(
            r.store
                .variables_matching(&nanobpmn_read_model::VariablePushdown {
                    keys: Some(vec![key]),
                    ..Default::default()
                })
                .len(),
            1
        );
    }

    /// Every selection dropped: the request stops at the selection budget
    /// with a read-budget error, never looping or ending with a null cursor.
    /// (Three instances hold every variable, so deleting each selection's
    /// instance empties the store within the budget; the result is then an
    /// honest empty page.)
    #[test]
    fn page_never_serves_a_deleted_variable_and_terminates() {
        let r = racy(usize::MAX / 2);
        let q = body(&Value::Null, &Value::Null, json!({ "limit": 1 }));
        match variables_layer::search(&r, true, Some(&q)) {
            Ok(Some((res, _))) => {
                let v = serde_json::to_value(res).unwrap();
                assert_eq!(v["items"], json!([]), "{v}");
                assert!(v["page"]["endCursor"].is_null(), "{v}");
            }
            Err(layer::LayerError::Read(ReadModelError::RowBudgetExceeded { budget })) => {
                assert_eq!(budget, layer::MAX_SELECTIONS)
            }
            other => panic!("{other:?}"),
        }
        assert!(
            r.calls.get() <= layer::MAX_SELECTIONS + 2,
            "{}",
            r.calls.get()
        );
    }
}

#[cfg(test)]
mod audit_logs_layer_tests {
    use nano_server_storage::readstore::ReadModel;
    use nanobpmn_read_model::query::ReadModelError;
    use nanobpmn_read_model::{ReadStore, audit_log::AUDIT_FAIL_KEY_BASE};
    use nanobpmn_search::models;
    use serde_json::{Value, json};

    use super::{audit_logs_layer, layer};
    use crate::ServerReadSource;

    /// An exact `auditLogKey` (plain or `$eq`) reads one row by key, so it
    /// skips scan admission; anything else scans (#4392).
    #[test]
    fn fallback_is_selective_only_for_an_exact_key() {
        let f = |v: Value| serde_json::from_value::<models::AuditLogFilter>(v).unwrap();
        assert!(audit_logs_layer::fallback_is_selective(Some(&f(
            json!({"auditLogKey": "7"})
        ))));
        assert!(audit_logs_layer::fallback_is_selective(Some(&f(
            json!({"auditLogKey": {"$eq": "7", "$neq": "8"}})
        ))));
        assert!(!audit_logs_layer::fallback_is_selective(Some(&f(
            json!({"auditLogKey": {"$in": ["7"]}})
        ))));
        assert!(!audit_logs_layer::fallback_is_selective(Some(&f(
            json!({})
        ))));
        assert!(!audit_logs_layer::fallback_is_selective(None));
    }

    /// Inserts entry `key` (shard-local) straight into `store`'s
    /// `audit_logs`: timestamps collide (`k % 5`), and some entries carry no
    /// instance (`k % 7 == 0`) or no user task (`k % 5 == 0`).
    fn insert(store: &ReadStore, key: u64, k: u64) {
        let instance = (!k.is_multiple_of(7)).then_some(100 + (k % 3) as i64);
        let task = (!k.is_multiple_of(5)).then_some(200 + (k % 4) as i64);
        store
            .with_read_conn(|c| {
                c.execute(
                    "INSERT INTO audit_logs (key, operation_type, entity_type, category, \
                     result, actor_type, tenant_id, timestamp_ms, process_instance_key, \
                     user_task_key) VALUES (?1, 'COMPLETE', 'USER_TASK', ?6, \
                     ?2, 'USER', '<default>', ?3, ?4, ?5)",
                    nanobpmn_read_model::query::rusqlite::params![
                        key as i64,
                        if k.is_multiple_of(6) {
                            "FAIL"
                        } else {
                            "SUCCESS"
                        },
                        1_000 + (k % 5) as i64,
                        instance,
                        task,
                        if k.is_multiple_of(4) {
                            "ADMIN"
                        } else {
                            "USER_TASKS"
                        },
                    ],
                )?;
                Ok(())
            })
            .unwrap();
    }

    fn seed(store: &ReadStore, offset: u64) {
        for k in 1..=24u64 {
            insert(store, k, k + offset);
        }
        insert(store, AUDIT_FAIL_KEY_BASE + 1, 3 + offset);
    }

    fn store() -> ReadStore {
        let s = ReadStore::open(None).unwrap();
        seed(&s, 0);
        s
    }

    /// Three shards whose local keys overlap, so a merge over raw keys would
    /// collide and misorder.
    fn sharded() -> ReadModel {
        let m = ReadModel::in_memory_partitions(&[0, 1, 2]);
        for (pid, shard) in m.shards() {
            seed(&shard, pid);
        }
        m
    }

    fn body(filter: &Value, sort: &Value, page: Value) -> models::AuditLogSearchQueryRequest {
        let mut q = json!({ "page": page });
        if !filter.is_null() {
            q["filter"] = filter.clone();
        }
        if !sort.is_null() {
            q["sort"] = sort.clone();
        }
        serde_json::from_value(q).unwrap()
    }

    fn task_body(sort: &Value, page: Value) -> models::UserTaskAuditLogSearchQueryRequest {
        let mut q = json!({ "page": page });
        if !sort.is_null() {
            q["sort"] = sort.clone();
        }
        serde_json::from_value(q).unwrap()
    }

    type Outcome = Result<
        Option<(
            models::AuditLogSearchQueryResult,
            nanobpmn_read_model::query::QueryStats,
        )>,
        layer::LayerError,
    >;

    fn compare(
        layer: Outcome,
        legacy: Result<models::AuditLogSearchQueryResult, nanobpmn_search::query::InvalidCursor>,
    ) -> Option<(Value, Value)> {
        match (layer, legacy) {
            (Ok(None), _) => None,
            (Ok(Some((l, _))), Ok(r)) => Some((
                serde_json::to_value(l).unwrap(),
                serde_json::to_value(r).unwrap(),
            )),
            (Err(layer::LayerError::Cursor(a)), Err(b)) => {
                assert_eq!(a.field, b.field);
                Some((Value::Null, Value::Null))
            }
            (l, r) => panic!("layer {l:?} vs in-memory {:?}", r.map(|_| ())),
        }
    }

    fn filters() -> Vec<Value> {
        vec![
            Value::Null,
            json!({}),
            json!({ "auditLogKey": "3" }),
            json!({ "auditLogKey": { "$eq": "7" } }),
            json!({ "auditLogKey": (AUDIT_FAIL_KEY_BASE + 1).to_string() }),
            json!({ "auditLogKey": "999" }),
            json!({ "processInstanceKey": "101" }),
            json!({ "processInstanceKey": { "$eq": "102" } }),
            json!({ "userTaskKey": "201" }),
            json!({ "userTaskKey": "299" }),
            json!({ "tenantId": "<default>" }),
            json!({ "processInstanceKey": "100", "userTaskKey": "202" }),
            json!({ "auditLogKey": "4", "processInstanceKey": "101" }),
            json!({ "category": "ADMIN" }),
            json!({ "category": { "$in": ["ADMIN", "USER_TASKS"] } }),
            json!({ "category": { "$eq": "ADMIN", "$in": ["USER_TASKS"] } }),
            json!({ "category": { "$in": ["USER_TASKS"] }, "processInstanceKey": "101" }),
        ]
    }

    fn sorts() -> Vec<Value> {
        vec![
            Value::Null,
            json!([]),
            json!([{ "field": "auditLogKey" }]),
            json!([{ "field": "timestamp" }]),
            json!([{ "field": "timestamp", "order": "DESC" }]),
        ]
    }

    /// Follows every page of `run(page)` comparing layer and in-memory.
    fn follow(what: &str, limit: u64, run: &dyn Fn(Value) -> Option<(Value, Value)>) {
        let (l, r) =
            run(json!({ "limit": limit })).unwrap_or_else(|| panic!("layer deferred {what}"));
        assert_eq!(l, r, "{what} limit {limit}");
        let mut end = l["page"]["endCursor"].clone();
        let mut pages = 0;
        while let Some(after) = end.as_str().map(str::to_owned) {
            let (l, r) =
                run(json!({ "limit": limit, "after": after })).expect("cursor page deferred");
            assert_eq!(l, r, "{what} limit {limit} after {after}");
            end = l["page"]["endCursor"].clone();
            pages += 1;
            assert!(pages <= 80, "paging does not terminate");
        }
    }

    /// Every pushed filter, sort and page size: identical results, order and
    /// pagination (cursors, totals) to the in-memory pipeline, on a single
    /// store and on a sharded read model (global keys composed per shard).
    #[test]
    fn layer_matches_the_in_memory_pipeline() {
        let single = store();
        let model = sharded();
        let src = ServerReadSource(&model);
        for filter in filters() {
            for sort in sorts() {
                for limit in [1u64, 4, 7, 100] {
                    let what = format!("{filter} {sort}");
                    follow(&what, limit, &|page| {
                        let q = body(&filter, &sort, page);
                        compare(
                            audit_logs_layer::search(&single, Some(&q)),
                            nanobpmn_search::audit_log::search_audit_logs(
                                &single.audit_logs(),
                                Some(&q),
                            ),
                        )
                    });
                    follow(&format!("sharded {what}"), limit, &|page| {
                        let q = body(&filter, &sort, page);
                        compare(
                            audit_logs_layer::search(&src, Some(&q)),
                            nanobpmn_search::audit_log::search_audit_logs(
                                &model.audit_logs(),
                                Some(&q),
                            ),
                        )
                    });
                }
            }
        }
    }

    /// The bounded fallback read (#4311) selects exactly the rows the filter
    /// admits from the whole table, for pushed and unpushed filter forms, with
    /// global keys, and reports a match set above its cap.
    #[test]
    fn bounded_fallback_reads_the_rows_the_filter_selects() {
        let model = sharded();
        let global = nanobpmn_engine_core::compose_key(2, 5).to_string();
        for filter in filters().into_iter().chain([
            json!({ "auditLogKey": global }),
            json!({ "processInstanceKey": { "$in": ["100", "102"] } }),
            json!({ "processInstanceKey": { "$neq": "101" }, "userTaskKey": "201" }),
            json!({ "userTaskKey": { "$exists": false } }),
            json!({ "result": "FAIL", "processInstanceKey": "101" }),
        ]) {
            let f: models::AuditLogFilter = match &filter {
                Value::Null => models::AuditLogFilter::new(),
                f => serde_json::from_value(f.clone()).unwrap(),
            };
            let keep = |r: &nanobpmn_read_model::AuditLogRow| {
                nanobpmn_search::audit_log::match_audit_log_filter(r, &f)
            };
            let pushed = audit_logs_layer::pushdown(&f);
            let (rows, more) = model.audit_logs_matching(&pushed, 1_000, &keep).unwrap();
            assert!(!more, "{filter}");
            let mut got: Vec<u64> = rows.iter().map(|r| r.key).collect();
            got.sort_unstable();
            let mut want: Vec<u64> = model
                .audit_logs()
                .into_iter()
                .filter(|r| keep(r))
                .map(|r| r.key)
                .collect();
            want.sort_unstable();
            assert_eq!(got, want, "{filter}");
            if want.len() > 1 {
                let cap = want.len() - 1;
                assert!(model.audit_logs_matching(&pushed, cap, &keep).unwrap().1);
                // Not below the scan bound, which also reports more: an
                // unpushed filter reads the whole (small) table.
                let cap = want.len().max(50);
                assert!(!model.audit_logs_matching(&pushed, cap, &keep).unwrap().1);
            }
        }
        // Each expressible part is pushed even when a sibling is not.
        let f = serde_json::from_value(
            json!({ "processInstanceKey": { "$neq": "101" }, "userTaskKey": "201" }),
        )
        .unwrap();
        assert_eq!(audit_logs_layer::pushdown(&f).len(), 1);
        // A residual category operator beside `$in` keeps the `$in` in SQL
        // (#4136): a restricted caller's granted categories stay pushed.
        for residual in [
            json!({ "$neq": "ADMIN" }),
            json!({ "$exists": true }),
            json!({ "$like": "USER*" }),
        ] {
            let mut cat = json!({ "$in": ["USER_TASKS"] });
            cat.as_object_mut()
                .unwrap()
                .extend(residual.as_object().unwrap().clone());
            let f = serde_json::from_value(json!({ "category": cat })).unwrap();
            assert_eq!(audit_logs_layer::pushdown(&f).len(), 1, "{residual}");
        }
    }

    /// An exact `auditLogKey` beside an unpushed sibling is read by key, so
    /// the fallback finds its row whatever the scan cap (#4311): a scan would
    /// report more rows than a cap of 0 admits.
    #[test]
    fn bounded_fallback_reads_an_exact_key_by_key() {
        let model = sharded();
        // Local key 4 on partition 2 seeds `k = 6`: it carries an instance
        // (`k % 7 != 0`), so the `$neq` sibling below admits it (a missing
        // instance never matches `$neq`).
        let key = nanobpmn_engine_core::compose_key(2, 4);
        let global = key.to_string();
        for filter in [
            json!({ "auditLogKey": global }),
            json!({ "auditLogKey": { "$eq": global } }),
            json!({ "auditLogKey": global, "processInstanceKey": { "$neq": "1" } }),
            json!({ "auditLogKey": { "$eq": global, "$exists": true } }),
            json!({ "auditLogKey": { "$eq": global, "$neq": "1" } }),
            json!({ "auditLogKey": { "$eq": global, "$in": [global] } }),
        ] {
            let f: models::AuditLogFilter = serde_json::from_value(filter.clone()).unwrap();
            let (rows, more) = audit_logs_layer::fallback_rows(&model, Some(&f), 0).unwrap();
            assert!(!more, "{filter}");
            assert_eq!(
                rows.iter().map(|r| r.key).collect::<Vec<_>>(),
                vec![key],
                "{filter}"
            );
        }
        // A pinned key its own sibling operator excludes selects nothing.
        let f: models::AuditLogFilter =
            serde_json::from_value(json!({ "auditLogKey": { "$eq": global, "$neq": global } }))
                .unwrap();
        let (rows, more) = audit_logs_layer::fallback_rows(&model, Some(&f), 0).unwrap();
        assert!(rows.is_empty() && !more);
        // A pinned key the sibling excludes selects nothing.
        let f: models::AuditLogFilter =
            serde_json::from_value(json!({ "auditLogKey": global, "userTaskKey": "999999" }))
                .unwrap();
        let (rows, more) = audit_logs_layer::fallback_rows(&model, Some(&f), 0).unwrap();
        assert!(rows.is_empty() && !more);
    }

    /// A global key filter reaches its own shard only.
    #[test]
    fn sharded_key_filter_finds_the_composed_key() {
        let model = sharded();
        let key = nanobpmn_engine_core::compose_key(2, 5);
        let q = body(
            &json!({ "auditLogKey": key.to_string() }),
            &Value::Null,
            json!({}),
        );
        let (r, _) = audit_logs_layer::search(&ServerReadSource(&model), Some(&q))
            .unwrap()
            .unwrap();
        assert_eq!(r.items.len(), 1);
        assert_eq!(r.items[0].audit_log_key.0, key.to_string());
    }

    #[test]
    fn user_task_route_matches_the_in_memory_pipeline() {
        let single = store();
        let model = sharded();
        let src = ServerReadSource(&model);
        for task in [200u64, 201, 203, 299] {
            for sort in sorts() {
                for limit in [1u64, 3, 100] {
                    let what = format!("task {task} {sort}");
                    follow(&what, limit, &|page| {
                        let q = task_body(&sort, page);
                        compare(
                            audit_logs_layer::search_user_task(&single, task, Some(&q)),
                            nanobpmn_search::audit_log::search_user_task_audit_logs(
                                &single.audit_logs_for_user_task(task),
                                Some(&q),
                            ),
                        )
                    });
                    follow(&format!("sharded {what}"), limit, &|page| {
                        let q = task_body(&sort, page);
                        compare(
                            audit_logs_layer::search_user_task(&src, task, Some(&q)),
                            nanobpmn_search::audit_log::search_user_task_audit_logs(
                                &model.audit_logs_for_user_task(task),
                                Some(&q),
                            ),
                        )
                    });
                }
            }
        }
    }

    #[test]
    fn a_cursor_outside_the_result_is_rejected_like_the_in_memory_pipeline() {
        let s = store();
        // Key 999 does not exist; key 1 belongs to instance 101, not 100.
        for (filter, key) in [
            (json!({}), 999u64),
            (json!({ "processInstanceKey": "100" }), 1),
        ] {
            let after = nanobpmn_search::query::encode_cursor(key);
            let q = body(&filter, &Value::Null, json!({ "limit": 2, "after": after }));
            assert_eq!(
                compare(
                    audit_logs_layer::search(&s, Some(&q)),
                    nanobpmn_search::audit_log::search_audit_logs(&s.audit_logs(), Some(&q)),
                ),
                Some((Value::Null, Value::Null))
            );
        }
        // A cursor naming another task's entry, on the user-task route.
        let after = nanobpmn_search::query::encode_cursor(1u64);
        let q = task_body(&Value::Null, json!({ "limit": 2, "after": after }));
        assert_eq!(
            compare(
                audit_logs_layer::search_user_task(&s, 200, Some(&q)),
                nanobpmn_search::audit_log::search_user_task_audit_logs(
                    &s.audit_logs_for_user_task(200),
                    Some(&q),
                ),
            ),
            Some((Value::Null, Value::Null))
        );
    }

    /// What the layer cannot express exactly defers to the in-memory pipeline.
    #[test]
    fn inexpressible_requests_defer() {
        let s = store();
        let page = || json!({ "limit": 2 });
        for (filter, sort) in [
            (json!({ "auditLogKey": "03" }), Value::Null),
            (json!({ "auditLogKey": { "$in": ["3"] } }), Value::Null),
            (json!({ "auditLogKey": { "$neq": "3" } }), Value::Null),
            (
                json!({ "processInstanceKey": { "$eq": "101", "$exists": true } }),
                Value::Null,
            ),
            (json!({ "userTaskKey": { "$eq": "201" } }), Value::Null),
            (json!({ "result": "FAIL" }), Value::Null),
            (json!({ "operationType": "COMPLETE" }), Value::Null),
            (json!({ "actorId": "a" }), Value::Null),
            (json!({ "jobKey": "1" }), Value::Null),
            (json!({ "tenantId": "other" }), Value::Null),
            (Value::Null, json!([{ "field": "actorType" }])),
            (
                Value::Null,
                json!([{ "field": "auditLogKey", "order": "DESC" }]),
            ),
            (
                Value::Null,
                json!([{ "field": "timestamp" }, { "field": "result" }]),
            ),
        ] {
            let q = body(&filter, &sort, page());
            assert!(
                matches!(audit_logs_layer::search(&s, Some(&q)), Ok(None)),
                "{filter} {sort}"
            );
        }
        let q = body(&Value::Null, &Value::Null, json!({ "from": 2, "limit": 2 }));
        assert!(matches!(audit_logs_layer::search(&s, Some(&q)), Ok(None)));
        let q: models::UserTaskAuditLogSearchQueryRequest =
            serde_json::from_value(json!({ "filter": { "result": "FAIL" } })).unwrap();
        assert!(matches!(
            audit_logs_layer::search_user_task(&s, 201, Some(&q)),
            Ok(None)
        ));
    }

    #[test]
    fn total_is_capped_with_has_more_total_items() {
        let s = ReadStore::open(None).unwrap();
        for k in 1..=(layer::TOTAL_CAP as u64 + 3) {
            insert(&s, k, k);
        }
        let q = body(&Value::Null, &Value::Null, json!({ "limit": 1 }));
        let (r, stats) = audit_logs_layer::search(&s, Some(&q)).unwrap().unwrap();
        assert_eq!(r.page.total_items, layer::TOTAL_CAP as i64);
        assert!(r.page.has_more_total_items);
        assert_eq!(stats.rows_returned, 1);
    }

    /// A store that deletes the entries of page key selections (the count
    /// is the first `select_keys`) right after them, i.e. between selection
    /// and fetch (as retention or an instance-history deletion would).
    struct DeleteAfterSelect {
        store: ReadStore,
        /// Page selections whose selected entries are deleted.
        delete_selected: usize,
        calls: std::cell::Cell<usize>,
    }

    struct Hooked<'a>(&'a DeleteAfterSelect);

    impl std::ops::Deref for Hooked<'_> {
        type Target = ReadStore;
        fn deref(&self) -> &ReadStore {
            &self.0.store
        }
    }

    impl Hooked<'_> {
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
            ReadModelError,
        > {
            let this = self.0;
            let out = this.store.select_keys(resource, spec, opts, residual);
            this.calls.set(this.calls.get() + 1);
            if this.calls.get() >= 2
                && this.calls.get() < 2 + this.delete_selected
                && let Ok((page, _)) = &out
            {
                for k in &page.items {
                    this.store
                        .with_read_conn(|c| {
                            c.execute("DELETE FROM audit_logs WHERE key = ?1", [k])?;
                            Ok(())
                        })
                        .unwrap();
                }
            }
            out
        }
    }

    nanobpmn_search::impl_read_source!(DeleteAfterSelect, |s| Hooked(s));

    fn racy(delete_selected: usize) -> DeleteAfterSelect {
        DeleteAfterSelect {
            store: store(),
            delete_selected,
            calls: std::cell::Cell::new(0),
        }
    }

    /// The first selection's entries vanish before the fetch: the page
    /// refills from the rest and keeps a cursor, serving only live entries.
    #[test]
    fn page_refills_when_its_selected_entries_are_deleted() {
        let r = racy(1);
        let q = body(
            &json!({ "processInstanceKey": "101" }),
            &json!([{ "field": "timestamp", "order": "DESC" }]),
            json!({ "limit": 2 }),
        );
        let (res, _) = audit_logs_layer::search(&r, Some(&q)).unwrap().unwrap();
        assert!(r.calls.get() >= 3, "count + selection + refill");
        let v = serde_json::to_value(res).unwrap();
        let items = v["items"].as_array().unwrap();
        assert_eq!(items.len(), 2, "{v}");
        assert!(!v["page"]["endCursor"].is_null(), "{v}");
        for item in items {
            let key: u64 = item["auditLogKey"].as_str().unwrap().parse().unwrap();
            assert_eq!(r.store.audit_logs_by_keys(&[key]).len(), 1, "{v}");
            assert_eq!(item["processInstanceKey"], "101", "{v}");
        }
    }

    /// Every selection deleted: the request ends with an honest empty page
    /// or stops at the selection budget, never looping or serving a deleted
    /// entry.
    #[test]
    fn page_never_serves_a_deleted_entry_and_terminates() {
        let r = racy(usize::MAX / 2);
        let q = body(&Value::Null, &Value::Null, json!({ "limit": 1 }));
        match audit_logs_layer::search(&r, Some(&q)) {
            Ok(Some((res, _))) => {
                let v = serde_json::to_value(res).unwrap();
                assert_eq!(v["items"], json!([]), "{v}");
                assert!(v["page"]["endCursor"].is_null(), "{v}");
            }
            Err(layer::LayerError::Read(ReadModelError::RowBudgetExceeded { budget })) => {
                assert_eq!(budget, layer::MAX_SELECTIONS)
            }
            other => panic!("{other:?}"),
        }
        assert!(
            r.calls.get() <= layer::MAX_SELECTIONS + 2,
            "{}",
            r.calls.get()
        );
    }
}

#[cfg(test)]
mod resources_layer_tests {
    use nano_server_storage::readstore::ReadModel;
    use nanobpmn_read_model::ReadStore;
    use nanobpmn_read_model::query::ReadModelError;
    use nanobpmn_search::models;
    use serde_json::{Value, json};

    use super::{layer, resources_layer, search_resources_in_memory};
    use crate::ServerReadSource;

    const IDS: [&str; 4] = ["alpha", "Zeta", "\u{e9}t\u{e9}", "beta"];
    const NAMES: [&str; 3] = ["a.json", "B.txt", "a.json "];

    /// An exact `resourceKey` (plain or `$eq`) pushes down to at most one row per shard, so it
    /// skips scan admission; anything else scans (#4392).
    #[test]
    fn resource_fallback_is_selective_only_for_an_exact_key() {
        let f = |v: Value| serde_json::from_value::<models::ResourceFilter>(v).unwrap();
        assert!(resources_layer::fallback_is_selective(Some(&f(
            json!({"resourceKey": "7"})
        ))));
        assert!(resources_layer::fallback_is_selective(Some(&f(
            json!({"resourceKey": {"$eq": "7", "$neq": "8"}})
        ))));
        assert!(!resources_layer::fallback_is_selective(Some(&f(
            json!({"resourceKey": {"$in": ["7"]}})
        ))));
        // A non-canonical key is not pushed down, so the read scans.
        assert!(!resources_layer::fallback_is_selective(Some(&f(
            json!({"resourceKey": "07"})
        ))));
        assert!(!resources_layer::fallback_is_selective(Some(&f(
            json!({"resourceKey": {"$eq": "07"}})
        ))));
        assert!(!resources_layer::fallback_is_selective(Some(&f(json!({})))));
        assert!(!resources_layer::fallback_is_selective(None));
    }

    /// Inserts resource `key` straight into `store`'s `resources`: ids,
    /// names, versions and tags collide, some tags are absent, and two
    /// tenants alternate.
    fn insert(store: &ReadStore, key: u64, k: u64) {
        store
            .with_read_conn(|c| {
                c.execute(
                    "INSERT INTO resources (resource_key, resource_id, resource_name, version, \
                     version_tag, content, tenant_id, deployment_key) \
                     VALUES (?1, ?2, ?3, ?4, ?5, 'body', ?6, ?7)",
                    nanobpmn_read_model::query::rusqlite::params![
                        key as i64,
                        IDS[(k % 4) as usize],
                        NAMES[(k % 3) as usize],
                        1 + (k / 4) as i64,
                        (!k.is_multiple_of(5)).then(|| format!("v{}", k % 2)),
                        if k.is_multiple_of(2) {
                            "<default>"
                        } else {
                            "t1"
                        },
                        (k / 3) as i64,
                    ],
                )?;
                Ok(())
            })
            .unwrap();
    }

    fn seed(store: &ReadStore) {
        for k in 1..=24u64 {
            insert(store, k, k);
        }
        // A key in the upper half of the key space (unsigned order).
        insert(store, u64::MAX - 3, 7);
    }

    fn store() -> ReadStore {
        let s = ReadStore::open(None).unwrap();
        seed(&s);
        s
    }

    /// Three shards holding the replicated resources, one of them lagging
    /// (missing some) and one holding an extra row, so a merge must
    /// deduplicate the replicated keys and union the rest.
    fn sharded() -> ReadModel {
        let m = ReadModel::in_memory_partitions(&[0, 1, 2]);
        for (pid, shard) in m.shards() {
            match pid {
                0 => seed(&shard),
                1 => {
                    for k in 1..=12u64 {
                        insert(&shard, k, k);
                    }
                }
                _ => {
                    seed(&shard);
                    insert(&shard, 40, 9);
                }
            }
        }
        m
    }

    fn body(filter: &Value, sort: &Value, page: Value) -> models::ResourceSearchQuery {
        let mut q = json!({ "page": page });
        if !filter.is_null() {
            q["filter"] = filter.clone();
        }
        if !sort.is_null() {
            q["sort"] = sort.clone();
        }
        serde_json::from_value(q).unwrap()
    }

    type Outcome = Result<
        Option<(
            models::ResourceSearchQueryResult,
            nanobpmn_read_model::query::QueryStats,
        )>,
        layer::LayerError,
    >;

    fn compare(
        layer: Outcome,
        legacy: Result<models::ResourceSearchQueryResult, nanobpmn_search::query::InvalidCursor>,
    ) -> Option<(Value, Value)> {
        match (layer, legacy) {
            (Ok(None), _) => None,
            (Ok(Some((l, _))), Ok(r)) => Some((
                serde_json::to_value(l).unwrap(),
                serde_json::to_value(r).unwrap(),
            )),
            (Err(layer::LayerError::Cursor(a)), Err(b)) => {
                assert_eq!(a.field, b.field);
                Some((Value::Null, Value::Null))
            }
            (l, r) => panic!("layer {l:?} vs in-memory {:?}", r.map(|_| ())),
        }
    }

    fn filters() -> Vec<Value> {
        vec![
            Value::Null,
            json!({}),
            json!({ "resourceKey": "3" }),
            json!({ "resourceKey": { "$eq": "7" } }),
            json!({ "resourceKey": (u64::MAX - 3).to_string() }),
            json!({ "resourceKey": "999" }),
            json!({ "resourceId": "alpha" }),
            json!({ "resourceId": "\u{e9}t\u{e9}" }),
            json!({ "resourceId": "nope" }),
            json!({ "resourceName": "a.json" }),
            json!({ "version": 2 }),
            json!({ "versionTag": "v1" }),
            json!({ "tenantId": "t1" }),
            json!({ "tenantId": "<default>" }),
            json!({ "resourceId": "Zeta", "version": 3 }),
            json!({ "resourceKey": "3", "resourceId": "Zeta", "tenantId": "t1" }),
        ]
    }

    /// The bounded fallback read (#4311) selects exactly the rows the filter
    /// admits from the whole table, counts a replicated resource once, and
    /// reports a match set above its cap.
    #[test]
    fn bounded_fallback_reads_the_rows_the_filter_selects() {
        let model = sharded();
        for filter in filters().into_iter().chain([
            json!({ "resourceId": "alpha", "resourceName": "B.txt" }),
            json!({ "resourceId": { "$neq": "alpha" }, "tenantId": "t1" }),
            json!({ "resourceName": { "$like": "a*" } }),
            json!({ "version": { "$gt": 2 } }),
            json!({ "versionTag": { "$exists": false } }),
        ]) {
            let f: models::ResourceFilter = match &filter {
                Value::Null => models::ResourceFilter::new(),
                f => serde_json::from_value(f.clone()).unwrap(),
            };
            let keep =
                |r: &nanobpmn_read_model::ResourceMetaRow| super::match_resource_filter(r, &f);
            let pushed = resources_layer::pushdown(&f);
            let (rows, more) = model
                .resources_meta_matching(&pushed, 1_000, &keep)
                .unwrap();
            assert!(!more, "{filter}");
            let mut got: Vec<u64> = rows.iter().map(|r| r.resource_key).collect();
            got.sort_unstable();
            let mut want: Vec<u64> = model
                .resources_meta()
                .into_iter()
                .filter(|r| keep(r))
                .map(|r| r.resource_key)
                .collect();
            want.sort_unstable();
            assert_eq!(got, want, "{filter}");
            if want.len() > 1 {
                let cap = want.len() - 1;
                assert!(
                    model
                        .resources_meta_matching(&pushed, cap, &keep)
                        .unwrap()
                        .1
                );
                // Not below the scan bound, which also reports more: an
                // unpushed filter reads the whole (small) table.
                let cap = want.len().max(50);
                assert!(
                    !model
                        .resources_meta_matching(&pushed, cap, &keep)
                        .unwrap()
                        .1
                );
            }
        }
        // Each expressible part is pushed even when a sibling is not.
        let f =
            serde_json::from_value(json!({ "resourceId": { "$neq": "alpha" }, "tenantId": "t1" }))
                .unwrap();
        assert_eq!(resources_layer::pushdown(&f).len(), 1);
    }

    /// An `$eq` resource key beside sibling operators still pins the
    /// fallback read to that one row (#4311): with a scan cap below the
    /// table size it returns exactly that resource and reports no more.
    #[test]
    fn bounded_fallback_pins_an_eq_key_beside_siblings() {
        let model = sharded();
        let f: models::ResourceFilter =
            serde_json::from_value(json!({ "resourceKey": { "$eq": "7", "$neq": "8" } })).unwrap();
        let keep = |r: &nanobpmn_read_model::ResourceMetaRow| super::match_resource_filter(r, &f);
        let (rows, more) = model
            .resources_meta_matching(&resources_layer::pushdown(&f), 1, &keep)
            .unwrap();
        assert!(!more);
        let got: Vec<u64> = rows.iter().map(|r| r.resource_key).collect();
        assert_eq!(got, vec![7]);
    }

    /// Two filters no index leads with together would walk one side's
    /// population rejecting the other and exhaust the selection budget on a
    /// large history: the layer defers them, and the in-memory pipeline
    /// answers with the (here empty) page instead of an error.
    #[test]
    fn unindexed_filter_combinations_defer_instead_of_exhausting_the_budget() {
        let s = ReadStore::open(None).unwrap();
        for k in 1..=2_000u64 {
            insert(&s, k, k);
        }
        for filter in [
            json!({ "resourceId": "alpha", "resourceName": "B.txt" }),
            json!({ "resourceId": "beta", "tenantId": "<default>", "versionTag": "v0" }),
            json!({ "resourceName": "a.json", "tenantId": "t1" }),
            json!({ "version": 2, "versionTag": "v1" }),
        ] {
            let q = body(&filter, &Value::Null, json!({ "limit": 2 }));
            assert!(
                matches!(resources_layer::search(&s, Some(&q)), Ok(None)),
                "{filter}"
            );
        }
        // Still served: the key pins one row, and `resourceId` + `version`
        // has its pair index.
        for filter in [
            json!({ "resourceKey": "3", "resourceName": "a.json", "tenantId": "t1" }),
            json!({ "resourceId": "alpha", "version": 2 }),
        ] {
            let q = body(&filter, &Value::Null, json!({ "limit": 2 }));
            assert!(
                matches!(resources_layer::search(&s, Some(&q)), Ok(Some(_))),
                "{filter}"
            );
        }
    }

    /// Filter and sort are admitted together: a single equality whose index
    /// cannot bound the requested sort (`resourceId` sorted by
    /// `resourceName`, …) would sort every match and exhaust the selection
    /// budget on a long history, so it defers; the declared admitted shapes
    /// are still served.
    #[test]
    fn filter_sort_admission_follows_the_declared_shapes() {
        let s = ReadStore::open(None).unwrap();
        for k in 1..=4_000u64 {
            insert(&s, k, k);
        }
        let page = || json!({ "limit": 2 });
        for (filter, sort) in [
            (
                json!({ "resourceId": "alpha" }),
                json!([{ "field": "resourceName" }]),
            ),
            (
                json!({ "resourceId": "alpha" }),
                json!([{ "field": "tenantId", "order": "DESC" }]),
            ),
            (
                json!({ "resourceName": "a.json" }),
                json!([{ "field": "version" }]),
            ),
            (
                json!({ "tenantId": "t1" }),
                json!([{ "field": "resourceId" }]),
            ),
            (
                json!({ "version": 2 }),
                json!([{ "field": "resourceName" }]),
            ),
            (
                json!({ "versionTag": "v1" }),
                json!([{ "field": "version" }]),
            ),
        ] {
            let q = body(&filter, &sort, page());
            assert!(
                matches!(resources_layer::search(&s, Some(&q)), Ok(None)),
                "{filter} {sort}"
            );
            let mem = search_resources_in_memory(&s.resources_meta(), Some(&q));
            assert!(mem.is_ok(), "in-memory answers {filter} {sort}");
        }
        for (filter, sort) in [
            (
                Value::Null,
                json!([{ "field": "resourceName", "order": "DESC" }]),
            ),
            (json!({ "resourceId": "alpha" }), Value::Null),
            (
                json!({ "resourceId": "alpha" }),
                json!([{ "field": "version", "order": "DESC" }]),
            ),
            (json!({ "tenantId": "t1" }), Value::Null),
            (
                json!({ "resourceKey": "3" }),
                json!([{ "field": "resourceName" }]),
            ),
        ] {
            let q = body(&filter, &sort, page());
            assert!(
                matches!(resources_layer::search(&s, Some(&q)), Ok(Some(_))),
                "{filter} {sort}"
            );
        }
    }

    /// Defect-class guard (#4139): every filter × sort × direction on a
    /// store large enough that an unbounded page selection exhausts the
    /// step budget. Each combination either defers (the in-memory pipeline
    /// answers it) or returns exactly the in-memory page; none may error.
    /// Covers every filter field alone and every pair, every sort field
    /// (served by the layer or not) both ways, and multi-field sorts.
    #[test]
    fn every_filter_sort_direction_matches_in_memory_without_budget_errors() {
        let s = ReadStore::open(None).unwrap();
        for k in 1..=20_000u64 {
            insert(&s, k, k);
        }
        let single: Vec<(&str, Value)> = vec![
            ("resourceKey", json!("3")),
            ("resourceId", json!("alpha")),
            ("resourceName", json!("a.json")),
            ("version", json!(2)),
            ("versionTag", json!("v1")),
            ("tenantId", json!("t1")),
        ];
        let mut filters = vec![Value::Null];
        for (i, (f, v)) in single.iter().enumerate() {
            filters.push(json!({ *f: v }));
            for (g, w) in &single[i + 1..] {
                filters.push(json!({ *f: v, *g: w }));
            }
        }
        let fields = [
            "resourceKey",
            "resourceId",
            "resourceName",
            "version",
            "versionTag",
            "tenantId",
            "deploymentKey",
        ];
        let mut sorts = vec![Value::Null];
        for f in fields {
            for order in ["ASC", "DESC"] {
                sorts.push(json!([{ "field": f, "order": order }]));
                for g in ["resourceKey", "version"] {
                    if g != f {
                        sorts.push(json!([
                            { "field": f, "order": order },
                            { "field": g, "order": order }
                        ]));
                    }
                }
            }
        }
        let meta = s.resources_meta();
        for filter in &filters {
            for sort in &sorts {
                let q = body(filter, sort, json!({ "limit": 2 }));
                let layer = resources_layer::search(&s, Some(&q));
                assert!(layer.is_ok(), "{filter} {sort}: {:?}", layer.err());
                let mem = search_resources_in_memory(&meta, Some(&q));
                if let Some((mut l, r)) = compare(layer, mem) {
                    // Past the layer's count cap the total is a lower bound
                    // flagged by `hasMoreTotalItems`; everything else, items
                    // and cursors included, must match exactly.
                    if l["page"]["hasMoreTotalItems"] == json!(true) {
                        let (lt, rt) = (&l["page"]["totalItems"], &r["page"]["totalItems"]);
                        assert!(lt.as_u64() <= rt.as_u64(), "{filter} {sort}: {lt} > {rt}");
                        l["page"]["totalItems"] = rt.clone();
                        l["page"]["hasMoreTotalItems"] = json!(false);
                    }
                    assert_eq!(l, r, "{filter} {sort}");
                }
            }
        }
    }

    fn sorts() -> Vec<Value> {
        let mut out = vec![Value::Null, json!([]), json!([{ "field": "resourceKey" }])];
        for f in ["resourceId", "resourceName", "version", "tenantId"] {
            out.push(json!([{ "field": f }]));
            out.push(json!([{ "field": f, "order": "DESC" }]));
        }
        out
    }

    /// Follows every page of `run(page)` comparing layer and in-memory.
    fn follow(what: &str, limit: u64, run: &dyn Fn(Value) -> Option<(Value, Value)>) {
        // A combination outside the admitted shapes defers (the in-memory
        // pipeline answers it); which ones are served is pinned by
        // `filter_sort_admission_follows_the_declared_shapes`.
        let Some((l, r)) = run(json!({ "limit": limit })) else {
            return;
        };
        assert_eq!(l, r, "{what} limit {limit}");
        let mut end = l["page"]["endCursor"].clone();
        let mut pages = 0;
        while let Some(after) = end.as_str().map(str::to_owned) {
            let (l, r) =
                run(json!({ "limit": limit, "after": after })).expect("cursor page deferred");
            assert_eq!(l, r, "{what} limit {limit} after {after}");
            end = l["page"]["endCursor"].clone();
            pages += 1;
            assert!(pages <= 80, "paging does not terminate");
        }
    }

    /// Every pushed filter, sort and page size: identical results, order and
    /// pagination (cursors, totals) to the in-memory pipeline, on a single
    /// store and on a sharded read model (replicated rows kept once).
    #[test]
    fn layer_matches_the_in_memory_pipeline() {
        let single = store();
        let model = sharded();
        let src = ServerReadSource(&model);
        for filter in filters() {
            for sort in sorts() {
                for limit in [1u64, 4, 7, 100] {
                    let what = format!("{filter} {sort}");
                    follow(&what, limit, &|page| {
                        let q = body(&filter, &sort, page);
                        compare(
                            resources_layer::search(&single, Some(&q)),
                            search_resources_in_memory(&single.resources_meta(), Some(&q)),
                        )
                    });
                    follow(&format!("sharded {what}"), limit, &|page| {
                        let q = body(&filter, &sort, page);
                        compare(
                            resources_layer::search(&src, Some(&q)),
                            search_resources_in_memory(&model.resources_meta(), Some(&q)),
                        )
                    });
                }
            }
        }
    }

    #[test]
    fn a_cursor_outside_the_result_is_rejected_like_the_in_memory_pipeline() {
        let s = store();
        // Key 999 does not exist; key 1 is `Zeta`, not `alpha`.
        for (filter, key) in [(json!({}), 999u64), (json!({ "resourceId": "alpha" }), 1)] {
            let after = nanobpmn_search::query::encode_cursor(key);
            let q = body(&filter, &Value::Null, json!({ "limit": 2, "after": after }));
            assert_eq!(
                compare(
                    resources_layer::search(&s, Some(&q)),
                    search_resources_in_memory(&s.resources_meta(), Some(&q)),
                ),
                Some((Value::Null, Value::Null))
            );
        }
    }

    /// What the layer cannot express exactly defers to the in-memory pipeline.
    #[test]
    fn inexpressible_requests_defer() {
        let s = store();
        for (filter, sort) in [
            (json!({ "resourceKey": "03" }), Value::Null),
            (json!({ "resourceKey": { "$in": ["3"] } }), Value::Null),
            (json!({ "resourceKey": { "$neq": "3" } }), Value::Null),
            (json!({ "resourceId": { "$like": "a*" } }), Value::Null),
            (json!({ "resourceName": { "$eq": "a.json" } }), Value::Null),
            (json!({ "versionTag": { "$exists": false } }), Value::Null),
            (json!({ "version": { "$gt": 1 } }), Value::Null),
            (json!({ "deploymentKey": "1" }), Value::Null),
            (Value::Null, json!([{ "field": "versionTag" }])),
            (Value::Null, json!([{ "field": "deploymentKey" }])),
            (
                Value::Null,
                json!([{ "field": "resourceKey", "order": "DESC" }]),
            ),
            (
                Value::Null,
                json!([{ "field": "resourceId" }, { "field": "version" }]),
            ),
        ] {
            let q = body(&filter, &sort, json!({ "limit": 2 }));
            assert!(
                matches!(resources_layer::search(&s, Some(&q)), Ok(None)),
                "{filter} {sort}"
            );
        }
        let q = body(&Value::Null, &Value::Null, json!({ "from": 2, "limit": 2 }));
        assert!(matches!(resources_layer::search(&s, Some(&q)), Ok(None)));
    }

    #[test]
    fn total_is_capped_with_has_more_total_items() {
        let s = ReadStore::open(None).unwrap();
        for k in 1..=(layer::TOTAL_CAP as u64 + 3) {
            insert(&s, k, k);
        }
        let q = body(&Value::Null, &Value::Null, json!({ "limit": 1 }));
        let (r, stats) = resources_layer::search(&s, Some(&q)).unwrap().unwrap();
        assert_eq!(r.page.total_items, layer::TOTAL_CAP as i64);
        assert!(r.page.has_more_total_items);
        assert_eq!(stats.rows_returned, 1);
    }

    /// A store that deletes the rows of page key selections (the count is
    /// the first `select_keys`) right after them, i.e. between selection and
    /// fetch (as a resource deletion would).
    struct DeleteAfterSelect {
        store: ReadStore,
        delete_selected: usize,
        calls: std::cell::Cell<usize>,
    }

    struct Hooked<'a>(&'a DeleteAfterSelect);

    impl std::ops::Deref for Hooked<'_> {
        type Target = ReadStore;
        fn deref(&self) -> &ReadStore {
            &self.0.store
        }
    }

    impl Hooked<'_> {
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
            ReadModelError,
        > {
            let this = self.0;
            let out = this.store.select_keys(resource, spec, opts, residual);
            this.calls.set(this.calls.get() + 1);
            if this.calls.get() >= 2
                && this.calls.get() < 2 + this.delete_selected
                && let Ok((page, _)) = &out
            {
                for k in &page.items {
                    this.store
                        .with_read_conn(|c| {
                            c.execute("DELETE FROM resources WHERE resource_key = ?1", [k])?;
                            Ok(())
                        })
                        .unwrap();
                }
            }
            out
        }
    }

    nanobpmn_search::impl_read_source!(DeleteAfterSelect, |s| Hooked(s));

    fn racy(delete_selected: usize) -> DeleteAfterSelect {
        DeleteAfterSelect {
            store: store(),
            delete_selected,
            calls: std::cell::Cell::new(0),
        }
    }

    /// The first selection's rows vanish before the fetch: the page refills
    /// from the rest and keeps a cursor, serving only live rows.
    #[test]
    fn page_refills_when_its_selected_rows_are_deleted() {
        let r = racy(1);
        let q = body(
            &json!({ "tenantId": "t1" }),
            &json!([{ "field": "tenantId", "order": "DESC" }]),
            json!({ "limit": 2 }),
        );
        let (res, _) = resources_layer::search(&r, Some(&q)).unwrap().unwrap();
        assert!(r.calls.get() >= 3, "count + selection + refill");
        let v = serde_json::to_value(res).unwrap();
        let items = v["items"].as_array().unwrap();
        assert_eq!(items.len(), 2, "{v}");
        assert!(!v["page"]["endCursor"].is_null(), "{v}");
        for item in items {
            let key: u64 = item["resourceKey"].as_str().unwrap().parse().unwrap();
            assert_eq!(r.store.resources_meta_by_keys(&[key]).len(), 1, "{v}");
            assert_eq!(item["tenantId"], "t1", "{v}");
        }
    }

    /// Every selection deleted: the request ends with an honest empty page
    /// or stops at the selection budget, never looping or serving a deleted
    /// row.
    #[test]
    fn page_never_serves_a_deleted_row_and_terminates() {
        let r = racy(usize::MAX / 2);
        let q = body(&Value::Null, &Value::Null, json!({ "limit": 1 }));
        match resources_layer::search(&r, Some(&q)) {
            Ok(Some((res, _))) => {
                let v = serde_json::to_value(res).unwrap();
                assert_eq!(v["items"], json!([]), "{v}");
                assert!(v["page"]["endCursor"].is_null(), "{v}");
            }
            Err(layer::LayerError::Read(ReadModelError::RowBudgetExceeded { budget })) => {
                assert_eq!(budget, layer::MAX_SELECTIONS)
            }
            other => panic!("{other:?}"),
        }
        assert!(
            r.calls.get() <= layer::MAX_SELECTIONS + 2,
            "{}",
            r.calls.get()
        );
    }
}

#[cfg(test)]
#[path = "tests/split_totals.rs"]
pub(crate) mod split_total_tests;

#[cfg(test)]
#[path = "tests/variables.rs"]
mod variable_search_tests;

#[cfg(test)]
mod variable_search_concurrency_tests {
    use nanobpmn_read_model::query::conn::MIN_READ_POOL_SIZE;

    /// Every configurable pool leaves at least one reader free of variable
    /// searches, and admits at least one (#4342).
    #[test]
    fn variable_searches_always_leave_a_reader_free() {
        for pool in MIN_READ_POOL_SIZE..=64 {
            let n = super::variable_search_concurrency_for(pool);
            assert!(n >= 1 && n < pool, "pool {pool}: {n}");
        }
    }
}

/// Whether the incident fallback's indexed candidates are a few rows (a key
/// or instance point lookup) rather than possibly the whole table: the same
/// pushdown and selectivity decision the read model applies (#4392).
fn incident_fallback_is_selective(body: Option<&models::IncidentSearchQuery>) -> bool {
    body.and_then(|q| q.filter.as_ref())
        .is_some_and(|f| nanobpmn_search::pushdown::incident_pushdown(f).is_selective())
}
