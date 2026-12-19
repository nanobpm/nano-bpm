//! `remaining` search family handlers (ADR 0073, epic #3641).
//!
//! Moved verbatim out of `main.rs`; `main.rs` (and the generated API trait
//! impl in `stub_impls.rs`) only dispatch here. A family migration onto the
//! read-model query layer edits this file, never `main.rs`.

#[allow(
    unused_imports,
    reason = "handlers moved verbatim from main.rs share its imports"
)]
use crate::*;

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
        query::sort_items(
            &mut matched,
            &sort,
            |v, field| match field {
                "name" => query::SortVal::Str(v.name.clone()),
                "value" => query::SortVal::Str(cluster_variable_value_string(&v.value)),
                "tenantId" => query::opt_str_sort_val(v.tenant_id.as_deref()),
                "scope" => {
                    let (scope_enum, _) = cluster_variable_scope(&v.tenant_id);
                    query::SortVal::Str(scope_enum.to_string())
                }
                _ => query::SortVal::Num(v.id as i128),
            },
            |v| v.id,
        );

        let sorted: Vec<(u64, StoredClusterVariable)> =
            matched.into_iter().map(|v| (v.id, v)).collect();
        let page = page_or_400!(
            query::paginate(sorted, body.as_ref().and_then(|q| q.page.as_ref())),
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
        let rows = self.store.audit_logs();
        Ok(Resp::Status200_TheAuditLogsSearchResult(page_or_400!(
            nanobpmn_search::audit_log::search_audit_logs(&rows, body.as_ref()),
            Resp
        )))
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
        let rows = self.store.audit_logs_for_user_task(key);
        Ok(Resp::Status200_TheUserTaskAuditLogSearchResult(
            page_or_400!(
                nanobpmn_search::audit_log::search_user_task_audit_logs(&rows, body.as_ref()),
                Resp
            ),
        ))
    }

    pub(crate) async fn search_incidents_impl(
        &self,
        body: &Option<models::IncidentSearchQuery>,
    ) -> Result<apis::incident::SearchIncidentsResponse, ()> {
        use apis::incident::SearchIncidentsResponse as Resp;

        Ok(Resp::Status200_TheIncidentSearchResult(page_or_400!(
            nanobpmn_search::incident::search_incidents(&self.read_source(), body.as_ref()),
            Resp
        )))
    }

    pub(crate) async fn search_resources_impl(
        &self,
        body: &Option<models::ResourceSearchQuery>,
    ) -> Result<apis::resource::SearchResourcesResponse, ()> {
        use apis::resource::SearchResourcesResponse as Resp;

        let filter = body.as_ref().and_then(|q| q.filter.as_ref());
        let rows = self.store.resources_meta();

        let mut matched: Vec<&readstore::ResourceMetaRow> = rows
            .iter()
            .filter(|row| match filter {
                None => true,
                Some(f) => {
                    query::match_resource_key(&f.resource_key, &row.resource_key.to_string())
                        && query::match_string(&f.resource_name, &row.resource_name)
                        && query::match_string(&f.resource_id, &row.resource_id)
                        && query::match_integer(&f.version, Some(row.version as i64))
                        && query::match_string_opt(&f.version_tag, row.version_tag.as_deref())
                        && f.tenant_id
                            .as_ref()
                            .is_none_or(|want| want == &row.tenant_id)
                }
            })
            .collect();

        let sort = query::sort_keys(
            body.as_ref().and_then(|q| q.sort.as_ref()),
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
        let page = page_or_400!(
            query::paginate(sorted, body.as_ref().and_then(|q| q.page.as_ref())),
            Resp
        );
        let items: Vec<models::ResourceResult> =
            page.items.into_iter().map(resource_result).collect();

        Ok(Resp::Status200_TheResourceSearchResult(
            models::ResourceSearchQueryResult::new(page.response, items),
        ))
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
        Ok(Resp::Status200_TheUserTaskSearchResult(page_or_400!(
            nanobpmn_search::user_task::search_user_tasks(&self.read_source(), body.as_ref()),
            Resp
        )))
    }

    /// Searches variables in the read model. Each variable is reported under the
    /// `scopeKey` of the scope that holds it — the process instance for root-scope
    /// variables, or a sub-process / multi-instance body / child element instance
    /// for a nested scope (Part C hierarchical scoping).
    pub(crate) async fn search_variables_impl(
        &self,
        query_params: &models::SearchVariablesQueryParams,
        body: &Option<models::VariableSearchQuery>,
    ) -> Result<apis::variable::SearchVariablesResponse, ()> {
        use apis::variable::SearchVariablesResponse as Resp;
        // `truncateValues` defaults to true: long values are truncated and the
        // result flags `isTruncated`.
        let truncate = query_params.truncate_values.unwrap_or(true);
        Ok(Resp::Status200_TheVariableSearchResult(page_or_400!(
            nanobpmn_search::variable::search_variables(
                &self.read_source(),
                truncate,
                body.as_ref(),
            ),
            Resp
        )))
    }

    /// `POST /v2/batch-operations/search`.
    pub(crate) async fn search_batch_operations_impl(
        &self,
        body: &Option<models::BatchOperationSearchQuery>,
    ) -> Result<apis::batch_operation::SearchBatchOperationsResponse, ()> {
        use apis::batch_operation::SearchBatchOperationsResponse as Resp;
        let filter = body.as_ref().and_then(|q| q.filter.as_ref());
        let mut matched: Vec<BatchOperationRecord> = self
            .batch_operations
            .all()
            .into_iter()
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
        query::sort_items(
            &mut matched,
            &sort,
            |rec, field| match field {
                "state" => query::SortVal::Str(rec.state.to_string()),
                "operationType" => query::SortVal::Str(rec.op_type.to_string()),
                "startDate" => query::SortVal::Num(rec.start_date_ms as i128),
                "endDate" => query::opt_num_sort_val(rec.end_date_ms.map(|v| v as i128)),
                // Constant in Nano: `batch_operation_response` always projects
                // `actorId` / `actorType` as null (no identity layer), so every
                // row ties and the batch-key tiebreak orders them.
                "actorId" | "actorType" => query::SortVal::Num(0),
                "batchOperationKey" => query::SortVal::Num(rec.key as i128),
                _ => query::SortVal::Num(rec.key as i128),
            },
            |rec| rec.key,
        );

        let sorted: Vec<(u64, BatchOperationRecord)> =
            matched.into_iter().map(|rec| (rec.key, rec)).collect();
        let page = page_or_400!(
            query::paginate(sorted, body.as_ref().and_then(|q| q.page.as_ref())),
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
        query::sort_items(
            &mut matched,
            &sort,
            |(batch_key, op_type, item), field| match field {
                "state" => query::SortVal::Str(item.state.to_string()),
                "batchOperationKey" => query::SortVal::Num(*batch_key as i128),
                "processedDate" => {
                    query::opt_num_sort_val(item.processed_date_ms.map(|ms| ms as i128))
                }
                "operationType" => query::SortVal::Str(op_type.to_string()),
                "processInstanceKey" => {
                    query::opt_num_sort_val(item.process_instance_key.map(|v| v as i128))
                }
                "itemKey" => query::SortVal::Num(item.item_key as i128),
                _ => query::SortVal::Num(item.item_key as i128),
            },
            // No single column is unique (the same instance can appear in two
            // batches), so the cursor key is the composite (batchKey, itemKey).
            |(batch_key, _, item)| (*batch_key, item.item_key),
        );

        let sorted: Vec<((u64, u64), models::BatchOperationItemResponse)> = matched
            .into_iter()
            .map(|(batch_key, op_type, item)| {
                (
                    (batch_key, item.item_key),
                    batch_operation_item_response(batch_key, op_type, &item),
                )
            })
            .collect();
        let page = page_or_400!(
            query::paginate(sorted, body.as_ref().and_then(|q| q.page.as_ref())),
            Resp
        );

        Ok(Resp::Status200_TheBatchOperationSearchResult(
            models::BatchOperationItemSearchQueryResult::new(page.response, page.items),
        ))
    }
}
