//! Incident REST handlers (`/v2/incidents/...`): get, resolve and the two
//! incident statistics endpoints, with their incident-only helpers. Moved
//! verbatim out of `main.rs` (#4175, ADR 0064); the only change is `pub(crate)`
//! on moved items. `searchIncidents` lives in `search/`, and the
//! resolve core shared with the console and the batch operations
//! (`resolve_incident_core`) stays in `main.rs`.

use crate::*;

#[cfg(test)]
#[path = "incidents_tests.rs"]
mod tests;

/// Group `(errorMessage, processInstanceKey)` pairs by the message's
/// [`java_string_hash`] — the `errorHashCode` the contract groups on
/// (`spec/incidents.yaml`), so colliding messages (`"Aa"` / `"BB"`) form one
/// row whose count agrees with the by-definition drill-down. Instance keys are
/// deduplicated per hash; the representative message is the lexicographically
/// smallest, so the row is deterministic. Returns `(hash, message, count)`.
fn group_incident_errors_by_hash(errors: Vec<(String, u64)>) -> Vec<(i32, String, usize)> {
    let mut groups: std::collections::BTreeMap<i32, (String, std::collections::BTreeSet<u64>)> =
        std::collections::BTreeMap::new();
    for (message, key) in errors {
        let hash = java_string_hash(&message);
        let entry = groups
            .entry(hash)
            .or_insert_with(|| (message.clone(), std::collections::BTreeSet::new()));
        if message < entry.0 {
            entry.0 = message;
        }
        entry.1.insert(key);
    }
    groups
        .into_iter()
        .map(|(hash, (message, keys))| (hash, message, keys.len()))
        .collect()
}

/// Java's `String.hashCode` over UTF-16 code units — the `errorHashCode`
/// Camunda reports for an incident error message (#3206).
pub(crate) fn java_string_hash(s: &str) -> i32 {
    s.encode_utf16()
        .fold(0i32, |h, c| h.wrapping_mul(31).wrapping_add(i32::from(c)))
}

impl ServerImpl {
    pub(crate) async fn resolve_incident_impl(
        &self,
        path_params: &models::ResolveIncidentPathParams,
        body: &Option<models::IncidentResolutionRequest>,
    ) -> Result<apis::incident::ResolveIncidentResponse, ()> {
        use apis::incident::ResolveIncidentResponse as Resp;

        let incident_key: u64 = match path_params.incident_key.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(Resp::Status404_TheIncidentWithTheIncidentKeyIsNotFound(
                    rejection(
                        ProblemKind::NotFound,
                        format!(
                            "Incident key '{}' is not a valid key.",
                            path_params.incident_key
                        ),
                    ),
                ));
            }
        };

        let operation_reference = body.as_ref().and_then(|b| b.operation_reference);

        Ok(
            match self
                .resolve_incident_core(incident_key, operation_reference)
                .await
            {
                ResolveIncidentOutcome::Resolved => Resp::Status204_TheIncidentIsMarkedAsResolved,
                ResolveIncidentOutcome::NotFound(detail) => {
                    Resp::Status404_TheIncidentWithTheIncidentKeyIsNotFound(rejection(
                        ProblemKind::NotFound,
                        detail,
                    ))
                }
                ResolveIncidentOutcome::NotResolvable(detail) => {
                    Resp::Status409_TheIncidentCannotBeResolvedDueToAnInvalidState(rejection(
                        ProblemKind::InvalidState,
                        detail,
                    ))
                }
                ResolveIncidentOutcome::Unavailable(detail) => {
                    Resp::Status503_TheServiceIsCurrentlyUnavailable(rejection(
                        ProblemKind::Unavailable,
                        detail,
                    ))
                }
                ResolveIncidentOutcome::Forbidden(detail) => {
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(rejection(
                        ProblemKind::Forbidden,
                        detail,
                    ))
                }
                ResolveIncidentOutcome::Internal(detail) => {
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(problem(
                        "Internal error",
                        500,
                        detail,
                    ))
                }
            },
        )
    }

    pub(crate) async fn get_incident_impl(
        &self,
        path_params: &models::GetIncidentPathParams,
    ) -> Result<apis::incident::GetIncidentResponse, ()> {
        use apis::incident::GetIncidentResponse as Resp;

        let key: u64 = match path_params.incident_key.parse() {
            Ok(k) => k,
            Err(_) => {
                return Ok(Resp::Status404_TheIncidentWithTheGivenKeyWasNotFound(
                    rejection(
                        ProblemKind::NotFound,
                        format!(
                            "Incident key '{}' is not a valid key.",
                            path_params.incident_key
                        ),
                    ),
                ));
            }
        };

        // #2704: a get of an incident the caller cannot read is `403`.
        let visible = self.read_scope(ReadFamily::ProcessInstance).await;
        let forbidden = || Resp::Status403_Forbidden(ReadFamily::ProcessInstance.forbidden());
        let result = self.store.incident(key);
        if result.is_none()
            && let Some(node) = self.read_route(key)
        {
            let (status, body) = self
                .forward_get(node, crate::falcon::ReadKind::Incident, key)
                .await;
            return Ok(match (status, body) {
                (200, Some(b)) => match decode_peer_body::<models::IncidentResult>(b) {
                    Ok(r) if !visible.admits(&r.process_definition_id) => forbidden(),
                    Ok(r) => Resp::Status200_TheIncidentIsSuccessfullyReturned(r),
                    Err(e) => Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                        problem("Peer error", 500, e.to_string()),
                    ),
                },
                (404, _) => Resp::Status404_TheIncidentWithTheGivenKeyWasNotFound(rejection(
                    ProblemKind::NotFound,
                    format!("No incident with key {key}."),
                )),
                (s, _) => {
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(problem(
                        "Peer error",
                        500,
                        format!("peer node {node} returned status {s}"),
                    ))
                }
            });
        }
        match result {
            Some(incident) if !visible.admits(&incident.process_definition_id) => Ok(forbidden()),
            Some(incident) => Ok(Resp::Status200_TheIncidentIsSuccessfullyReturned(
                incident_result(&incident),
            )),
            None => Ok(Resp::Status404_TheIncidentWithTheGivenKeyWasNotFound(
                rejection(
                    ProblemKind::NotFound,
                    format!("No incident with key {key}."),
                ),
            )),
        }
    }

    /// Every active incident of an active process instance on EVERY owner
    /// (#3282): the facts both incident statistics endpoints (#3206)
    /// aggregate, of the processes the caller may read (#4136). Fails
    /// closed, never a partial total.
    pub(crate) async fn active_incident_errors(
        &self,
    ) -> Result<Vec<instance_collection::IncidentErrorFact>, (u16, String)> {
        let visible = self.statistics_read_scope().await?;
        let mut facts: Vec<instance_collection::IncidentErrorFact> = self
            .statistics_instance_facts(instance_collection::InstanceFactQuery::ActiveIncidentErrors)
            .await?;
        facts.retain(|f| visible.admits(&f.instance.process_definition_id));
        Ok(facts)
    }

    /// `POST /v2/incidents/statistics/process-instances-by-error` (#3206): the
    /// active process instances with an active incident, grouped by error
    /// message. `errorHashCode` is the message's Java `String.hashCode`, the
    /// value Camunda reports.
    pub(crate) async fn get_process_instance_statistics_by_error_impl(
        &self,
        body: &Option<models::IncidentProcessInstanceStatisticsByErrorQuery>,
    ) -> Result<apis::incident::GetProcessInstanceStatisticsByErrorResponse, ()> {
        use apis::incident::GetProcessInstanceStatisticsByErrorResponse as Resp;
        let errors = match self.active_incident_errors().await {
            Ok(facts) => facts
                .into_iter()
                .map(|f| (f.message, f.instance.key))
                .collect(),
            Err((_, detail)) => {
                return Ok(
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                        statistics_unavailable(detail),
                    ),
                );
            }
        };
        let mut items: Vec<models::IncidentProcessInstanceStatisticsByErrorResult> =
            group_incident_errors_by_hash(errors)
                .into_iter()
                .map(|(hash, message, count)| {
                    models::IncidentProcessInstanceStatisticsByErrorResult {
                        error_hash_code: hash,
                        error_message: message,
                        active_instances_with_error_count: count as i64,
                    }
                })
                .collect();
        let sort = query::sort_keys(
            body.as_ref().and_then(|q| q.sort.as_ref()),
            |r: &models::IncidentProcessInstanceStatisticsByErrorQuerySortRequest| {
                (r.field.clone(), r.order)
            },
        );
        query::sort_items(
            &mut items,
            &sort,
            |r, field| match field {
                "activeInstancesWithErrorCount" => {
                    query::SortVal::Num(r.active_instances_with_error_count.into())
                }
                "errorHashCode" => query::SortVal::Num(r.error_hash_code.into()),
                "errorMessage" => query::SortVal::Str(r.error_message.clone()),
                _ => query::SortVal::Str(r.error_message.clone()),
            },
            |r| r.error_message.clone(),
        );
        let (page, items) = offset_page(items, body.as_ref().and_then(|q| q.page.as_ref()));
        Ok(
            Resp::Status200_TheStatisticsAboutProcessInstancesWithIncident(
                models::IncidentProcessInstanceStatisticsByErrorQueryResult::new(page, items),
            ),
        )
    }

    /// `POST /v2/incidents/statistics/process-instances-by-definition`
    /// (#3206): the active process instances with an active incident whose
    /// error hash code is `filter.errorHashCode`, grouped by process definition.
    pub(crate) async fn get_process_instance_statistics_by_definition_impl(
        &self,
        body: &models::IncidentProcessInstanceStatisticsByDefinitionQuery,
    ) -> Result<apis::incident::GetProcessInstanceStatisticsByDefinitionResponse, ()> {
        use apis::incident::GetProcessInstanceStatisticsByDefinitionResponse as Resp;
        let wanted = body.filter.error_hash_code;
        let mut groups: std::collections::BTreeMap<
            String,
            (String, i32, std::collections::BTreeSet<u64>),
        > = std::collections::BTreeMap::new();
        let errors = match self.active_incident_errors().await {
            Ok(facts) => facts,
            Err((_, detail)) => {
                return Ok(
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                        statistics_unavailable(detail),
                    ),
                );
            }
        };
        for instance_collection::IncidentErrorFact {
            message,
            instance: inst,
            ..
        } in errors
        {
            if java_string_hash(&message) != wanted {
                continue;
            }
            groups
                .entry(inst.process_definition_key.clone())
                .or_insert_with(|| {
                    (
                        inst.process_definition_id.clone(),
                        inst.version,
                        Default::default(),
                    )
                })
                .2
                .insert(inst.key);
        }
        let ids: Vec<String> = groups
            .values()
            .map(|(id, _, _)| id.clone())
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        let catalogue = match self.definition_catalogue(&ids).await {
            Ok(catalogue) => catalogue,
            Err(detail) => {
                return Ok(
                    Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                        statistics_unavailable(detail),
                    ),
                );
            }
        };
        let mut items: Vec<models::IncidentProcessInstanceStatisticsByDefinitionResult> = groups
            .into_iter()
            .map(|(key, (id, version, instances))| {
                let name = key
                    .parse::<u64>()
                    .ok()
                    .and_then(|k| catalogue.name_of(k))
                    .unwrap_or_else(|| id.clone());
                models::IncidentProcessInstanceStatisticsByDefinitionResult {
                    process_definition_id: id,
                    process_definition_key: models::ProcessDefinitionKey(key),
                    process_definition_name: name,
                    process_definition_version: version,
                    tenant_id: nanobpmn_engine_core::DEFAULT_TENANT.to_string(),
                    active_instances_with_error_count: instances.len() as i64,
                }
            })
            .collect();
        let sort = query::sort_keys(
            body.sort.as_ref(),
            |r: &models::IncidentProcessInstanceStatisticsByDefinitionQuerySortRequest| {
                (r.field.clone(), r.order)
            },
        );
        query::sort_items(
            &mut items,
            &sort,
            |r, field| match field {
                "activeInstancesWithErrorCount" => {
                    query::SortVal::Num(r.active_instances_with_error_count.into())
                }
                "processDefinitionId" => query::SortVal::Str(r.process_definition_id.clone()),
                "processDefinitionName" => query::SortVal::Str(r.process_definition_name.clone()),
                "processDefinitionVersion" => {
                    query::SortVal::Num(r.process_definition_version.into())
                }
                "tenantId" => query::SortVal::Str(r.tenant_id.clone()),
                "processDefinitionKey" => query::key_sort_val(&r.process_definition_key.0),
                _ => query::key_sort_val(&r.process_definition_key.0),
            },
            |r| r.process_definition_key.0.clone(),
        );
        let (page, items) = offset_page(items, body.page.as_ref());
        Ok(
            Resp::Status200_TheProcessInstanceIncidentStatisticsGroupedByProcessDefinitionAreSuccessfullyReturned(
                models::IncidentProcessInstanceStatisticsByDefinitionQueryResult::new(page, items),
            ),
        )
    }
}
