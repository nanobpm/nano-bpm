//! `element_instances` search family handlers (ADR 0073, epic #3641).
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

        let element_instances = self.store.element_instances();
        let Some(root) = element_instances
            .iter()
            .find(|ei| ei.element_instance_key == root_key)
        else {
            return Ok(
                Resp::Status404_TheElementInstanceWithTheGivenKeyWasNotFound(rejection(
                    ProblemKind::NotFound,
                    format!("No element instance with key {root_key}."),
                )),
            );
        };

        // Transitive scope-subtree closure rooted at `root_key`: an element
        // instance is contained if it *is* the root or its enclosing scope is
        // already contained. All descendants share the root's process instance,
        // so only that instance's rows are considered. Build a scope→children
        // adjacency once (restricted to the root's process instance) and walk it
        // with a single BFS (O(n)), rather than rescanning to a fixpoint.
        let mut children: std::collections::HashMap<u64, Vec<u64>> =
            std::collections::HashMap::new();
        for ei in &element_instances {
            if ei.instance_key == root.instance_key {
                children
                    .entry(ei.scope_key)
                    .or_default()
                    .push(ei.element_instance_key);
            }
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
                    &self.store.incidents(),
                    Some(body),
                    |inc| contained.contains(&inc.element_instance_key),
                ),
                Resp
            ),
        ))
    }

    pub(crate) async fn search_element_instances_impl(
        &self,
        body: &Option<models::ElementInstanceSearchQuery>,
    ) -> Result<apis::element_instance::SearchElementInstancesResponse, ()> {
        use apis::element_instance::SearchElementInstancesResponse as Resp;

        let filter = body.as_ref().and_then(|q| q.filter.as_ref());
        // Indexed candidates (#1890); the shared matcher still runs over them.
        let rows = match filter {
            Some(f) => self.store.element_instances_matching(
                &nanobpmn_search::pushdown::element_instance_pushdown(f),
            ),
            None => self.store.element_instances(),
        };

        let mut matched: Vec<&readstore::ElementInstanceRow> = rows
            .iter()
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
            |ei, field| match field {
                "processInstanceKey" => query::SortVal::Num(ei.instance_key as i128),
                "processDefinitionKey" => query::key_sort_val(&ei.process_definition_key),
                "processDefinitionId" => query::SortVal::Str(ei.process_definition_id.clone()),
                "elementId" => query::SortVal::Str(ei.element_id.clone()),
                "elementName" => query::SortVal::Str(
                    ei.element_name
                        .clone()
                        .unwrap_or_else(|| ei.element_id.clone()),
                ),
                "type" => query::SortVal::Str(ei.element_type.clone()),
                "state" => query::SortVal::Str(element_instance_state_enum(ei.state).to_string()),
                "startDate" => query::SortVal::Num(ei.start_date_ms as i128),
                "endDate" => query::opt_num_sort_val(ei.end_date_ms.map(|v| v as i128)),
                "incidentKey" => query::opt_num_sort_val(ei.incident_key.map(|k| k as i128)),
                "elementInstanceKey" => query::SortVal::Num(ei.element_instance_key as i128),
                "tenantId" => query::SortVal::Str(ei.tenant_id.clone()),
                _ => query::SortVal::Num(ei.element_instance_key as i128),
            },
            |ei| ei.element_instance_key,
        );

        let sorted: Vec<(u64, &readstore::ElementInstanceRow)> = matched
            .into_iter()
            .map(|ei| (ei.element_instance_key, ei))
            .collect();
        let page = page_or_400!(
            query::paginate(sorted, body.as_ref().and_then(|q| q.page.as_ref())),
            Resp
        );
        // One memoised root resolver spans the page so every element of the same
        // process instance resolves that instance's root once, not per element.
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
        if raw.parse::<u64>().is_err() {
            return Ok(Resp::Status400_TheProvidedDataIsNotValid(rejection(
                ProblemKind::InvalidArgument,
                format!("Process definition key '{raw}' is not a valid key."),
            )));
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
        // Every owner's element instances (#3282), never the receiving
        // gateway's shards only.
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
        let Some(owner) = self.read_route(key) else {
            let rows = self.store.element_instances_of_instance(key);
            return Ok(Resp::Status200_TheProcessInstanceStatisticsResult(
                models::ProcessInstanceElementStatisticsQueryResult::new(element_statistics(&rows)),
            ));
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
        Ok(match instance_statistics_from_owner(owner, status, body) {
            Ok(result) => Resp::Status200_TheProcessInstanceStatisticsResult(result),
            Err(detail) => fail(detail),
        })
    }
}
