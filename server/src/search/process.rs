//! `process` search family handlers (ADR 0073, epic #3641).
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
    pub(crate) async fn search_process_instances_impl(
        &self,
        body: &Option<models::ProcessInstanceSearchQuery>,
    ) -> Result<apis::process_instance::SearchProcessInstancesResponse, ()> {
        use apis::process_instance::SearchProcessInstancesResponse as Resp;
        Ok(Resp::Status200_TheProcessInstanceSearchResult(
            page_or_400!(
                nanobpmn_search::process_instance::search_process_instances(
                    &self.read_source(),
                    body.as_ref(),
                ),
                Resp
            ),
        ))
    }

    /// Searches deployed process definitions. Every deployed version of each
    /// process id is retained and searchable (Camunda/Zeebe parity); the
    /// `isLatestVersion` filter narrows to the highest version per id via the
    /// `is_latest` discriminator computed by the read store.
    pub(crate) async fn search_process_definitions_impl(
        &self,
        body: &Option<models::ProcessDefinitionSearchQuery>,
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
        let definitions = self.store.process_definitions();

        let mut matched: Vec<&readstore::ProcessDefinitionRow> = definitions
            .iter()
            .filter(|d| match filter {
                None => true,
                Some(f) => {
                    let id = &d.process_id;
                    // `name` matches against the BPMN process display name (which
                    // may be absent, i.e. no match for a value/`$like` filter),
                    // distinct from the id. `resourceName` and `versionTag` are
                    // not projected by the engine, so those filters match their
                    // best proxy or exclude when we hold no value.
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
                        // Every deployed version is searchable; `isLatestVersion`
                        // filters to the highest version per id (computed by the
                        // read store).
                        && f.is_latest_version.is_none_or(|want| want == d.is_latest)
                        && f.state
                            .as_deref()
                            .is_none_or(|want| want == process_definition_state(d))
                }
            })
            .collect();

        let sort = query::sort_keys(
            body.as_ref().and_then(|q| q.sort.as_ref()),
            |r: &models::ProcessDefinitionSearchQuerySortRequest| (r.field.clone(), r.order),
        );
        query::sort_items(
            &mut matched,
            &sort,
            |d, field| match field {
                "processDefinitionId" => query::SortVal::Str(d.process_id.clone()),
                "name" => {
                    query::SortVal::Str(d.name.clone().unwrap_or_else(|| d.process_id.clone()))
                }
                "version" => query::SortVal::Num(d.version as i128),
                // Derived exactly as `process_definition_result` projects it.
                "resourceName" => query::SortVal::Str(resource_name(&d.process_id)),
                // Constant in Nano: `versionTag` is always projected null, so
                // every row ties and the definition-key tiebreak orders them.
                "versionTag" => query::SortVal::Num(0),
                "processDefinitionKey" => query::SortVal::Num(d.key as i128),
                "tenantId" => query::SortVal::Str("<default>".to_string()),
                _ => query::SortVal::Num(d.key as i128),
            },
            |d| d.key,
        );

        let sorted: Vec<(u64, &readstore::ProcessDefinitionRow)> =
            matched.into_iter().map(|d| (d.key, d)).collect();
        let page = page_or_400!(
            query::paginate(sorted, body.as_ref().and_then(|q| q.page.as_ref())),
            Resp
        );
        let items: Vec<models::ProcessDefinitionResult> = page
            .items
            .into_iter()
            .map(process_definition_result)
            .collect();

        Ok(Resp::Status200_TheProcessDefinitionSearchResult(
            models::ProcessDefinitionSearchQueryResult::new(page.response, items),
        ))
    }
}
