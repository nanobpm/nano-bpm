//! `decisions` search family handlers (ADR 0073, epic #3641).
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
    /// Searches decision instances in the read model, applying the filter algebra,
    /// multi-field sort, and pagination shared by the other `search*` endpoints.
    pub(crate) async fn search_decision_instances_impl(
        &self,
        body: &Option<models::DecisionInstanceSearchQuery>,
    ) -> Result<apis::decision_instance::SearchDecisionInstancesResponse, ()> {
        use apis::decision_instance::SearchDecisionInstancesResponse as Resp;

        let filter = body.as_ref().and_then(|q| q.filter.as_ref());
        let rows = self.store.decision_instances();

        let mut matched: Vec<&readstore::DecisionInstanceRow> = rows
            .iter()
            .filter(|row| filter.is_none_or(|f| decision_instance_matches(f, row)))
            .collect();

        // A unique cursor key for stable sort tiebreak + cursors. The decision
        // count within one evaluation is unbounded, so a synthetic
        // `decision_evaluation_key * 1000 + idx` collided (the 1,001st row of
        // evaluation `k` shared a key with the first row of evaluation `k + 1`),
        // breaking `paginate`'s unique-key requirement. The composite
        // `(decision_evaluation_key, idx)` is unique per row however large an
        // evaluation grows (#1305 review).
        let entity_key = |row: &readstore::DecisionInstanceRow| -> (u64, u64) {
            (row.decision_evaluation_key, row.idx as u64)
        };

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
                // Default (key) sort: by evaluation key, then the within-
                // evaluation index via the composite tiebreak below.
                _ => query::SortVal::Num(row.decision_evaluation_key as i128),
            },
            |row| entity_key(row),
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
        let rows = self.store.decision_definitions();

        let mut matched: Vec<&readstore::DecisionDefinitionRow> = rows
            .iter()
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
        let rows = self.store.decision_requirements();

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
