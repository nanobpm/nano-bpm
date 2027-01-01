//! `searchAgentInstances` / `searchAgentInstanceHistory`: the single
//! spec-derived implementation both the gateway and `engine-wasm` call.

use std::collections::HashMap;

use agent_model::Key;
use nanobpmn_engine_core as agent_model;
use nanobpmn_read_model as readstore;

use crate::{
    SearchError,
    convert::{ms_to_datetime, tenant_or_default},
    models, query, types,
};

/// `POST /v2/agent-instances/search`: filter (every spec operator), sort and
/// paginate agent instances.
///
/// Two phases, so a search never reads the prompt payload of a row it does not
/// return (#3398): `fetch` yields the candidate SUMMARY rows admitted by the
/// filter's indexed [`readstore::AgentInstancePushdown`] (a superset of the
/// result; every filter/sort column is real), the full spec matcher, sort and
/// page run over those, and `load` re-reads only the returned page's full rows.
///
/// Callers run both phases inside one read snapshot per shard
/// ([`readstore::AgentSearchSnapshot`]), so the candidates and the page come
/// from the same commit. The closures do not enforce that, so the search is
/// also optimistic as a defence in depth: it accepts the page only
/// when every loaded row still has exactly the summary it was matched, sorted
/// and paged on ([`readstore::AgentInstanceRow::search_summary`]), which makes
/// the response identical to one read from the phase-one snapshot. Otherwise
/// it re-runs both phases, up to [`AGENT_SEARCH_ATTEMPTS`] times; if the rows
/// keep changing, the last attempt drops every row that changed rather than
/// serve one that may no longer match the filter.
///
/// This composes [`search_agent_instance_page`] and
/// [`AgentInstanceSearchPage::into_result`]. A caller that holds read
/// snapshots should call the two separately: the page inside the snapshot,
/// the projection after releasing it (#3657).
pub fn search_agent_instances<E>(
    body: Option<&models::AgentInstanceSearchQuery>,
    fetch: impl FnMut(&readstore::AgentInstancePushdown) -> Result<Vec<readstore::AgentInstanceRow>, E>,
    load: impl FnMut(&[Key]) -> Result<Vec<readstore::AgentInstanceRow>, E>,
) -> Result<models::AgentInstanceSearchQueryResult, SearchError<E>> {
    search_agent_instance_page(body, fetch, load)?
        .into_result()
        .map_err(SearchError::Projection)
}

/// The SQL-bound part of an agent-instance search: the page envelope and the
/// page's full rows, in page order. Every row is owned, so no read snapshot is
/// needed to turn it into the REST result with
/// [`AgentInstanceSearchPage::into_result`]. Callers holding shard read
/// snapshots run only this inside them, so decoding tools and copying prompt
/// content does not keep the snapshots pinned (#3657).
#[derive(Debug, Clone)]
pub struct AgentInstanceSearchPage {
    pub response: models::SearchQueryPageResponse,
    pub rows: Vec<readstore::AgentInstanceRow>,
}

impl AgentInstanceSearchPage {
    /// Project the page rows into the REST search result. Pure: no I/O.
    pub fn into_result(self) -> Result<models::AgentInstanceSearchQueryResult, serde_json::Error> {
        let items = self
            .rows
            .iter()
            .map(agent_instance_result)
            .collect::<Result<_, _>>()?;
        Ok(models::AgentInstanceSearchQueryResult::new(
            self.response,
            items,
        ))
    }
}

/// Phase one and two of [`search_agent_instances`] (see there): filter, sort,
/// page and consistency-check, returning the owned page rows without building
/// the REST result.
pub fn search_agent_instance_page<E>(
    body: Option<&models::AgentInstanceSearchQuery>,
    mut fetch: impl FnMut(
        &readstore::AgentInstancePushdown,
    ) -> Result<Vec<readstore::AgentInstanceRow>, E>,
    mut load: impl FnMut(&[Key]) -> Result<Vec<readstore::AgentInstanceRow>, E>,
) -> Result<AgentInstanceSearchPage, SearchError<E>> {
    let filter = body.and_then(|q| q.filter.as_ref());
    let pushdown = filter
        .map(crate::pushdown::agent_instance_pushdown)
        .unwrap_or_default();
    let mut attempt = 1;
    loop {
        let summaries = fetch(&pushdown).map_err(SearchError::Store)?;
        let (response, page_keys) =
            agent_instance_page(body, &summaries).map_err(SearchError::InvalidCursor)?;
        let mut full: HashMap<Key, readstore::AgentInstanceRow> = if page_keys.is_empty() {
            HashMap::new()
        } else {
            load(&page_keys)
                .map_err(SearchError::Store)?
                .into_iter()
                .map(|row| (row.agent_instance_key, row))
                .collect()
        };
        // Membership through the `full` map (O(1)), not a scan of the page: a
        // page row missing from `full` fails the consistency check below.
        let matched: HashMap<Key, &readstore::AgentInstanceRow> = summaries
            .iter()
            .filter(|row| full.contains_key(&row.agent_instance_key))
            .map(|row| (row.agent_instance_key, row))
            .collect();
        let unchanged = |key: &Key, row: &readstore::AgentInstanceRow| {
            matched.get(key).is_some_and(|summary| {
                row.search_summary(pushdown.element_instance_keys) == **summary
            })
        };
        let consistent = page_keys
            .iter()
            .all(|key| full.get(key).is_some_and(|row| unchanged(key, row)));
        if !consistent && attempt < AGENT_SEARCH_ATTEMPTS {
            attempt += 1;
            continue;
        }
        full.retain(|key, row| unchanged(key, row));
        let rows: Vec<readstore::AgentInstanceRow> = page_keys
            .iter()
            .filter_map(|key| full.remove(key))
            .collect();
        return Ok(AgentInstanceSearchPage { response, rows });
    }
}

/// How many times [`search_agent_instances`] runs its two phases before it
/// gives up on a consistent page and drops the rows that changed.
pub const AGENT_SEARCH_ATTEMPTS: usize = 4;

/// The single filter → sort → page pipeline of an agent-instance search over
/// candidate rows: the page envelope and the returned rows' keys, in order.
pub fn agent_instance_page(
    body: Option<&models::AgentInstanceSearchQuery>,
    rows: &[readstore::AgentInstanceRow],
) -> Result<(models::SearchQueryPageResponse, Vec<Key>), query::InvalidCursor> {
    let filter = body.and_then(|q| q.filter.as_ref());
    let mut matched: Vec<&readstore::AgentInstanceRow> = rows
        .iter()
        .filter(|row| filter.is_none_or(|f| match_agent_instance_filter(row, f)))
        .collect();

    let sort = query::sort_keys(
        body.and_then(|q| q.sort.as_ref()),
        |r: &models::AgentInstanceSearchQuerySortRequest| (r.field.clone(), r.order),
    );
    query::sort_items(
        &mut matched,
        &sort,
        |row, field| agent_instance_sort_val(row, field),
        |row| row.agent_instance_key,
    );

    let sorted: Vec<(u64, &readstore::AgentInstanceRow)> = matched
        .into_iter()
        .map(|row| (row.agent_instance_key, row))
        .collect();
    let page = query::paginate_pinned(
        sorted,
        body.and_then(|q| q.page.as_ref()),
        &sort,
        "agentInstanceKey",
        agent_instance_sort_field,
    )?;
    let keys = page.items.iter().map(|r| r.agent_instance_key).collect();
    Ok((page.response, keys))
}

/// The commit statuses an agent's history search selects: the request's
/// `commitStatus` filter, or **COMMITTED only** when it is absent, so
/// PENDING/DISCARDED turns surface only when a caller asks for them. An
/// explicit filter that admits no status yields an empty set (match nothing).
/// This is the single home of the COMMITTED-only default (#2169).
pub fn agent_history_commit_statuses(
    body: Option<&models::AgentInstanceHistorySearchQuery>,
) -> Vec<agent_model::AgentHistoryCommitStatus> {
    body.and_then(|q| q.filter.as_ref())
        .and_then(|filter| filter.commit_status.as_ref())
        .map_or_else(
            || vec![agent_model::AgentHistoryCommitStatus::Committed],
            agent_commit_status_filter_values,
        )
}

/// `POST /v2/agent-instances/{agentInstanceKey}/history/search`: an agent's
/// conversation history, defaulting to COMMITTED-only turns. `fetch` selects
/// the agent's turns whose commit status is in the given set
/// ([`agent_history_commit_statuses`]); every other filter property, the sort
/// and the paging are applied here.
pub fn search_agent_instance_history<E>(
    agent_instance_key: Key,
    body: Option<&models::AgentInstanceHistorySearchQuery>,
    fetch: impl FnOnce(
        Key,
        &[agent_model::AgentHistoryCommitStatus],
    ) -> Result<Vec<readstore::AgentHistoryRow>, E>,
) -> Result<models::AgentInstanceHistorySearchQueryResult, SearchError<E>> {
    let statuses = agent_history_commit_statuses(body);
    let rows = if statuses.is_empty() {
        Vec::new()
    } else {
        fetch(agent_instance_key, &statuses).map_err(SearchError::Store)?
    };
    let filter = body.and_then(|q| q.filter.as_ref());
    let mut matched: Vec<&readstore::AgentHistoryRow> = rows
        .iter()
        .filter(|row| filter.is_none_or(|f| match_agent_history_filter(row, f)))
        .collect();

    let sort = query::sort_keys(
        body.and_then(|q| q.sort.as_ref()),
        |r: &models::AgentInstanceHistorySearchQuerySortRequest| (r.field.clone(), r.order),
    );
    query::sort_items(
        &mut matched,
        &sort,
        |row, field| agent_history_sort_val(row, field),
        |row| row.agent_history_key,
    );

    let sorted: Vec<(u64, &readstore::AgentHistoryRow)> = matched
        .into_iter()
        .map(|row| (row.agent_history_key, row))
        .collect();
    let page = query::paginate(sorted, body.and_then(|q| q.page.as_ref()))
        .map_err(SearchError::InvalidCursor)?;
    let items: Vec<models::AgentInstanceHistoryItemResult> = page
        .items
        .into_iter()
        .map(agent_history_item_result)
        .collect::<Result<_, _>>()
        .map_err(SearchError::Projection)?;
    Ok(models::AgentInstanceHistorySearchQueryResult::new(
        page.response,
        items,
    ))
}

/// Matches an agent-history row against the REST history filter (every
/// property; `commitStatus` is pre-applied by the read-model query).
pub fn match_agent_history_filter(
    row: &readstore::AgentHistoryRow,
    f: &models::AgentInstanceHistoryFilter,
) -> bool {
    query::match_agent_history_item_key(&f.history_item_key, &row.agent_history_key.to_string())
        && query::match_element_instance_key(
            &f.element_instance_key,
            &row.element_instance_key.to_string(),
        )
        && query::match_job_key(&f.job_key, &row.job_key.to_string())
        && f.loop_iteration.as_ref().is_none_or(|lf| {
            query::match_integer(&Some(lf.clone()), Some(row.loop_iteration as i64))
        })
        && f.role
            .as_ref()
            .is_none_or(|rf| match_agent_history_role(rf, row.role))
        && query::match_date_time_ms(&f.produced_at, Some(row.produced_at_ms as i64))
}

/// Maps an engine agent-instance status to the REST status enum.
pub fn agent_instance_status_enum(
    status: agent_model::AgentInstanceStatus,
) -> models::AgentInstanceStatusEnum {
    use agent_model::AgentInstanceStatus as S;
    match status {
        S::Initializing => models::AgentInstanceStatusEnum::Initializing,
        S::ToolDiscovery => models::AgentInstanceStatusEnum::ToolDiscovery,
        S::Thinking => models::AgentInstanceStatusEnum::Thinking,
        S::ToolCalling => models::AgentInstanceStatusEnum::ToolCalling,
        S::Idle => models::AgentInstanceStatusEnum::Idle,
        S::Completed => models::AgentInstanceStatusEnum::Completed,
    }
}

/// Maps an engine agent-history role to the REST role enum.
pub fn agent_history_role_enum(
    role: agent_model::AgentHistoryRole,
) -> models::AgentInstanceHistoryRoleEnum {
    use agent_model::AgentHistoryRole as R;
    match role {
        R::User => models::AgentInstanceHistoryRoleEnum::User,
        R::Assistant => models::AgentInstanceHistoryRoleEnum::Assistant,
        R::ToolResult => models::AgentInstanceHistoryRoleEnum::ToolResult,
        R::Configuration => models::AgentInstanceHistoryRoleEnum::Configuration,
    }
}

/// Maps an engine commit status to the REST commit-status enum.
pub fn agent_commit_status_enum(
    status: agent_model::AgentHistoryCommitStatus,
) -> models::AgentInstanceHistoryCommitStatusEnum {
    use agent_model::AgentHistoryCommitStatus as C;
    match status {
        C::Committed => models::AgentInstanceHistoryCommitStatusEnum::Committed,
        C::Pending => models::AgentInstanceHistoryCommitStatusEnum::Pending,
        C::Discarded => models::AgentInstanceHistoryCommitStatusEnum::Discarded,
    }
}

/// Maps a REST commit-status enum to the engine commit status.
pub fn agent_commit_status_from(
    status: &models::AgentInstanceHistoryCommitStatusEnum,
) -> agent_model::AgentHistoryCommitStatus {
    use agent_model::AgentHistoryCommitStatus as C;
    match status {
        models::AgentInstanceHistoryCommitStatusEnum::Committed => C::Committed,
        models::AgentInstanceHistoryCommitStatusEnum::Pending => C::Pending,
        models::AgentInstanceHistoryCommitStatusEnum::Discarded => C::Discarded,
    }
}

/// Maps an engine content block to the REST message-content shape. The engine's
/// `object` payload is an opaque JSON string; it is re-parsed into a structured
/// value so the wire carries JSON, not a JSON-in-a-string.
pub fn agent_message_content(
    c: &agent_model::AgentHistoryContent,
) -> Result<models::AgentInstanceMessageContent, serde_json::Error> {
    use agent_model::AgentHistoryContentType as CT;
    Ok(match c.content_type {
        CT::Text => models::AgentInstanceMessageContent::AgentInstanceTextContent(
            models::AgentInstanceTextContent::new(c.text.clone().unwrap_or_default()),
        ),
        CT::Document => models::AgentInstanceMessageContent::AgentInstanceDocumentContent(
            models::AgentInstanceDocumentContent::new(serde_json::from_str(
                c.document_reference.as_deref().unwrap_or("null"),
            )?),
        ),
        CT::Object => models::AgentInstanceMessageContent::AgentInstanceObjectContent(
            models::AgentInstanceObjectContent::new(types::Object(serde_json::from_str(
                c.object.as_deref().unwrap_or("null"),
            )?)),
        ),
    })
}

/// Maps an engine tool descriptor to the REST `AgentTool`.
pub fn agent_tool_result(t: &agent_model::AgentTool) -> models::AgentTool {
    models::AgentTool::new(
        t.name.clone(),
        match &t.description {
            Some(d) => types::Nullable::Present(d.clone()),
            None => types::Nullable::Null,
        },
        match &t.element_id {
            Some(e) => types::Nullable::Present(e.clone()),
            None => types::Nullable::Null,
        },
    )
}

/// Maps an engine tool call to the REST `AgentInstanceToolCall`. The opaque
/// arguments string is re-parsed into a JSON object; a non-object or unparsable
/// payload maps to null so the field stays schema-valid.
pub fn agent_tool_call_result(
    c: &agent_model::AgentHistoryToolCall,
) -> models::AgentInstanceToolCall {
    let arguments = c
        .arguments
        .as_ref()
        .and_then(|s| {
            serde_json::from_str::<std::collections::HashMap<String, serde_json::Value>>(s).ok()
        })
        .map(|m| {
            types::Nullable::Present(m.into_iter().map(|(k, v)| (k, types::Object(v))).collect())
        })
        .unwrap_or(types::Nullable::Null);
    models::AgentInstanceToolCall::new(
        c.tool_call_id.clone(),
        c.tool_name.clone(),
        match &c.element_id {
            Some(e) => types::Nullable::Present(e.clone()),
            None => types::Nullable::Null,
        },
        arguments,
    )
}

/// Maps engine per-turn metrics to the REST `AgentInstanceHistoryItemMetrics`
/// (every 8.10 per-turn counter; each is null when the turn did not report it).
pub fn agent_history_metrics_result(
    m: &agent_model::AgentHistoryMetrics,
) -> models::AgentInstanceHistoryItemMetrics {
    let n = |v: Option<i64>| v.map_or(types::Nullable::Null, types::Nullable::Present);
    models::AgentInstanceHistoryItemMetrics {
        input_tokens: n(m.input_tokens),
        output_tokens: n(m.output_tokens),
        reasoning_token_count: n(m.reasoning_token_count),
        cache_creation_token_count: n(m.cache_creation_token_count),
        cache_read_token_count: n(m.cache_read_token_count),
        duration_ms: n(m.duration_ms),
    }
}

/// Projects an [`readstore::AgentInstanceRow`] into the REST `AgentInstanceResult`.
/// `version_tag` is the projected `process_definition_version_tag` (null when the
/// deployment carried no tag); tools are decoded from the row's stored JSON,
/// defaulting to an empty list when absent or malformed; `elementInstanceKeys`
/// reports every element instance associated with the agent instance.
pub fn agent_system_prompt(
    prompt: &Option<Vec<agent_model::AgentHistoryContent>>,
) -> Result<Vec<models::AgentInstanceMessageContent>, serde_json::Error> {
    prompt
        .as_deref()
        .unwrap_or_default()
        .iter()
        .map(agent_message_content)
        .collect()
}

pub fn agent_instance_result(
    row: &readstore::AgentInstanceRow,
) -> Result<models::AgentInstanceResult, serde_json::Error> {
    let tools: Vec<agent_model::AgentTool> = serde_json::from_str(&row.tools_json)?;
    let completion_date = match row.completion_date_ms {
        Some(ms) => types::Nullable::Present(ms_to_datetime(ms)),
        None => types::Nullable::Null,
    };
    let version_tag = match &row.process_definition_version_tag {
        Some(tag) => types::Nullable::Present(tag.clone()),
        None => types::Nullable::Null,
    };
    Ok(models::AgentInstanceResult::new(
        models::AgentInstanceKey(row.agent_instance_key.to_string()),
        models::AgentDefinitionKey(row.agent_definition_key.to_string()),
        agent_instance_status_enum(row.status),
        models::AgentInstanceDefinitionResult::new(
            row.model.clone().unwrap_or_default(),
            row.provider.clone().unwrap_or_default(),
            agent_system_prompt(&row.system_prompt)?,
        ),
        models::AgentInstanceMetrics {
            input_tokens: row.input_tokens,
            output_tokens: row.output_tokens,
            reasoning_token_count: row.reasoning_token_count,
            cache_creation_token_count: row.cache_creation_token_count,
            cache_read_token_count: row.cache_read_token_count,
            model_calls: row.model_calls as i32,
            tool_calls: row.tool_calls as i32,
        },
        models::AgentInstanceLimits::new(
            row.max_model_calls as i32,
            row.max_tool_calls as i32,
            row.max_tokens,
        ),
        tools.iter().map(agent_tool_result).collect(),
        row.element_id.clone(),
        models::ProcessInstanceKey(row.process_instance_key.to_string()),
        models::ProcessInstanceKey(row.root_process_instance_key.to_string()),
        models::ProcessDefinitionKey(row.process_definition_key.to_string()),
        row.process_definition_id.clone(),
        row.process_definition_version,
        version_tag,
        tenant_or_default(&row.tenant_id),
        ms_to_datetime(row.creation_date_ms),
        ms_to_datetime(row.last_updated_date_ms),
        completion_date,
        row.element_instance_keys
            .iter()
            .map(|k| k.to_string())
            .collect(),
    ))
}

/// Projects an [`readstore::AgentHistoryRow`] into the REST
/// `AgentInstanceHistoryItemResult`. Content, tool calls and tools are decoded
/// from the row's stored JSON columns; metrics are the canonical input/output/
/// duration subset.
pub fn agent_history_item_result(
    row: &readstore::AgentHistoryRow,
) -> Result<models::AgentInstanceHistoryItemResult, serde_json::Error> {
    let content: Vec<agent_model::AgentHistoryContent> = serde_json::from_str(&row.content_json)?;
    let tool_calls: Vec<agent_model::AgentHistoryToolCall> =
        serde_json::from_str(&row.tool_calls_json)?;
    let tools: Vec<agent_model::AgentTool> = serde_json::from_str(&row.tools_json)?;
    let metrics = row
        .metrics_json
        .as_deref()
        .map(serde_json::from_str::<Option<agent_model::AgentHistoryMetrics>>)
        .transpose()?
        .flatten()
        .as_ref()
        .map(agent_history_metrics_result)
        .map_or(types::Nullable::Null, types::Nullable::Present);
    let limits: agent_model::AgentInstanceLimits = row
        .limits_json
        .as_deref()
        .map(serde_json::from_str)
        .transpose()?
        .unwrap_or_default();
    let mut result = models::AgentInstanceHistoryItemResult::new(
        models::AgentHistoryItemKey(row.agent_history_key.to_string()),
        row.history_item_id.clone().unwrap_or_default(),
        models::AgentInstanceKey(row.agent_instance_key.to_string()),
        models::ElementInstanceKey(row.element_instance_key.to_string()),
        models::JobKey(row.job_key.to_string()),
        row.job_lease.clone(),
        u32::try_from(row.loop_iteration)
            .ok()
            .filter(|iteration| *iteration > 0)
            .ok_or_else(|| {
                <serde_json::Error as serde::de::Error>::custom("invalid stored loopIteration")
            })?,
        agent_history_role_enum(row.role),
        content
            .iter()
            .map(agent_message_content)
            .collect::<Result<_, _>>()?,
        tool_calls.iter().map(agent_tool_call_result).collect(),
        metrics,
        agent_commit_status_enum(row.commit_status),
        ms_to_datetime(row.produced_at_ms),
        tools.iter().map(agent_tool_result).collect(),
        match &row.model {
            Some(m) => types::Nullable::Present(m.clone()),
            None => types::Nullable::Null,
        },
        match &row.provider {
            Some(p) => types::Nullable::Present(p.clone()),
            None => types::Nullable::Null,
        },
        models::AgentInstanceLimits::new(
            limits.max_model_calls as i32,
            limits.max_tool_calls as i32,
            limits.max_tokens,
        ),
        agent_system_prompt(&row.system_prompt)?,
    );
    // Deprecation window (#1283): also emit the pre-8.10 `jobLease` name so
    // clients that still read it keep working. Mirrors jobLeaseToken exactly.
    result.job_lease = Some(result.job_lease_token.clone());
    Ok(result)
}

/// The [`query::SortVal`] for an agent-instance row on the given REST sort field.
pub fn agent_instance_sort_field(field: &str) -> query::SortField<readstore::AgentInstanceRow> {
    match field {
        "agentDefinitionKey" => query::SortField::Num(|row| row.agent_definition_key as i128),
        "status" => query::SortField::Text(|row| row.status.as_str().to_string()),
        "elementId" => query::SortField::Text(|row| row.element_id.clone()),
        "processInstanceKey" => query::SortField::Num(|row| row.process_instance_key as i128),
        "rootProcessInstanceKey" => {
            query::SortField::Num(|row| row.root_process_instance_key as i128)
        }
        "processDefinitionKey" => query::SortField::Num(|row| row.process_definition_key as i128),
        "tenantId" => query::SortField::Text(|row| row.tenant_id.clone()),
        "creationDate" => query::SortField::Num(|row| row.creation_date_ms as i128),
        "lastUpdatedDate" => query::SortField::Num(|row| row.last_updated_date_ms as i128),
        "completionDate" => {
            query::SortField::OptNum(|row| row.completion_date_ms.map(|v| v as i128))
        }
        "agentInstanceKey" => query::SortField::Num(|row| row.agent_instance_key as i128),
        _ => query::SortField::Num(|row| row.agent_instance_key as i128),
    }
}

/// The value of `row` on `field` (see [`agent_instance_sort_field`]).
pub fn agent_instance_sort_val(row: &readstore::AgentInstanceRow, field: &str) -> query::SortVal {
    agent_instance_sort_field(field).value(row)
}

/// The [`query::SortVal`] for an agent-history row on the given REST sort field.
pub fn agent_history_sort_val(row: &readstore::AgentHistoryRow, field: &str) -> query::SortVal {
    match field {
        "producedAt" => query::SortVal::Num(row.produced_at_ms as i128),
        "loopIteration" => query::SortVal::Num(row.loop_iteration as i128),
        "historyItemKey" => query::SortVal::Num(row.agent_history_key as i128),
        _ => query::SortVal::Num(row.agent_history_key as i128),
    }
}

/// Matches an [`readstore::AgentInstanceRow`] against a REST agent-instance filter.
pub fn match_agent_instance_filter(
    row: &readstore::AgentInstanceRow,
    f: &models::AgentInstanceFilter,
) -> bool {
    query::match_agent_instance_key(&f.agent_instance_key, &row.agent_instance_key.to_string())
        && query::match_agent_definition_key(
            &f.agent_definition_key,
            &row.agent_definition_key.to_string(),
        )
        && query::match_agent_instance_status(&f.status, row.status.as_str())
        && query::match_element_id(&f.element_id, &row.element_id)
        && query::match_process_instance_key(
            &f.process_instance_key,
            &row.process_instance_key.to_string(),
        )
        && query::match_process_instance_key(
            &f.root_process_instance_key,
            &row.root_process_instance_key.to_string(),
        )
        && query::match_process_definition_key(
            &f.process_definition_key,
            &row.process_definition_key.to_string(),
        )
        && query::match_string_opt(&f.tenant_id, Some(&row.tenant_id))
        && query::match_date_time_ms(&f.creation_date, Some(row.creation_date_ms as i64))
        && query::match_date_time_ms(&f.last_updated_date, Some(row.last_updated_date_ms as i64))
        && query::match_date_time_ms(&f.completion_date, row.completion_date_ms.map(|v| v as i64))
        && query::match_string_opt(&f.process_definition_id, Some(&row.process_definition_id))
        && query::match_integer(
            &f.process_definition_version,
            Some(row.process_definition_version as i64),
        )
        && query::match_string_opt(
            &f.process_definition_version_tag,
            row.process_definition_version_tag.as_deref(),
        )
        && match_agent_instance_element_keys(&f.element_instance_keys, &row.element_instance_keys)
}

/// Matches the `elementInstanceKeys` filter: every provided key filter must be
/// satisfied by at least one of the instance's associated element instance keys
/// (the contract's "associated with all of the provided keys" semantics).
pub fn match_agent_instance_element_keys(
    filters: &Option<Vec<models::ElementInstanceKeyFilterProperty>>,
    keys: &[Key],
) -> bool {
    match filters {
        None => true,
        Some(fs) => fs.iter().all(|f| {
            keys.iter()
                .any(|k| query::match_element_instance_key(&Some(f.clone()), &k.to_string()))
        }),
    }
}

pub fn agent_commit_status_filter_values(
    filter: &models::AgentInstanceHistoryCommitStatusFilterProperty,
) -> Vec<agent_model::AgentHistoryCommitStatus> {
    use models::AgentInstanceHistoryCommitStatusFilterProperty as P;
    match filter {
        P::AgentInstanceHistoryCommitStatusEnum(e) => vec![agent_commit_status_from(e)],
        P::AdvancedAgentInstanceHistoryCommitStatusFilter(a) => {
            use models::AgentInstanceHistoryCommitStatusEnum as S;
            [S::Committed, S::Pending, S::Discarded]
                .into_iter()
                .filter(|status| {
                    a.dollar_exists != Some(false)
                        && a.dollar_eq.is_none_or(|value| value == *status)
                        && a.dollar_neq.is_none_or(|value| value != *status)
                        && a.dollar_in
                            .as_ref()
                            .is_none_or(|values| values.contains(status))
                })
                .map(|status| agent_commit_status_from(&status))
                .collect()
        }
    }
}

/// Matches an agent-history row's role against a REST role filter (exact enum or
/// advanced `$eq`/`$neq`/`$exists`/`$in`). A role is always present, so
/// `$exists: false` never matches.
pub fn match_agent_history_role(
    filter: &models::AgentInstanceHistoryRoleFilterProperty,
    role: agent_model::AgentHistoryRole,
) -> bool {
    use models::AgentInstanceHistoryRoleFilterProperty as P;
    let actual = agent_history_role_enum(role);
    match filter {
        P::AgentInstanceHistoryRoleEnum(e) => *e == actual,
        P::AdvancedAgentInstanceHistoryRoleFilter(a) => {
            a.dollar_eq.as_ref().is_none_or(|v| *v == actual)
                && a.dollar_neq.as_ref().is_none_or(|v| *v != actual)
                && a.dollar_exists.is_none_or(|ex| ex)
                && a.dollar_in
                    .as_ref()
                    .is_none_or(|list| list.contains(&actual))
        }
    }
}

#[cfg(test)]
mod search_pushdown_tests {
    //! #3398: the pushed-down, two-phase agent-instance search returns exactly
    //! what the original whole-table in-memory search returned, for every
    //! filter operator, sort and paging mode.

    use agent_model::{
        AgentDefinition, AgentHistoryContent, AgentHistoryContentType, AgentInstance,
        AgentInstanceLimits, AgentInstanceMetrics, AgentInstanceStatus, AgentType, Event,
    };

    use super::*;

    const STATUSES: [AgentInstanceStatus; 4] = [
        AgentInstanceStatus::Initializing,
        AgentInstanceStatus::Idle,
        AgentInstanceStatus::Thinking,
        AgentInstanceStatus::Completed,
    ];

    fn agent(key: Key) -> AgentInstance {
        let status = STATUSES[(key % 4) as usize];
        AgentInstance {
            agent_instance_key: key,
            agent_definition_key: 7 + key % 2,
            element_instance_key: key + 100_000,
            element_instance_keys: vec![key + 100_000, 500 + key % 3],
            element_id: format!("agent{}", key % 3),
            process_instance_key: 1_000 + key % 10,
            root_process_instance_key: 2_000 + key % 5,
            bpmn_process_id: format!("proc{}", key % 2),
            process_definition_key: 99 + key % 3,
            process_definition_version: (1 + key % 2) as i32,
            process_definition_version_tag: key.is_multiple_of(5).then(|| "v1".to_string()),
            tenant_id: if key.is_multiple_of(7) {
                "t7"
            } else {
                "<default>"
            }
            .to_string(),
            agent_type: AgentType::AiAgentTask,
            status,
            definition: AgentDefinition {
                model: Some("gpt".to_string()),
                provider: Some("openai".to_string()),
                system_prompt: Some(vec![AgentHistoryContent {
                    content_type: AgentHistoryContentType::Text,
                    text: Some(format!("prompt {key}")),
                    document_reference: None,
                    object: None,
                }]),
            },
            limits: AgentInstanceLimits::default(),
            metrics: AgentInstanceMetrics::default(),
            tools: Vec::new(),
            job_key: 0,
            job_lease: String::new(),
            created_at: 1_000 + (key * 37) % 101,
            last_updated_at: 2_000 + key,
            completed_at: if status == AgentInstanceStatus::Completed {
                3_000 + key
            } else {
                0
            },
        }
    }

    fn store() -> readstore::ReadStore {
        let store = readstore::ReadStore::open(None).unwrap();
        let events: Vec<Event> = (1..=120)
            .map(|k| Event::AgentInstanceCreated {
                instance_key: 1_000 + k % 10,
                agent_instance: agent(k),
            })
            .collect();
        let refs: Vec<&Event> = events.iter().collect();
        store.export(&refs).unwrap();
        store
    }

    /// The pre-#3398 search: every full row, filtered/sorted/paged in memory.
    fn reference(
        store: &readstore::ReadStore,
        body: Option<&models::AgentInstanceSearchQuery>,
    ) -> models::AgentInstanceSearchQueryResult {
        let rows = store.try_agent_instances().unwrap();
        let (response, keys) = agent_instance_page(body, &rows).unwrap();
        let items = keys
            .iter()
            .map(|k| {
                let row = rows.iter().find(|r| r.agent_instance_key == *k).unwrap();
                agent_instance_result(row).unwrap()
            })
            .collect();
        models::AgentInstanceSearchQueryResult::new(response, items)
    }

    fn pushed(
        store: &readstore::ReadStore,
        body: Option<&models::AgentInstanceSearchQuery>,
    ) -> models::AgentInstanceSearchQueryResult {
        search_agent_instances(
            body,
            |p| store.try_agent_instance_summaries(p),
            |k| store.try_agent_instances_by_keys(k),
        )
        .unwrap()
    }

    #[test]
    fn page_rows_are_owned_in_page_order_and_project_like_the_search() {
        // #3657: the snapshot-bound phase returns owned rows in page order, so
        // the REST projection can run after the read snapshots are released.
        let store = store();
        let body: models::AgentInstanceSearchQuery = serde_json::from_value(
            serde_json::json!({"sort": [{"field": "agentInstanceKey", "order": "DESC"}], "page": {"limit": 3}}),
        )
        .unwrap();
        let page = search_agent_instance_page(
            Some(&body),
            |p| store.try_agent_instance_summaries(p),
            |k| store.try_agent_instances_by_keys(k),
        )
        .unwrap();
        let all = store.try_agent_instances().unwrap();
        let (_, keys) = agent_instance_page(Some(&body), &all).unwrap();
        let got: Vec<Key> = page.rows.iter().map(|r| r.agent_instance_key).collect();
        assert_eq!(got, keys);
        assert!(!got.is_empty());
        assert_eq!(
            serde_json::to_value(page.into_result().unwrap()).unwrap(),
            serde_json::to_value(reference(&store, Some(&body))).unwrap()
        );
    }

    #[test]
    fn pushed_search_matches_the_in_memory_search() {
        let store = store();
        let filters = [
            serde_json::json!({}),
            serde_json::json!({"status": "IDLE"}),
            serde_json::json!({"status": "INITIALIZING"}),
            serde_json::json!({"status": {"$in": ["IDLE", "COMPLETED"]}, "processInstanceKey": "1003"}),
            serde_json::json!({"status": {"$neq": "IDLE"}}),
            serde_json::json!({"status": {"$like": "*ING"}}),
            serde_json::json!({"status": {"$exists": true}}),
            serde_json::json!({"agentInstanceKey": "17"}),
            serde_json::json!({"agentInstanceKey": {"$in": ["17", "18", "nope"]}}),
            serde_json::json!({"agentInstanceKey": {"$notIn": ["17"]}}),
            serde_json::json!({"agentInstanceKey": {"$eq": "nope"}}),
            serde_json::json!({"agentDefinitionKey": "8"}),
            serde_json::json!({"processInstanceKey": {"$in": ["1001", "1002"]}}),
            serde_json::json!({"rootProcessInstanceKey": "2003", "status": "THINKING"}),
            serde_json::json!({"processDefinitionKey": {"$eq": "100"}}),
            serde_json::json!({"processDefinitionId": "proc1", "tenantId": "t7"}),
            serde_json::json!({"processDefinitionId": {"$like": "proc*"}}),
            serde_json::json!({"tenantId": {"$in": ["<default>"]}}),
            serde_json::json!({"elementId": "agent1"}),
            serde_json::json!({"elementInstanceKeys": ["501"]}),
            serde_json::json!({"processDefinitionVersion": 2}),
            serde_json::json!({"processDefinitionVersionTag": "v1"}),
            serde_json::json!({"completionDate": {"$exists": true}}),
            serde_json::json!({"creationDate": {"$gt": "1970-01-01T00:00:01.050Z"}}),
        ];
        let shapes = [
            serde_json::json!({}),
            serde_json::json!({"page": {"limit": 5}}),
            serde_json::json!({"page": {"from": 3, "limit": 4}}),
            serde_json::json!({"sort": [{"field": "creationDate", "order": "DESC"}], "page": {"limit": 7}}),
            serde_json::json!({"sort": [{"field": "status"}, {"field": "elementId", "order": "DESC"}]}),
            serde_json::json!({"sort": [{"field": "completionDate"}], "page": {"from": 10, "limit": 10}}),
        ];
        let mut compared = 0;
        for filter in &filters {
            for shape in &shapes {
                let mut q = shape.clone();
                q["filter"] = filter.clone();
                let body: models::AgentInstanceSearchQuery =
                    serde_json::from_value(q.clone()).unwrap();
                let want = reference(&store, Some(&body));
                assert_eq!(pushed(&store, Some(&body)), want, "query {q}");
                // Follow the forward cursor too, so `after` paging is covered.
                if let types::Nullable::Present(end) = want.page.end_cursor.clone()
                    && shape.get("sort").is_some()
                {
                    let mut next = q.clone();
                    next["page"] = serde_json::json!({"after": end, "limit": 3});
                    let body: models::AgentInstanceSearchQuery =
                        serde_json::from_value(next.clone()).unwrap();
                    assert_eq!(
                        pushed(&store, Some(&body)),
                        reference(&store, Some(&body)),
                        "query {next}"
                    );
                }
                compared += 1;
            }
        }
        assert_eq!(pushed(&store, None), reference(&store, None));
        assert!(compared > 100);
    }

    fn idle_query() -> models::AgentInstanceSearchQuery {
        serde_json::from_value(
            serde_json::json!({"filter": {"status": "IDLE"}, "page": {"limit": 5}}),
        )
        .unwrap()
    }

    /// Runs the search with `between` applied to the store between phase one
    /// and phase two of the FIRST attempt only.
    fn raced(
        store: &readstore::ReadStore,
        body: &models::AgentInstanceSearchQuery,
        between: impl Fn(&readstore::ReadStore, &[Key]),
    ) -> (models::AgentInstanceSearchQueryResult, usize) {
        let fetches = std::cell::Cell::new(0);
        let result = search_agent_instances(
            Some(body),
            |p| {
                fetches.set(fetches.get() + 1);
                store.try_agent_instance_summaries(p)
            },
            |k| {
                if fetches.get() == 1 {
                    between(store, k);
                }
                store.try_agent_instances_by_keys(k)
            },
        )
        .unwrap();
        (result, fetches.get())
    }

    fn reexport(store: &readstore::ReadStore, ai: AgentInstance) {
        let event = Event::AgentInstanceCreated {
            instance_key: ai.process_instance_key,
            agent_instance: ai,
        };
        store.export(&[&event]).unwrap();
    }

    /// #3398 race: a returned row changes status between the phases. The
    /// search must not serve a THINKING row for an IDLE filter (nor its stale
    /// order/cursor); it re-runs and answers from a consistent read.
    #[test]
    fn a_row_updated_between_phases_is_not_served_stale() {
        let store = store();
        let body = idle_query();
        let (result, fetches) = raced(&store, &body, |s, keys| {
            let mut ai = agent(keys[0]);
            ai.status = AgentInstanceStatus::Thinking;
            reexport(s, ai);
        });
        assert_eq!(fetches, 2, "an inconsistent page must re-run the search");
        assert_eq!(result, reference(&store, Some(&body)));
        let items = serde_json::to_value(&result.items).unwrap();
        assert!(
            items
                .as_array()
                .unwrap()
                .iter()
                .all(|i| i["status"] == "IDLE"),
            "{items}"
        );
    }

    /// #3398 race: a returned row is deleted between the phases (phase two
    /// cannot find it). The page and its cursors must come from a read in
    /// which every returned row exists, so the search re-runs.
    #[test]
    fn a_row_deleted_between_phases_does_not_leave_a_dangling_cursor() {
        let store = store();
        let body = idle_query();
        let fetches = std::cell::Cell::new(0);
        let result = search_agent_instances(
            Some(&body),
            |p| {
                fetches.set(fetches.get() + 1);
                store.try_agent_instance_summaries(p)
            },
            |k| {
                let mut rows = store.try_agent_instances_by_keys(k)?;
                if fetches.get() == 1 {
                    rows.retain(|r| r.agent_instance_key != k[0]);
                }
                Ok(rows)
            },
        )
        .unwrap();
        assert_eq!(fetches.get(), 2);
        assert_eq!(result, reference(&store, Some(&body)));
        assert_eq!(result.items.len(), 5);
    }

    /// A row that changes on EVERY attempt is dropped, never served stale.
    #[test]
    fn a_row_that_keeps_changing_is_dropped_after_the_last_attempt() {
        let store = store();
        let body = idle_query();
        let target: std::cell::Cell<Option<Key>> = std::cell::Cell::new(None);
        let fetches = std::cell::Cell::new(0);
        let result = search_agent_instances(
            Some(&body),
            |p| {
                fetches.set(fetches.get() + 1);
                store.try_agent_instance_summaries(p)
            },
            |k| {
                let key = target.get().unwrap_or(k[0]);
                target.set(Some(key));
                let mut ai = agent(key);
                ai.last_updated_at += fetches.get() as u64 * 1_000;
                reexport(&store, ai);
                store.try_agent_instances_by_keys(k)
            },
        )
        .unwrap();
        assert_eq!(fetches.get(), AGENT_SEARCH_ATTEMPTS);
        let key = target.get().unwrap();
        assert_eq!(result.items.len(), 4);
        let items = serde_json::to_value(&result.items).unwrap();
        assert!(
            items
                .as_array()
                .unwrap()
                .iter()
                .all(|i| i["agentInstanceKey"].as_str() != Some(key.to_string().as_str())),
            "{items}"
        );
    }
}
