//! The AgentInstance write-side conversion shared by the gateway server and the
//! in-browser `engine-wasm` test engine (#1941).
//!
//! Both surfaces accept the spec's generated request models —
//! [`models::AgentInstanceCreationRequest`] (`POST /v2/agent-instances`) and
//! [`models::AgentInstanceUpdateRequest`] (`PATCH /v2/agent-instances/{key}`) —
//! and turn them into the engine [`Command::CreateAgentInstance`] /
//! [`Command::UpdateAgentInstance`] through the ONE conversion here, then answer
//! with the generated `createdHistory` items correlated by
//! [`created_history_from_events`]. Validation, key parsing, job attribution,
//! history-turn mapping and the lease-token reconciliation rule therefore cannot
//! drift between the two (the server/WASM parity test in `engine-wasm` pins it).
//!
//! What stays surface-specific is only what genuinely differs: the gateway's
//! partition routing / peer forwarding and its legacy-lease-name metric, and the
//! WASM engine's in-process apply.

pub use nanobpm_gateway_rest::{models as rest_models, strict};
use nanobpm_gateway_rest::{models, types};
use nanobpmn_engine_core::{
    AgentHistoryContent, AgentHistoryContentType, AgentHistoryMetrics, AgentHistoryRole,
    AgentHistoryToolCall, AgentHistoryTurn, AgentInstanceLimits, AgentInstanceStatus, AgentTool,
    Command, Event,
};
pub use nanobpmn_request_diagnostics::{
    BAD_REQUEST_TITLE, INVALID_ARGUMENT_TITLE, decode_title, json_syntax_detail, public_detail,
};

/// An engine key (`u64`, as in `engine-core`).
pub type Key = u64;

/// A request rejected before any engine command was built: a REST `400` with
/// this ProblemDetail `title` and `detail`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rejection {
    pub title: &'static str,
    pub detail: String,
}

impl Rejection {
    fn new(detail: impl Into<String>) -> Self {
        Self {
            title: INVALID_ARGUMENT_TITLE,
            detail: detail.into(),
        }
    }

    /// A request-decoding rejection, titled as the gateway's error-parity
    /// layer titles it ([`decode_title`] of the raw diagnostic, #2102).
    fn decode(raw: &str, detail: impl Into<String>) -> Self {
        Self {
            title: decode_title(raw),
            detail: detail.into(),
        }
    }
}

/// The canonical `jobLeaseToken` and its deprecated legacy alias were both
/// supplied with differing values (#1283).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConflictingLeaseTokens;

/// The REST `detail` for [`ConflictingLeaseTokens`].
pub const CONFLICTING_LEASE_TOKENS_DETAIL: &str = "jobLeaseToken and the deprecated legacy alias (leaseToken/jobLease) were both supplied \
     with different values. Supply only jobLeaseToken.";

impl From<ConflictingLeaseTokens> for Rejection {
    fn from(_: ConflictingLeaseTokens) -> Self {
        Rejection::new(CONFLICTING_LEASE_TOKENS_DETAIL)
    }
}

/// Pure resolution of the canonical `jobLeaseToken` / deprecated legacy
/// (`jobLease` / `leaseToken`) pair (#1283): returns the effective token and
/// whether the deprecated legacy spelling was present. Prefers the canonical
/// name, falls back to the legacy name, accepts both when they agree, and
/// rejects a request that supplies both with differing values. Counting a
/// legacy use is the caller's concern (the gateway meters it; WASM does not).
pub fn resolve_lease_token(
    canonical: Option<String>,
    legacy: Option<String>,
) -> Result<(Option<String>, bool), ConflictingLeaseTokens> {
    match (canonical, legacy) {
        (Some(c), Some(l)) if c != l => Err(ConflictingLeaseTokens),
        (Some(c), legacy) => Ok((Some(c), legacy.is_some())),
        (None, Some(l)) => Ok((Some(l), true)),
        (None, None) => Ok((None, false)),
    }
}

/// Decode a JSON request body into the generated model exactly as the gateway's
/// strict extractor does — an undefined property is rejected, never ignored —
/// then run the generated validation. A decode rejection's `detail` is the
/// shared [`public_detail`] of the decoder's diagnostic, the same text the
/// gateway's error-parity layer answers with (#2173). A non-empty body that is
/// not JSON (whitespace-only included) is the gateway's JSON syntax rejection
/// via [`json_syntax_detail`]; only a zero-byte body is absent, and an absent
/// body is rejected (both agent operations require one).
pub fn decode_request<T>(raw: &str) -> Result<T, Rejection>
where
    T: serde::de::DeserializeOwned + serde::Serialize + validator::Validate,
{
    let syntax = serde_json::from_str::<serde_json::Value>(raw).err();
    if let Some(detail) = json_syntax_detail(raw, syntax.map(|e| e.to_string()).as_deref()) {
        return Err(Rejection::decode(&detail, detail.clone()));
    }
    let parsed = strict::decode_strict::<T>(raw.as_bytes())
        .map_err(|e| Rejection::decode(&e, public_detail(&e)))?
        .ok_or_else(|| Rejection::decode("request body is required", "request body is required"))?;
    parsed
        .validate()
        .map_err(|e| Rejection::new(format!("invalid request body: {e}")))?;
    Ok(parsed)
}

/// A validated `POST /agent-instances` request, ready to apply.
#[derive(Debug, Clone, PartialEq)]
pub struct CreateAgentInstance {
    pub element_instance_key: Key,
    pub job_key: Key,
    pub job_lease: String,
    pub history: Vec<AgentHistoryTurn>,
}

impl CreateAgentInstance {
    /// The submitted `historyItemId`s, in request order, for
    /// [`created_history_from_events`].
    pub fn submitted_ids(&self) -> Vec<String> {
        submitted_ids(&self.history)
    }

    /// The engine command.
    pub fn into_command(self) -> Command {
        Command::CreateAgentInstance {
            element_instance_key: self.element_instance_key,
            job_key: self.job_key,
            job_lease: self.job_lease,
            definition: Default::default(),
            limits: None,
            history: self.history,
        }
    }
}

/// A validated `PATCH /agent-instances/{key}` request. The ownership fields the
/// 8.10 request omits (`elementId`, `processInstanceKey`) are resolved against
/// engine state by the caller and supplied to [`Self::into_command`].
#[derive(Debug, Clone, PartialEq)]
pub struct UpdateAgentInstance {
    pub agent_instance_key: Key,
    pub element_instance_key: Key,
    pub job_key: Key,
    pub job_lease: String,
    pub status: Option<AgentInstanceStatus>,
    pub history: Vec<AgentHistoryTurn>,
}

impl UpdateAgentInstance {
    /// The submitted `historyItemId`s, in request order.
    pub fn submitted_ids(&self) -> Vec<String> {
        submitted_ids(&self.history)
    }

    /// The engine command, given the instance's resolved ownership.
    pub fn into_command(self, element_id: String, process_instance_key: Key) -> Command {
        Command::UpdateAgentInstance {
            agent_instance_key: self.agent_instance_key,
            element_instance_key: self.element_instance_key,
            element_id,
            process_instance_key,
            job_key: self.job_key,
            job_lease: self.job_lease,
            status: self.status,
            metrics: Default::default(),
            tools: None,
            history: self.history,
        }
    }
}

fn submitted_ids(history: &[AgentHistoryTurn]) -> Vec<String> {
    history
        .iter()
        .map(|turn| turn.history_item_id.clone().unwrap_or_default())
        .collect()
}

/// Convert a `POST /agent-instances` body into the create command.
/// `job_lease_token` is the already-reconciled lease ([`resolve_lease_token`]).
pub fn create_agent_instance(
    body: &models::AgentInstanceCreationRequest,
    job_lease_token: Option<&str>,
) -> Result<CreateAgentInstance, Rejection> {
    let element_instance_key = parse_element_instance_key(&body.element_instance_key.0)?;
    let (job_key, job_lease) =
        parse_agent_job_attribution(Some(body.job_key.0.as_str()), job_lease_token)?;
    if element_instance_key == 0 || body.history.is_empty() {
        return Err(Rejection::new(
            "A positive elementInstanceKey and nonempty history are required.",
        ));
    }
    validate_agent_history(&body.history)?;
    let history = body
        .history
        .iter()
        .map(|item| agent_history_turn_from(item, job_key, &job_lease))
        .collect();
    Ok(CreateAgentInstance {
        element_instance_key,
        job_key,
        job_lease,
        history,
    })
}

/// Convert a `PATCH /agent-instances/{agentInstanceKey}` path key and body into
/// the update command. `job_lease_token` is the already-reconciled lease.
pub fn update_agent_instance(
    agent_instance_key: &str,
    body: &models::AgentInstanceUpdateRequest,
    job_lease_token: Option<&str>,
) -> Result<UpdateAgentInstance, Rejection> {
    let agent_key: Key = agent_instance_key.parse().map_err(|_| {
        Rejection::new(format!(
            "Agent instance key '{agent_instance_key}' is not a valid key."
        ))
    })?;
    let element_instance_key = parse_element_instance_key(&body.element_instance_key.0)?;
    let (job_key, job_lease) =
        parse_agent_job_attribution(Some(body.job_key.0.as_str()), job_lease_token)?;
    if element_instance_key == 0 || agent_key == 0 {
        return Err(Rejection::new(
            "Agent and element instance keys must be positive.",
        ));
    }
    let history = match &body.history {
        Some(types::Nullable::Present(items)) => {
            validate_agent_history(items)?;
            items
                .iter()
                .map(|item| agent_history_turn_from(item, job_key, &job_lease))
                .collect()
        }
        _ => Vec::new(),
    };
    Ok(UpdateAgentInstance {
        agent_instance_key: agent_key,
        element_instance_key,
        job_key,
        job_lease,
        status: body.status.map(agent_update_status),
        history,
    })
}

fn parse_element_instance_key(raw: &str) -> Result<Key, Rejection> {
    raw.parse()
        .map_err(|_| Rejection::new(format!("Element instance key '{raw}' is not a valid key.")))
}

/// The request's job attribution: a positive `jobKey` and a lease string.
pub fn parse_agent_job_attribution(
    job_key: Option<&str>,
    job_lease: Option<&str>,
) -> Result<(Key, String), Rejection> {
    match (job_key, job_lease) {
        (Some(key), Some(lease)) => {
            let key = key
                .parse::<Key>()
                .ok()
                .filter(|key| *key > 0)
                .ok_or_else(|| Rejection::new("jobKey must be a positive key."))?;
            Ok((key, lease.to_owned()))
        }
        _ => Err(Rejection::new(
            "A positive jobKey and a jobLease string are required.",
        )),
    }
}

/// The history constraints the generated validation does not express.
pub fn validate_agent_history(items: &[models::AgentInstanceHistoryItem]) -> Result<(), Rejection> {
    for item in items {
        if item.history_item_id.trim().is_empty() {
            return Err(Rejection::new("historyItemId must be nonblank."));
        }
        if item.loop_iteration == 0 || item.loop_iteration > i32::MAX as u32 {
            return Err(Rejection::new("loopIteration must be a positive int32."));
        }
        if item.produced_at.timestamp_millis() < 0 {
            return Err(Rejection::new(
                "producedAt must not precede the Unix epoch.",
            ));
        }
    }
    Ok(())
}

/// Flattens an `Option<Nullable<T>>` (field absent vs. explicit null) to an
/// `Option<&T>` — a value is only "there" when present AND not null.
fn present<T>(field: &Option<types::Nullable<T>>) -> Option<&T> {
    match field {
        Some(types::Nullable::Present(v)) => Some(v),
        _ => None,
    }
}

fn nullable<T: Clone>(field: &types::Nullable<T>) -> Option<T> {
    match field {
        types::Nullable::Present(v) => Some(v.clone()),
        types::Nullable::Null => None,
    }
}

/// Maps a REST update-status enum to the engine status. `UPDATE` can only drive
/// an instance to an *active* state (`COMPLETED` is reached by completing the
/// owning job), so the enum has no completed arm.
pub fn agent_update_status(status: models::AgentInstanceUpdateStatusEnum) -> AgentInstanceStatus {
    use models::AgentInstanceUpdateStatusEnum as U;
    match status {
        U::Idle => AgentInstanceStatus::Idle,
        U::Thinking => AgentInstanceStatus::Thinking,
        U::ToolCalling => AgentInstanceStatus::ToolCalling,
        U::ToolDiscovery => AgentInstanceStatus::ToolDiscovery,
    }
}

fn agent_history_role_from(role: &models::AgentInstanceHistoryRoleEnum) -> AgentHistoryRole {
    use models::AgentInstanceHistoryRoleEnum as R;
    match role {
        R::User => AgentHistoryRole::User,
        R::Assistant => AgentHistoryRole::Assistant,
        R::ToolResult => AgentHistoryRole::ToolResult,
        R::Configuration => AgentHistoryRole::Configuration,
    }
}

/// Maps a REST content block to the engine content. Structured payloads are
/// serialised back to the opaque JSON strings the engine stores.
#[allow(
    clippy::expect_used,
    reason = "infallible by construction: the document reference is a serde-derived DTO that always serializes to a String"
)]
pub fn agent_content_from(c: &models::AgentInstanceMessageContent) -> AgentHistoryContent {
    use models::AgentInstanceMessageContent as M;
    let (content_type, text, document_reference, object) = match c {
        M::AgentInstanceTextContent(c) => (
            AgentHistoryContentType::Text,
            Some(c.text.clone()),
            None,
            None,
        ),
        M::AgentInstanceDocumentContent(c) => (
            AgentHistoryContentType::Document,
            None,
            Some(
                serde_json::to_string(&c.document_reference).expect("document DTO is serializable"),
            ),
            None,
        ),
        M::AgentInstanceObjectContent(c) => (
            AgentHistoryContentType::Object,
            None,
            None,
            Some(c.object.0.to_string()),
        ),
    };
    AgentHistoryContent {
        content_type,
        text,
        document_reference,
        object,
    }
}

fn agent_tool_from(t: &models::AgentTool) -> AgentTool {
    AgentTool {
        name: t.name.clone(),
        description: nullable(&t.description),
        element_id: nullable(&t.element_id),
    }
}

fn agent_tool_call_from(c: &models::AgentInstanceToolCall) -> AgentHistoryToolCall {
    let arguments = match &c.arguments {
        types::Nullable::Present(m) => {
            let obj: serde_json::Map<String, serde_json::Value> =
                m.iter().map(|(k, v)| (k.clone(), v.0.clone())).collect();
            Some(serde_json::Value::Object(obj).to_string())
        }
        types::Nullable::Null => None,
    };
    AgentHistoryToolCall {
        tool_call_id: c.tool_call_id.clone(),
        tool_name: c.tool_name.clone(),
        element_id: nullable(&c.element_id),
        arguments,
    }
}

/// An absent or explicit-null counter is `None`. No `..Default::default()`: a
/// counter the engine gains must be mapped here, not silently dropped.
fn agent_history_metrics_from(
    m: &models::AgentInstanceHistoryItemMetricsRequest,
) -> AgentHistoryMetrics {
    let val = |n: &Option<types::Nullable<i64>>| present(n).copied();
    AgentHistoryMetrics {
        input_tokens: val(&m.input_tokens),
        output_tokens: val(&m.output_tokens),
        reasoning_token_count: val(&m.reasoning_token_count),
        cache_creation_token_count: val(&m.cache_creation_token_count),
        cache_read_token_count: val(&m.cache_read_token_count),
        duration_ms: val(&m.duration_ms),
    }
}

/// Builds an engine [`AgentHistoryTurn`] from a REST history item. The
/// request-level `jobKey`/`jobLease` are attributed to every turn in the batch.
pub fn agent_history_turn_from(
    item: &models::AgentInstanceHistoryItem,
    job_key: Key,
    job_lease: &str,
) -> AgentHistoryTurn {
    let limits = item.limits.as_ref().map(|l| AgentInstanceLimits {
        max_tokens: l.max_tokens,
        max_model_calls: i64::from(l.max_model_calls),
        max_tool_calls: i64::from(l.max_tool_calls),
    });
    AgentHistoryTurn {
        changed_attributes: [
            (item.model.is_some(), "model"),
            (item.provider.is_some(), "provider"),
            (present(&item.system_prompt).is_some(), "systemPrompt"),
            (present(&item.tools).is_some(), "tools"),
            (item.limits.is_some(), "maxTokens"),
            (item.limits.is_some(), "maxModelCalls"),
            (item.limits.is_some(), "maxToolCalls"),
        ]
        .into_iter()
        .filter(|(present, _)| *present)
        .map(|(_, field)| field.to_owned())
        .collect(),
        loop_iteration: i32::try_from(item.loop_iteration).unwrap_or(i32::MAX),
        produced_at: u64::try_from(item.produced_at.timestamp_millis()).unwrap_or(0),
        role: agent_history_role_from(&item.role),
        content: item.content.iter().map(agent_content_from).collect(),
        system_prompt: present(&item.system_prompt)
            .map(|prompt| prompt.iter().map(agent_content_from).collect()),
        tool_calls: present(&item.tool_calls)
            .map(|v| v.iter().map(agent_tool_call_from).collect())
            .unwrap_or_default(),
        metrics: present(&item.metrics).map(agent_history_metrics_from),
        history_item_id: Some(item.history_item_id.clone()),
        tools: present(&item.tools)
            .map(|v| v.iter().map(agent_tool_from).collect())
            .unwrap_or_default(),
        model: item.model.clone(),
        provider: item.provider.clone(),
        limits,
        job_key,
        job_lease: job_lease.to_owned(),
        ..Default::default()
    }
}

/// The `createdHistory` of a create/update response: each emitted
/// `AgentHistoryCreated` / `AgentHistoryDeduplicated` correlated to its
/// submitted item. `None` when some submitted item has no event (the caller
/// answers a 500 rather than fabricating a key).
pub fn created_history_from_events(
    events: &[Event],
    submitted_ids: Vec<String>,
) -> Option<Vec<models::AgentInstanceCreatedHistoryItem>> {
    let created = events
        .iter()
        .filter_map(|event| match event {
            Event::AgentHistoryCreated { record, .. } => Some((
                record.history_item_id.clone().unwrap_or_default(),
                record.agent_history_key.to_string(),
                record.is_duplicate,
            )),
            Event::AgentHistoryDeduplicated {
                history_item_id,
                original_agent_history_key,
                ..
            } => Some((
                history_item_id.clone(),
                original_agent_history_key.to_string(),
                true,
            )),
            _ => None,
        })
        .collect();
    correlate_created_history(submitted_ids, created)
}

/// The created agent instance's key, from the create command's events.
pub fn created_agent_instance_key(events: &[Event]) -> Option<Key> {
    events.iter().find_map(|e| match e {
        Event::AgentInstanceCreated { agent_instance, .. } => {
            Some(agent_instance.agent_instance_key)
        }
        _ => None,
    })
}

/// Correlates each emitted history event (in emission order) to a submitted
/// item, yielding one result per submitted item in submission order.
///
/// Matching prefers a non-empty `historyItemId` equality; failing that it
/// consumes the next remaining event (position 0 of the shrinking list) — not
/// the submitted index, which would mis-pair once any id fails to match.
fn correlate_created_history(
    submitted_ids: Vec<String>,
    mut created: Vec<(String, String, bool)>,
) -> Option<Vec<models::AgentInstanceCreatedHistoryItem>> {
    let mut out = Vec::with_capacity(submitted_ids.len());
    for id in submitted_ids {
        let pos = created
            .iter()
            .position(|(eid, _, _)| !id.is_empty() && *eid == id)
            .or(if created.is_empty() { None } else { Some(0) })?;
        let (eid, key, dup) = created.remove(pos);
        out.push(models::AgentInstanceCreatedHistoryItem::new(
            if id.is_empty() { eid } else { id },
            models::AgentHistoryItemKey(key),
            dup,
        ));
    }
    Some(out)
}

#[cfg(test)]
mod tests;
