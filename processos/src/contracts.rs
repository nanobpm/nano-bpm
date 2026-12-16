//! The **read contract** with Nano: typed mirrors of the gateway's public
//! `/console/api` trace + metrics DTOs, and a thin HTTP client that fetches them.
//!
//! These structs are deliberately a *copy* of the gateway's wire shapes (camelCase
//! JSON), not a shared crate import — that is what keeps the dependency one-way.
//! Nano owns the producer side; ProcessOS owns this consumer mirror and versions it
//! independently. If a field Nano emits is missing here, `serde` ignores it; if a
//! field we read is absent, it deserialises to `None`/default.
//!
//! Some mirrored fields aren't consumed by the Stage-T1 Insights fold yet (e.g.
//! `version`, `business_id`, `job_type`); they are kept so the contract type is
//! faithful and later stages can read them without re-deriving the shape.
#![allow(dead_code)]

use serde::Deserialize;

/// One row of `GET /console/api/traces` (a `trace::TraceSummaryDto`).
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TraceSummary {
    pub instance_key: String,
    pub process_id: String,
    pub version: Option<i32>,
    #[serde(default)]
    pub business_id: Option<String>,
    pub outcome: String,
    pub started_at: u64,
    #[serde(default)]
    pub ended_at: Option<u64>,
    #[serde(default)]
    pub duration_ms: Option<u64>,
    pub element_count: usize,
    pub incident_count: usize,
}

/// `GET /console/api/traces/{key}` (a `trace::InstanceTraceDto`).
#[derive(Debug, Clone, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct InstanceTrace {
    pub instance_key: String,
    pub process_id: String,
    pub version: Option<i32>,
    pub outcome: String,
    #[serde(default)]
    pub started_at: u64,
    #[serde(default)]
    pub duration_ms: Option<u64>,
    #[serde(default)]
    pub elements: Vec<Element>,
    #[serde(default)]
    pub incidents: Vec<Incident>,
    /// Instance creation inputs (Tier-1 capture). Present only when the source
    /// node ran with `NANOBPMN_TRACE_VARIABLES`/`NANOBPMN_TRACE_STIMULI` (i.e.
    /// `c8 nano --capture`); `None` otherwise. Drives recorded-input replay.
    #[serde(default)]
    pub creation_variables: Option<Variables>,
    /// The instance's terminal ROOT variable state (#1739), present when the
    /// source captured variables and the instance has ended. Replay compares
    /// its terminal output against this, separately from the stimulus inputs.
    #[serde(default)]
    pub terminal_variables: Option<Variables>,
    /// The ordered Tier-2 recorded-input stimulus log. Present only under
    /// `NANOBPMN_TRACE_STIMULI`; `None` otherwise.
    #[serde(default)]
    pub stimuli: Option<Vec<Stimulus>>,
    /// True when the per-instance stimulus cap dropped later inputs — the log is
    /// then incomplete and the instance is not safe to replay.
    #[serde(default)]
    pub stimuli_truncated: bool,
    /// Application-domain **content** signals projected onto the trace (ProcessOS
    /// domain-signal plane, `docs/processos-domain-signal-plane.md` §2). Additive
    /// and absent-safe: a trace that projects none deserializes exactly as before
    /// (empty vec). The reasoner keys on the generic `role`/`scope` here, never on
    /// an app's own `kind` — see [`DomainSignal`].
    #[serde(default)]
    pub domain_signals: Vec<DomainSignal>,
    /// The delayed correctness/value signal (outcome-truth, doc 3 §2), when the app
    /// supplies a richer one than the instance's terminal `outcome`. Absent by
    /// default; consumers fall back to `outcome` when this is `None`.
    #[serde(default)]
    pub outcome_truth: Option<OutcomeTruth>,
}

/// The **generic, closed** role vocabulary the reasoner keys on — the domain-free
/// projection of an app's own signal `kind` (doc #6 §2.2). Patterns are expressed
/// over `role`, never over app `kind`s, so the reasoner stays domain-agnostic. An
/// unknown/unmapped app role deserializes to [`Role::Note`] (`#[serde(other)]`), so
/// a new app kind can never leak an unhandled variant into the reasoner.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, serde::Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub enum Role {
    /// A durable fact/learning discovered during execution (e.g. blackboard `learning`).
    Knowledge,
    /// An assertion of ownership/intent over a resource (e.g. a file `claim`).
    Claim,
    /// A constraint/decision that narrows later work (e.g. `constraint-change`).
    Constraint,
    /// An observed defect/failure class.
    Defect,
    /// A handoff of work/context between actors.
    Handoff,
    /// A decision record.
    Decision,
    /// The catch-all: an unclassified note, and the fallback for any unknown app role.
    #[default]
    #[serde(other)]
    Note,
}

impl Role {
    /// The stable lowercase label for this role (matches the serde wire form).
    pub fn as_str(self) -> &'static str {
        match self {
            Role::Knowledge => "knowledge",
            Role::Claim => "claim",
            Role::Constraint => "constraint",
            Role::Defect => "defect",
            Role::Handoff => "handoff",
            Role::Decision => "decision",
            Role::Note => "note",
        }
    }
}

/// A generic scope bag: *what* a signal is about, in domain-free dimensions. This is
/// what lets the reasoner express sibling-scope patterns — "repeated across sibling
/// `actor`s within one `instance`" (redundant-recompute / contention) — with no
/// domain word (doc #6 §1.2). Extra generic dims (e.g. `wave`) are preserved in
/// `extra` rather than requiring a named field.
#[derive(Debug, Clone, Deserialize, serde::Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct Scope {
    /// The process instance the signal is about (the ambient `__instance` join key).
    #[serde(default)]
    pub instance: Option<String>,
    /// The BPMN element the signal is about, when narrower than the instance.
    #[serde(default)]
    pub element: Option<String>,
    /// The actor/worker the signal is about (e.g. nano-workforce `author_task`).
    #[serde(default)]
    pub actor: Option<String>,
    /// A partition/cohort dimension (e.g. a `wave`), when the app scopes by one.
    #[serde(default)]
    pub partition: Option<String>,
    /// Any further generic scope dimensions the app supplies (e.g. `wave` as a
    /// number), preserved verbatim without inventing a named field per domain.
    #[serde(flatten, default)]
    pub extra: std::collections::BTreeMap<String, serde_json::Value>,
}

/// One application-domain content signal projected onto a trace (doc #6 §2). It is
/// **observation, never replay input** (blackboard/domain content is non-replayable).
/// Two generic dimensions — [`Role`] and [`Scope`] — carry the reasoning weight and
/// keep the reasoner domain-free.
#[derive(Debug, Clone, Deserialize, serde::Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct DomainSignal {
    /// App-declared namespace, e.g. `"nano-workforce/blackboard"`.
    #[serde(default)]
    pub ns: String,
    /// The app's own signal kind (its domain vocabulary), mapped onto `role`.
    #[serde(default)]
    pub kind: String,
    /// The generic role the reasoner keys on (unknown → [`Role::Note`]).
    #[serde(default)]
    pub role: Role,
    /// The generic scope: which instance/element/actor/partition the signal is about.
    #[serde(default)]
    pub scope: Scope,
    /// Best-effort BPMN element anchor (may be absent).
    #[serde(default)]
    pub element_id: Option<String>,
    /// Signal timestamp (ms since epoch), when known.
    #[serde(default)]
    pub at: Option<u64>,
    /// Free-text payload / description.
    #[serde(default)]
    pub body: Option<String>,
    /// Idempotency key mirroring the app's own dedupe key, when present.
    #[serde(default)]
    pub dedupe_key: Option<String>,
    /// Origin marker distinguishing **measured** evidence from an **agent prior**
    /// (e.g. `"measured"`, `"blackboard"`, `"agent-retro"`). A non-measured origin
    /// enters the reasoner strictly as a **prior that raises a pattern's prior** and
    /// must be confirmed by measured cross-corpus evidence + `outcomeTruth` before any
    /// suggestion — measured evidence and agent priors are never conflated
    /// ("retro nominates, ProcessOS measures, human decides"). Absent → treated as
    /// measured/observed.
    #[serde(default)]
    pub provenance: Option<String>,
    /// Prior strength in `0.0..=1.0` for a hypothesis-origin signal; absent for
    /// measured observations.
    #[serde(default)]
    pub confidence: Option<f64>,
}

impl DomainSignal {
    /// True when this signal is measured/observed evidence rather than an agent
    /// prior/hypothesis. Absent provenance ⇒ measured. Origins mentioning `agent`,
    /// `retro`, `hypothesis`, or `prior` are treated as non-measured priors, which
    /// the reasoner must confirm with measured evidence before acting on.
    pub fn is_measured(&self) -> bool {
        match self.provenance.as_deref() {
            None => true,
            Some(p) => {
                let p = p.to_ascii_lowercase();
                !(p.contains("agent")
                    || p.contains("retro")
                    || p.contains("hypothesis")
                    || p.contains("prior"))
            }
        }
    }
}

/// The delayed correctness/value signal for an instance (doc #6 §2, doc 3 §2). All
/// fields optional and absent-safe; consumers fall back to the instance `outcome`
/// when the whole struct is `None`.
#[derive(Debug, Clone, Deserialize, serde::Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct OutcomeTruth {
    /// A richer status than the terminal `outcome`, e.g. `merged | escalated | abandoned`.
    #[serde(default)]
    pub status: Option<String>,
    /// How many rounds the instance took to converge, when meaningful.
    #[serde(default)]
    pub rounds_to_converge: Option<u32>,
    /// Count of rework events observed on the instance.
    #[serde(default)]
    pub rework_events: Option<u32>,
    /// An optional scalar objective value for the §6 objective.
    #[serde(default)]
    pub value: Option<f64>,
}

/// A captured variable map on a trace (mirrors the gateway's `VariablesDto`).
/// When the snapshot exceeded the node's byte cap, `values` is `None` and
/// `truncated` is true — the instance is then not replayable.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Variables {
    #[serde(default)]
    pub truncated: bool,
    #[serde(default)]
    pub bytes: usize,
    #[serde(default)]
    pub values: Option<serde_json::Value>,
}

/// One recorded external input on the Tier-2 log (mirrors `StimulusDto`). `kind`
/// is one of `jobCompleted` | `userTaskCompleted` | `message` | `timer` |
/// `variablesSet`; `reference` is the job *type* for `jobCompleted` (so replay
/// matches by semantic type, not element position) and the element id for
/// message/timer.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Stimulus {
    pub seq: u32,
    pub at: u64,
    pub kind: String,
    #[serde(default)]
    pub reference: Option<String>,
    #[serde(default)]
    pub variables: Option<Variables>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Element {
    pub element_id: String,
    #[serde(default)]
    pub duration_ms: Option<u64>,
    #[serde(default)]
    pub incidents: u32,
    #[serde(default)]
    pub job: Option<Job>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Job {
    #[serde(rename = "type")]
    pub job_type: String,
    #[serde(default)]
    pub queue_ms: Option<u64>,
    #[serde(default)]
    pub service_ms: Option<u64>,
    #[serde(default)]
    pub failures: u32,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Incident {
    pub element_id: String,
    pub kind: String,
    pub reason: String,
}

/// The subset of `GET /console/api/metrics` (a `MetricsDto`) ProcessOS surfaces as
/// live gauges. Unused fields are ignored by `serde`. It is re-emitted verbatim in
/// the Insights document, so it is `Serialize` as well as `Deserialize`.
#[derive(Debug, Clone, Deserialize, serde::Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct Metrics {
    pub timestamp_ms: u64,
    pub active_instances: i64,
    pub creates_total: u64,
    pub completions_total: u64,
    #[serde(default)]
    pub connections_active: i64,
    #[serde(default)]
    pub resident_bytes: Option<u64>,
}

/// `GET /v2/topology` — the cluster's brokers. ProcessOS reads it to discover the
/// per-node console endpoints, because trace data is **partition-local**: a single
/// node's `/console/api/traces` only sees the instances its partitions own, so a
/// cluster-wide measurement must union every node.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Topology {
    #[serde(default)]
    pub brokers: Vec<Broker>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Broker {
    pub node_id: i32,
    pub host: String,
    pub port: u16,
}

/// Validate an engine key (a decimal `i64` rendered as a string) before it is
/// spliced into a request path, so an engine/user-supplied value can never add
/// path segments, a query, a fragment or userinfo to the outbound URL.
pub fn engine_key_segment(key: &str) -> Result<&str, String> {
    if !key.is_empty() && key.len() <= 20 && key.bytes().all(|b| b.is_ascii_digit()) {
        Ok(key)
    } else {
        Err(format!(
            "invalid engine key {key:?}: expected a numeric key"
        ))
    }
}

/// One archived (evicted) process instance, as the console instance list serves it
/// under `include=archive` (#2676, follow-up of #1783). Only the read-model row
/// survives eviction (no element/job trace), so this is a narrower shape than
/// [`InstanceTrace`].
#[derive(Debug, Clone, PartialEq, Deserialize, serde::Serialize)]
pub struct ArchivedInstance {
    pub key: String,
    pub process_id: String,
    #[serde(default)]
    pub version: Option<i64>,
    /// `Completed` | `Terminated` (an archived instance is terminal).
    pub state: String,
    #[serde(default)]
    pub start_date_ms: u64,
    #[serde(default)]
    pub has_incident: bool,
    pub archived: ArchiveLocation,
}

/// Where an archived instance was read from.
#[derive(Debug, Clone, PartialEq, Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ArchiveLocation {
    pub segment: String,
    /// RFC 3339 archive time of the batch holding the instance.
    pub archived_at: String,
}

/// One partition's part of an archive read.
#[derive(Debug, Clone, Default, PartialEq, Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ArchivePartition {
    pub partition: u64,
    #[serde(default)]
    pub segments_total: u64,
    #[serde(default)]
    pub segments_scanned: u64,
    #[serde(default)]
    pub from: Option<String>,
    #[serde(default)]
    pub to: Option<String>,
}

/// A segment or manifest the archive read could not use.
#[derive(Debug, Clone, PartialEq, Deserialize, serde::Serialize)]
pub struct ArchiveUnavailable {
    pub file: String,
    pub reason: String,
}

/// The archive completeness notice — the same shape the console API attaches to an
/// `include=archive` page, so ProcessOS reports exactly what the server reports and
/// a partial archive read is never presented as complete.
#[derive(Debug, Clone, Default, PartialEq, Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ArchiveCompleteness {
    #[serde(default)]
    pub complete: bool,
    #[serde(default)]
    pub available: bool,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub truncated: bool,
    #[serde(default)]
    pub truncated_by: Option<String>,
    #[serde(default)]
    pub partitions: Vec<ArchivePartition>,
    #[serde(default)]
    pub unavailable: Vec<ArchiveUnavailable>,
    #[serde(default)]
    pub corrupt_records: u64,
}

impl ArchiveCompleteness {
    /// A notice for when no archive could be read at all.
    pub fn not_available(reason: impl Into<String>) -> Self {
        Self {
            reason: Some(reason.into()),
            ..Self::default()
        }
    }

    /// Fold the notice of a later page into this one: the result is complete only
    /// if every page was, and keeps the first reason/truncation seen.
    fn merge(&mut self, other: ArchiveCompleteness) {
        self.complete = self.complete && other.complete;
        self.available = self.available && other.available;
        if self.reason.is_none() {
            self.reason = other.reason;
        }
        if !self.truncated && other.truncated {
            self.truncated = true;
            self.truncated_by = other.truncated_by;
        }
        for u in other.unavailable {
            if !self.unavailable.contains(&u) {
                self.unavailable.push(u);
            }
        }
        self.corrupt_records = self.corrupt_records.max(other.corrupt_records);
        self.merge_partitions(other.partitions);
    }

    /// Merge per-partition coverage conservatively: a partition seen on any page is
    /// kept, and its coverage is what *every* page covered — the most segments any
    /// page saw, the fewest any page scanned, and the narrowest `from..to` window
    /// (an unknown bound on any page makes the bound unknown). A partition present
    /// on one page but missing from another means the pages disagree about what
    /// the archive holds, so the read is not complete.
    fn merge_partitions(&mut self, other: Vec<ArchivePartition>) {
        let mut disagree = self.partitions.len() != other.len();
        let mut matched = vec![false; self.partitions.len()];
        for o in other {
            match self
                .partitions
                .iter()
                .position(|p| p.partition == o.partition)
            {
                Some(i) => {
                    if let Some(m) = matched.get_mut(i) {
                        *m = true;
                    }
                    if let Some(p) = self.partitions.get_mut(i) {
                        p.segments_total = p.segments_total.max(o.segments_total);
                        p.segments_scanned = p.segments_scanned.min(o.segments_scanned);
                        p.from = match (p.from.take(), o.from) {
                            (Some(a), Some(b)) => Some(a.max(b)),
                            _ => None,
                        };
                        p.to = match (p.to.take(), o.to) {
                            (Some(a), Some(b)) => Some(a.min(b)),
                            _ => None,
                        };
                    }
                }
                None => {
                    disagree = true;
                    self.partitions.push(o);
                }
            }
        }
        if matched.iter().any(|m| !m) {
            disagree = true;
        }
        if disagree {
            self.complete = false;
            if self.reason.is_none() {
                self.reason = Some("archive partition coverage changed between pages".into());
            }
        }
    }
}

/// Archived history read for analysis, with its completeness notice.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ArchivedHistory {
    pub instances: Vec<ArchivedInstance>,
    pub completeness: ArchiveCompleteness,
}

#[derive(Deserialize)]
struct InstancePageWire {
    #[serde(default)]
    items: Vec<serde_json::Value>,
    #[serde(default)]
    total: i64,
    #[serde(default)]
    archive: Option<ArchiveCompleteness>,
}

/// Page size used when paging `include=archive` (the server's own clamp).
const ARCHIVE_PAGE_SIZE: usize = 500;

/// Collect archived instances from successive `include=archive` pages (`fetch(page)`
/// returns one decoded page), stopping at `limit` archived rows, at the end of the
/// list, or after `max_pages`. Stopping early is reported as truncation
/// (`truncatedBy: "limit"`), never as a complete read.
async fn collect_archived<F, Fut>(
    limit: usize,
    max_pages: usize,
    mut fetch: F,
) -> Result<ArchivedHistory, String>
where
    F: FnMut(usize) -> Fut,
    Fut: std::future::Future<Output = Result<InstancePageWire, String>>,
{
    let mut out = ArchivedHistory::default();
    let mut notice: Option<ArchiveCompleteness> = None;
    let mut seen = 0usize;
    let mut page = 0usize;
    let mut exhausted = false;
    let mut limit_dropped = false;
    let mut undecodable = 0u64;
    // Offset paging reads a live list: a hot instance inserted or removed between
    // requests shifts the window, repeating or skipping rows. Detect it (a changed
    // `total` or a repeated key) and report the read as incomplete.
    let mut first_total: Option<i64> = None;
    let mut shifted = false;
    let mut keys = std::collections::HashSet::new();
    while page < max_pages && out.instances.len() < limit {
        let wire = fetch(page).await?;
        let Some(n) = wire.archive else {
            return Err("server ignored include=archive (no archive notice); \
                        it predates the fused history view"
                .into());
        };
        let unavailable = !n.available;
        match notice.as_mut() {
            None => notice = Some(n),
            Some(acc) => acc.merge(n),
        }
        match first_total {
            None => first_total = Some(wire.total),
            Some(t) if t != wire.total => shifted = true,
            Some(_) => {}
        }
        let count = wire.items.len();
        seen = seen.saturating_add(count);
        for item in wire.items {
            if let Some(k) = item.get("key").and_then(|k| k.as_str()) {
                if !keys.insert(k.to_string()) {
                    // A repeated row is skipped, never counted twice.
                    shifted = true;
                    continue;
                }
            }
            if item.get("archived").is_some_and(|a| !a.is_null()) {
                match serde_json::from_value::<ArchivedInstance>(item) {
                    Ok(inst) if out.instances.len() < limit => out.instances.push(inst),
                    Ok(_) => limit_dropped = true,
                    // Never drop a row silently: an undecodable archived item makes
                    // the read incomplete and is counted as corrupt.
                    Err(_) => undecodable = undecodable.saturating_add(1),
                }
            }
        }
        page += 1;
        if unavailable || count == 0 || i64::try_from(seen).unwrap_or(i64::MAX) >= wire.total {
            exhausted = true;
            break;
        }
    }
    let mut notice = notice.unwrap_or_else(|| ArchiveCompleteness::not_available("no page read"));
    if undecodable > 0 {
        notice.complete = false;
        notice.corrupt_records = notice.corrupt_records.saturating_add(undecodable);
    }
    if shifted {
        notice.complete = false;
        if notice.reason.is_none() {
            notice.reason = Some("instance list changed while paging; rows may be missing".into());
        }
    }
    if (!exhausted || limit_dropped) && notice.available {
        notice.complete = false;
        if !notice.truncated {
            notice.truncated = true;
            notice.truncated_by = Some("limit".into());
        }
    }
    out.completeness = notice;
    Ok(out)
}

/// HTTP client for Nano's public read contract. One-way: it only ever issues GETs
/// against the gateway's `/console/api` surface — never the journal, read DB, or
/// engine internals.
#[derive(Clone)]
pub struct NanoClient {
    base_url: String,
    http: reqwest::Client,
}

impl NanoClient {
    pub fn new(base_url: impl Into<String>) -> Self {
        Self {
            base_url: base_url.into().trim_end_matches('/').to_string(),
            http: nano_tls::reqwest_client(),
        }
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// `GET /console/api/traces?limit=` — recent instance trace summaries.
    pub async fn list_traces(&self, limit: usize) -> Result<Vec<TraceSummary>, String> {
        let url = format!("{}/console/api/traces?limit={}", self.base_url, limit);
        self.get_json(&url).await
    }

    /// `GET /console/api/traces/{key}` — one instance's full canonical trace.
    pub async fn trace(&self, instance_key: &str) -> Result<InstanceTrace, String> {
        let url = format!("{}/console/api/traces/{}", self.base_url, instance_key);
        self.get_json(&url).await
    }

    /// Archived (evicted) history via `GET /console/api/instances?include=archive`
    /// (#2676): the server reads its NDJSON.gz archive segments through its bounded
    /// cold-read path (manifest key/time ranges, `ColdBudget`, deletion tombstones,
    /// `NANOBPMN_HISTORY_COLD_READS`) and attaches the completeness notice, which is
    /// returned verbatim. ProcessOS never reads the archive files itself, so there
    /// is one archive reader and deleted history stays deleted.
    pub async fn archived_history(&self, limit: usize) -> Result<ArchivedHistory, String> {
        let max_pages = limit.div_ceil(ARCHIVE_PAGE_SIZE).saturating_add(8).min(64);
        collect_archived(limit, max_pages, |page| {
            let url = format!(
                "{}/console/api/instances?include=archive&page={page}&pageSize={ARCHIVE_PAGE_SIZE}",
                self.base_url
            );
            async move { self.get_json::<InstancePageWire>(&url).await }
        })
        .await
    }

    /// `GET /console/api/metrics` — live node gauges.
    pub async fn metrics(&self) -> Result<Metrics, String> {
        let url = format!("{}/console/api/metrics", self.base_url);
        self.get_json(&url).await
    }

    /// `GET /v2/topology` — the cluster's brokers, used to discover per-node
    /// console endpoints for a cluster-wide (all-partition) trace union.
    pub async fn topology(&self) -> Result<Topology, String> {
        let url = format!("{}/v2/topology", self.base_url);
        self.get_json(&url).await
    }

    /// POST `path` (relative to the base URL) with a JSON body and decode the JSON
    /// response. Used by the cockpit to drive the control surface (create pilot
    /// instances, search user tasks / variables) over Nano's public v2 REST API.
    pub async fn post_json<T: for<'de> Deserialize<'de>>(
        &self,
        path: &str,
        body: &serde_json::Value,
    ) -> Result<T, String> {
        let url = format!("{}{}", self.base_url, path);
        let res = self
            .http
            .post(&url)
            .json(body)
            .send()
            .await
            .map_err(|e| format!("POST {url}: {e}"))?;
        if !res.status().is_success() {
            return Err(format!("POST {url}: HTTP {}", res.status()));
        }
        res.json::<T>()
            .await
            .map_err(|e| format!("decode {url}: {e}"))
    }

    /// POST `path` expecting a success status with no body of interest (e.g. a
    /// `204` user-task completion). Returns `Ok(())` on any 2xx.
    pub async fn post_no_content(
        &self,
        path: &str,
        body: &serde_json::Value,
    ) -> Result<(), String> {
        let url = format!("{}{}", self.base_url, path);
        let res = self
            .http
            .post(&url)
            .json(body)
            .send()
            .await
            .map_err(|e| format!("POST {url}: {e}"))?;
        if !res.status().is_success() {
            return Err(format!("POST {url}: HTTP {}", res.status()));
        }
        Ok(())
    }

    /// GET `path` (relative to the base URL) and decode the JSON response. Used to
    /// fetch a deployed process definition's BPMN XML for forking an experiment.
    pub async fn get_path<T: for<'de> Deserialize<'de>>(&self, path: &str) -> Result<T, String> {
        let url = format!("{}{}", self.base_url, path);
        self.get_json(&url).await
    }

    /// GET `path` (relative to the base URL) and return the raw response body as a
    /// string (the process-definition XML endpoint returns `text/xml`, not JSON).
    pub async fn get_text(&self, path: &str) -> Result<String, String> {
        let url = format!("{}{}", self.base_url, path);
        let res = self
            .http
            .get(&url)
            .send()
            .await
            .map_err(|e| format!("GET {url}: {e}"))?;
        if !res.status().is_success() {
            return Err(format!("GET {url}: HTTP {}", res.status()));
        }
        res.text().await.map_err(|e| format!("read {url}: {e}"))
    }

    async fn get_json<T: for<'de> Deserialize<'de>>(&self, url: &str) -> Result<T, String> {
        let res = self
            .http
            .get(url)
            .send()
            .await
            .map_err(|e| format!("GET {url}: {e}"))?;
        if !res.status().is_success() {
            return Err(format!("GET {url}: HTTP {}", res.status()));
        }
        res.json::<T>()
            .await
            .map_err(|e| format!("decode {url}: {e}"))
    }

    /// Liveness probe used by the supervisor while waiting for a freshly-spawned
    /// own engine to start serving. `true` iff `GET /v2/topology` returns 2xx.
    pub async fn health_ok(&self) -> bool {
        let url = format!("{}/v2/topology", self.base_url);
        matches!(self.http.get(&url).send().await, Ok(r) if r.status().is_success())
    }

    /// `POST /v2/deployments` (multipart, field `resources`) — deploy a single BPMN
    /// resource. Used by the supervisor to install the pilot process on the own
    /// engine after it boots. Idempotent on the engine side (a byte-identical
    /// redeploy is a no-op), so it is safe to call on every startup.
    pub async fn deploy_bpmn(
        &self,
        filename: &str,
        xml: &str,
    ) -> Result<serde_json::Value, String> {
        let url = format!("{}/v2/deployments", self.base_url);
        let part = reqwest::multipart::Part::text(xml.to_string())
            .file_name(filename.to_string())
            .mime_str("application/xml")
            .map_err(|e| format!("multipart part: {e}"))?;
        let form = reqwest::multipart::Form::new().part("resources", part);
        let res = self
            .http
            .post(&url)
            .multipart(form)
            .send()
            .await
            .map_err(|e| format!("POST {url}: {e}"))?;
        if !res.status().is_success() {
            return Err(format!("POST {url}: HTTP {}", res.status()));
        }
        res.json::<serde_json::Value>()
            .await
            .map_err(|e| format!("decode {url}: {e}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn page(items: serde_json::Value, total: i64, archive: serde_json::Value) -> InstancePageWire {
        serde_json::from_value(serde_json::json!({
            "items": items, "total": total, "page": 0, "pageSize": 500, "archive": archive
        }))
        .unwrap()
    }

    fn hot(key: &str) -> serde_json::Value {
        serde_json::json!({"key": key, "process_id": "p", "version": 1, "state": "Active",
            "start_date_ms": 1, "has_incident": false})
    }

    fn cold(key: &str) -> serde_json::Value {
        serde_json::json!({"key": key, "process_id": "p", "version": 2, "state": "Completed",
            "start_date_ms": 1_704_067_200_000u64, "has_incident": true,
            "archived": {"segment": "history-p1-20240101-0000.ndjson.gz",
                         "archivedAt": "2024-01-02T00:00:00+00:00"}})
    }

    fn complete() -> serde_json::Value {
        serde_json::json!({"complete": true, "available": true, "reason": null,
            "truncated": false, "truncatedBy": null,
            "partitions": [{"partition": 1, "segmentsTotal": 2, "segmentsScanned": 2,
                            "from": "2024-01-01T00:00:00+00:00", "to": "2024-01-02T00:00:00+00:00"}],
            "unavailable": [], "corruptRecords": 0})
    }

    fn rt() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
    }

    fn notice_with(parts: serde_json::Value) -> ArchiveCompleteness {
        let mut v = complete();
        v["partitions"] = parts;
        serde_json::from_value(v).unwrap()
    }

    #[test]
    fn merge_keeps_partitions_only_later_pages_report() {
        let mut a = notice_with(serde_json::json!([{"partition": 1, "segmentsTotal": 2,
            "segmentsScanned": 2, "from": "2024-01-01", "to": "2024-01-02"}]));
        a.merge(notice_with(serde_json::json!([
            {"partition": 1, "segmentsTotal": 2, "segmentsScanned": 2,
             "from": "2024-01-01", "to": "2024-01-02"},
            {"partition": 2, "segmentsTotal": 1, "segmentsScanned": 1,
             "from": "2024-01-01", "to": "2024-01-02"}])));
        assert_eq!(a.partitions.len(), 2);
        assert!(!a.complete);
        assert!(a.reason.is_some());
    }

    #[test]
    fn merge_flags_partitions_missing_from_a_later_page() {
        let mut a = notice_with(serde_json::json!([
            {"partition": 1, "segmentsTotal": 1, "segmentsScanned": 1},
            {"partition": 2, "segmentsTotal": 1, "segmentsScanned": 1}]));
        a.merge(notice_with(serde_json::json!([
            {"partition": 1, "segmentsTotal": 1, "segmentsScanned": 1}])));
        assert_eq!(a.partitions.len(), 2);
        assert!(!a.complete);
    }

    #[test]
    fn merge_takes_the_coverage_every_page_had() {
        let mut a = notice_with(serde_json::json!([{"partition": 1, "segmentsTotal": 2,
            "segmentsScanned": 2, "from": "2024-01-01", "to": "2024-01-05"}]));
        a.merge(notice_with(
            serde_json::json!([{"partition": 1, "segmentsTotal": 3,
            "segmentsScanned": 1, "from": "2024-01-02", "to": null}]),
        ));
        let p = &a.partitions[0];
        assert_eq!((p.segments_total, p.segments_scanned), (3, 1));
        assert_eq!(p.from.as_deref(), Some("2024-01-02"));
        assert_eq!(p.to, None);
        assert!(a.complete, "same partition set is not a disagreement");
    }

    #[test]
    fn archived_history_keeps_only_archived_rows_and_the_server_notice() {
        let pages = [page(
            serde_json::json!([hot("9"), cold("5"), hot("3"), cold("1")]),
            4,
            complete(),
        )];
        let got = rt()
            .block_on(collect_archived(100, 4, |i| {
                let p = pages.get(i).map(|p| InstancePageWire {
                    items: p.items.clone(),
                    total: p.total,
                    archive: p.archive.clone(),
                });
                async move { p.ok_or_else(|| "no page".to_string()) }
            }))
            .unwrap();
        let keys: Vec<_> = got.instances.iter().map(|i| i.key.as_str()).collect();
        assert_eq!(keys, ["5", "1"]);
        assert!(got.completeness.complete);
        assert_eq!(got.completeness.partitions[0].segments_scanned, 2);
        assert_eq!(
            got.instances[0].archived.segment,
            "history-p1-20240101-0000.ndjson.gz"
        );
    }

    #[test]
    fn a_total_change_between_pages_is_reported_incomplete() {
        let got = rt()
            .block_on(collect_archived(100, 4, |i| async move {
                Ok(match i {
                    0 => page(serde_json::json!([cold("5")]), 2, complete()),
                    _ => page(serde_json::json!([cold("4")]), 1, complete()),
                })
            }))
            .unwrap();
        assert!(!got.completeness.complete);
        assert!(got.completeness.reason.is_some());
    }

    #[test]
    fn a_row_repeated_by_an_insert_between_pages_is_deduplicated_and_incomplete() {
        let got = rt()
            .block_on(collect_archived(100, 4, |i| async move {
                Ok(match i {
                    0 => page(serde_json::json!([cold("5"), cold("4")]), 3, complete()),
                    _ => page(serde_json::json!([cold("4")]), 3, complete()),
                })
            }))
            .unwrap();
        let keys: Vec<_> = got.instances.iter().map(|i| i.key.as_str()).collect();
        assert_eq!(keys, ["5", "4"]);
        assert!(!got.completeness.complete);
    }

    #[test]
    fn stopping_before_the_end_of_the_list_is_reported_as_truncated() {
        let got = rt()
            .block_on(collect_archived(1, 4, |_| async {
                Ok(page(
                    serde_json::json!([cold("5"), cold("4")]),
                    1000,
                    complete(),
                ))
            }))
            .unwrap();
        assert_eq!(got.instances.len(), 1);
        assert!(
            !got.completeness.complete,
            "a partial read is never complete"
        );
        assert!(got.completeness.truncated);
        assert_eq!(got.completeness.truncated_by.as_deref(), Some("limit"));
    }

    #[test]
    fn rows_dropped_by_the_limit_on_the_last_page_are_reported_as_truncated() {
        let got = rt()
            .block_on(collect_archived(1, 4, |_| async {
                Ok(page(
                    serde_json::json!([cold("5"), cold("4")]),
                    2,
                    complete(),
                ))
            }))
            .unwrap();
        assert_eq!(got.instances.len(), 1);
        assert!(!got.completeness.complete);
        assert!(got.completeness.truncated);
        assert_eq!(got.completeness.truncated_by.as_deref(), Some("limit"));
    }

    #[test]
    fn an_undecodable_archived_row_makes_the_read_incomplete() {
        let mut bad = cold("7");
        bad["state"] = serde_json::json!(42);
        let got = rt()
            .block_on(collect_archived(100, 4, move |_| {
                let items = serde_json::json!([cold("5"), bad.clone()]);
                async move { Ok(page(items, 2, complete())) }
            }))
            .unwrap();
        assert_eq!(got.instances.len(), 1);
        assert!(!got.completeness.complete);
        assert_eq!(got.completeness.corrupt_records, 1);
    }

    #[test]
    fn a_degraded_later_page_makes_the_whole_read_incomplete() {
        let got = rt()
            .block_on(collect_archived(100, 4, |i| async move {
                let notice = if i == 0 {
                    complete()
                } else {
                    serde_json::json!({"complete": false, "available": true,
                        "truncated": true, "truncatedBy": "timeout",
                        "unavailable": [{"file": "manifest-p2.ndjson", "reason": "io"}],
                        "corruptRecords": 3})
                };
                Ok(page(
                    serde_json::json!([cold(&format!("{}", 10 - i))]),
                    2,
                    notice,
                ))
            }))
            .unwrap();
        assert_eq!(got.instances.len(), 2);
        let c = &got.completeness;
        assert!(!c.complete);
        assert_eq!(c.truncated_by.as_deref(), Some("timeout"));
        assert_eq!(c.unavailable.len(), 1);
        assert_eq!(c.corrupt_records, 3);
    }

    #[test]
    fn an_unavailable_archive_is_passed_through_not_treated_as_empty() {
        let got = rt()
            .block_on(collect_archived(100, 4, |_| async {
                Ok(page(
                    serde_json::json!([hot("1")]),
                    1000,
                    serde_json::json!({"complete": false, "available": false,
                        "reason": "archive reads are disabled"}),
                ))
            }))
            .unwrap();
        assert!(got.instances.is_empty());
        assert!(!got.completeness.available);
        assert_eq!(
            got.completeness.reason.as_deref(),
            Some("archive reads are disabled")
        );
        // Not relabelled as a "limit" truncation: the server's reason stands.
        assert!(!got.completeness.truncated);
    }

    #[test]
    fn a_server_without_the_fused_view_is_an_error() {
        let err = rt()
            .block_on(collect_archived(100, 4, |_| async {
                Ok(InstancePageWire {
                    items: vec![],
                    total: 0,
                    archive: None,
                })
            }))
            .unwrap_err();
        assert!(err.contains("include=archive"), "{err}");
    }

    // CodeQL rust/request-forgery (nanobpm/nano-bpm#2679): an engine key spliced
    // into a request path must be a plain numeric key, never a path fragment.
    #[test]
    fn engine_key_segment_accepts_only_numeric_keys() {
        assert_eq!(
            super::engine_key_segment("2251799813685249"),
            Ok("2251799813685249")
        );
        for bad in [
            "",
            "../admin",
            "1/../../x",
            "1?x=y",
            "1#f",
            "a",
            " 1",
            "1@evil",
        ] {
            assert!(
                super::engine_key_segment(bad).is_err(),
                "{bad:?} must be rejected"
            );
        }
    }

    #[test]
    fn instance_trace_roundtrips_with_domain_signals_and_outcome_truth() {
        let json = serde_json::json!({
            "instanceKey": "i1",
            "processId": "p",
            "outcome": "completed",
            "startedAt": 0,
            "domainSignals": [{
                "ns": "nano-workforce/blackboard",
                "kind": "claim",
                "role": "claim",
                "scope": { "instance": "i1", "actor": "author_task", "wave": 2 },
                "dedupeKey": "k1",
                "provenance": "measured"
            }],
            "outcomeTruth": { "status": "merged", "roundsToConverge": 3, "reworkEvents": 1 }
        });
        let t: InstanceTrace = serde_json::from_value(json).unwrap();
        assert_eq!(t.domain_signals.len(), 1);
        let s = &t.domain_signals[0];
        assert_eq!(s.role, Role::Claim);
        assert_eq!(s.scope.actor.as_deref(), Some("author_task"));
        // A generic extra scope dim is preserved verbatim, not dropped.
        assert_eq!(s.scope.extra.get("wave"), Some(&serde_json::json!(2)));
        assert!(s.is_measured());
        assert_eq!(
            t.outcome_truth.as_ref().unwrap().rounds_to_converge,
            Some(3)
        );
    }

    #[test]
    fn instance_trace_without_the_slot_is_absent_safe() {
        let json = serde_json::json!({
            "instanceKey": "i1", "processId": "p", "outcome": "active", "startedAt": 0
        });
        let t: InstanceTrace = serde_json::from_value(json).unwrap();
        assert!(t.domain_signals.is_empty());
        assert!(t.outcome_truth.is_none());
    }

    #[test]
    fn unknown_app_role_deserializes_to_note() {
        let s: DomainSignal =
            serde_json::from_value(serde_json::json!({ "role": "some-app-specific-role" }))
                .unwrap();
        assert_eq!(s.role, Role::Note);
    }

    #[test]
    fn provenance_marks_agent_origin_as_unmeasured() {
        let measured: DomainSignal = serde_json::from_value(serde_json::json!({})).unwrap();
        assert!(measured.is_measured());
        for p in ["agent-retro", "hypothesis", "PRIOR", "agent"] {
            let s: DomainSignal =
                serde_json::from_value(serde_json::json!({ "provenance": p })).unwrap();
            assert!(!s.is_measured(), "{p} should be a prior");
        }
    }
}
