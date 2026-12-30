//! Tier-A execution-trace projection (process-optimization design doc §3).
//!
//! A [`TraceStore`] consumes the engine's event stream — the *same* ordered
//! `Arc<Vec<Event>>` batches the read-model exporter already processes — and
//! folds the flat events into per-instance, per-element traces. This is the
//! "observe" leg of the optimization loop: a faithful record a human, an LLM and
//! a static analyzer can all read.
//!
//! Design notes:
//! - **In-memory and bounded.** T1 is observability / demo / debug, so the store
//!   keeps the most-recent `capacity` instances (a ring) rather than persisting
//!   every trace. Configure with `NANOBPMN_TRACE_CAPACITY` (default 2000).
//! - **Timing is ingestion time.** The engine does not stamp a wall clock onto
//!   most events (its clock is *injected* — the determinism property), so the
//!   projection stamps each exporter batch with the server's observation time.
//!   That is exact enough for job lifetime because the transitions
//!   (`JobCreated` → `JobCompleted`) occur in *separate* commands at genuinely
//!   different instants. Bit-exact engine-clock timing is a Tier-B (recorded-input
//!   replay) concern, not T1.
//! - **Activation is not observed (yet).** Job *activation* locks are ephemeral:
//!   `Journal::activate_jobs` applies the lock in-engine but does **not** journal
//!   or export a `JobActivated` event (a crashed lease simply re-activates on
//!   restart). So `activatedAt` / `worker` / `queueMs` / `serviceMs` stay `null`
//!   on this projection; the reliably-available signal is `waitMs`
//!   (`createdAt` → `completedAt`, the job's total parked + service time). The
//!   queue-vs-service split (design doc §3 / Fig 2) needs a dedicated
//!   activation-side trace hook and is the immediate next increment — left out of
//!   T1 because it touches the high-frequency activation path. The `JobActivated`
//!   fold below is kept so the split lights up for free once activation is
//!   exported.
//! - **No hot-path cost.** Ingestion runs on the exporter thread, already off the
//!   command-commit/ack path. The default (no-`console`) build never compiles this
//!   module.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Mutex;

use nanobpmn_engine_core::{Event, Value};
use serde::Serialize;

mod sink;
use sink::TraceSink;

const DEFAULT_CAPACITY: usize = 2000;

/// Default per-instance/per-incident cap on a captured variable snapshot,
/// measured as the serialized JSON byte length. A snapshot larger than this is
/// dropped (only its size is reported) so the bounded in-memory store can never
/// be ballooned by a single large payload. Override with
/// `NANOBPMN_TRACE_VARIABLES_MAX_BYTES`.
const DEFAULT_VARS_MAX_BYTES: usize = 16 * 1024;

/// Default per-instance cap on the recorded-input stimulus log.
const DEFAULT_STIMULI_MAX: usize = 1024;

/// Parses a truthy environment flag (`1`/`true`/`yes`/`on`, case-insensitive).
fn env_flag(name: &str) -> bool {
    std::env::var(name)
        .ok()
        .map(|v| {
            matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(false)
}

/// A captured variable map (instance creation inputs, or the state at an
/// incident). Kept only when variable capture is enabled. When the serialized
/// map exceeds the configured byte cap, `values` is dropped and `truncated` is
/// set — the consumer still learns the snapshot existed and how big it was,
/// without the store paying to retain it.
#[derive(Clone)]
struct VarSnapshot {
    values: Option<serde_json::Value>,
    bytes: usize,
    truncated: bool,
}

impl VarSnapshot {
    fn dto(&self) -> VariablesDto {
        VariablesDto {
            truncated: self.truncated,
            bytes: self.bytes,
            values: self.values.clone(),
        }
    }
}

/// Serializes a variable map to JSON and either retains it (within the cap) or
/// records only its size (over the cap). Never panics on a non-serializable map
/// — `serde_json` cannot fail for a `BTreeMap<String, Value>`.
fn snapshot_vars(vars: &BTreeMap<String, Value>, max_bytes: usize) -> VarSnapshot {
    // Render natural JSON (e.g. `5`, not `{"Int":5}`) to match the console's
    // existing variable wire shape — the engine `Value` enum serializes
    // externally-tagged, which is not what consumers expect.
    let value = serde_json::Value::Object(
        vars.iter()
            .map(|(k, v)| (k.clone(), nanobpmn_read_model::value_to_json(v)))
            .collect(),
    );
    let bytes = serde_json::to_vec(&value).map(|v| v.len()).unwrap_or(0);
    if bytes > max_bytes {
        VarSnapshot {
            values: None,
            bytes,
            truncated: true,
        }
    } else {
        VarSnapshot {
            values: Some(value),
            bytes,
            truncated: false,
        }
    }
}

/// A bounded, in-memory projection of recent process-instance execution traces.
pub struct TraceStore {
    inner: Mutex<Inner>,
}

struct Inner {
    capacity: usize,
    /// When true, fold instance creation variables and an incident-time variable
    /// snapshot onto the trace (see `NANOBPMN_TRACE_VARIABLES`). Off by default:
    /// variable payloads can be large (the engine has a spill path for exactly
    /// this) and are a privacy surface once exported / shipped to an LLM.
    capture_vars: bool,
    /// When true, fold an ordered per-instance *recorded-input* log — the external
    /// stimuli the engine consumed (job / user-task outputs, message variables,
    /// timer fires, set-variables deltas) — so a historical instance can be
    /// replayed against a candidate model (the optimization plane, T2). See
    /// `NANOBPMN_TRACE_STIMULI`. Same footprint/privacy caveats as `capture_vars`.
    capture_stimuli: bool,
    /// Byte cap applied to each captured variable snapshot.
    vars_max_bytes: usize,
    /// Per-instance cap on the number of recorded stimuli (a long-running instance
    /// could otherwise grow without bound). Beyond it the log stops appending and
    /// is flagged truncated.
    stimuli_max: usize,
    /// Trace per instance key.
    instances: BTreeMap<u64, InstanceTrace>,
    /// Instance keys in insertion order (oldest at the front) for ring eviction.
    order: VecDeque<u64>,
    /// Latest deployed version per process id (best-effort; an instance's exact
    /// definition version is not carried on `ProcessInstanceCreated`).
    versions: BTreeMap<String, i32>,
    /// Activations observed before their `JobCreated` was folded. Job activation
    /// is not journaled/exported (see module docs), so it is fed directly from the
    /// activation chokepoint via [`TraceStore::record_activations`]; because the
    /// exporter is async, a fast worker can activate before the create batch
    /// projects. Buffered here (keyed by job key) and drained on fold.
    pending_acts: BTreeMap<u64, PendingAct>,
    /// Optional durability sink (`NANOBPMN_TRACE_FILE`). When present, a finished
    /// instance is appended to the file as one NDJSON line and dropped from the
    /// ring (keeping at most `sink.tail()` recently-finished ones), so memory is
    /// bounded by the active set even with recorded-input capture on.
    sink: Option<TraceSink>,
    /// Keys of recently-finished instances kept in the ring for the console after
    /// being written to the sink (bounded by `sink.tail()`). Empty when no sink is
    /// configured or its tail is zero.
    finished_tail: VecDeque<u64>,
    /// Staged signal recipient outputs (#3611), per subscription: the
    /// broadcast (`signal_key`) generation and its token chunks by `seq`.
    /// The engine applies them only on `SignalOutputCommitted`, so the trace
    /// folds them then, through [`Inner::apply`], exactly as the unbounded
    /// delivery's events. Keyed by `seq`, so an overlapping replay of a
    /// chunk is idempotent, and stale generations are ignored (see
    /// [`StagedSignal`]). Chunks are buffered only for retained traces with
    /// variable capture on; entries are dropped with their instance's trace.
    staged_signal: BTreeMap<u64, StagedSignal>,
    /// The absolute, 1-based partition journal position of the event being
    /// folded (see [`TraceStore::ingest_at`]).
    /// A replayed event carries the position it had the first time, so
    /// staged-output freshness is decided by it (#3611).
    position: u64,
    /// Per-partition journal cursor (the high-water mark of folded
    /// positions). Positions are partition-local, so every partition's
    /// exporter fences its own replays only: a single shared cursor would
    /// discard another partition's fresh positions as replays (#3611).
    cursors: BTreeMap<u64, u64>,
}

/// Re-joins the consecutive same-instance `VariablesUpdated` records a staged
/// output was split into (#3611): staging flattens one output merge into
/// per-variable records, and folding them one by one would log a separate
/// `variablesSet` stimulus per variable where the unbounded delivery records
/// one delta. Merging consecutive deltas in order is state-equivalent.
fn coalesce_variable_updates(records: Vec<Event>) -> Vec<Event> {
    let mut out: Vec<Event> = Vec::with_capacity(records.len());
    for record in records {
        if let Event::VariablesUpdated {
            instance_key,
            variables,
        } = &record
            && let Some(Event::VariablesUpdated {
                instance_key: last_key,
                variables: last,
            }) = out.last_mut()
            && last_key == instance_key
        {
            last.extend(variables.iter().map(|(k, v)| (k.clone(), v.clone())));
            continue;
        }
        out.push(record);
    }
    out
}

/// One subscription's staged signal output generation (#3611).
///
/// `signal_key`s are NOT ordered across broadcasts (a broadcast carries the
/// key of whichever partition minted it first), so freshness is decided by
/// the recipient-local journal position, exactly as the read model's
/// `staged_signal_generation` does: a stage, clear or commit folds only when
/// its position is STRICTLY greater than the last one folded for the
/// subscription. A replayed record therefore never clears the live buffer,
/// replaces a newer generation, or re-applies a committed output, however
/// many generations ago it was (no bounded identity cache to fall out of).
/// A `SignalOutputStagingCleared` only drops the current attempt's chunks:
/// the engine may restart staging under the same key, and those chunks and
/// their commit still apply. The entry is dropped with its instance's trace.
struct StagedSignal {
    instance_key: u64,
    signal_key: u64,
    chunks: BTreeMap<u64, Vec<nanobpmn_engine_core::staged_output::StagedToken>>,
    /// A chunk was not buffered (capture off, or the trace not retained):
    /// the commit cannot reconstruct the output.
    incomplete: bool,
    /// The current generation committed.
    finished: bool,
    /// The current attempt was cleared and no chunk restaged since: a commit
    /// now cannot be reconstructed (e.g. a replayed clear after a restart).
    cleared: bool,
    /// Journal position of the last stage, clear or commit folded.
    position: u64,
}

impl StagedSignal {
    fn new(instance_key: u64, signal_key: u64) -> Self {
        StagedSignal {
            instance_key,
            signal_key,
            chunks: BTreeMap::new(),
            incomplete: false,
            finished: false,
            cleared: false,
            position: 0,
        }
    }

    /// Advances the replay fence to `position`; false when the record at
    /// `position` was already folded (a replay), so it must be ignored.
    fn advance(&mut self, position: u64) -> bool {
        if position <= self.position {
            return false;
        }
        self.position = position;
        true
    }

    /// The buffered tokens when every chunk `0..n` is present.
    fn tokens(&self) -> Option<Vec<nanobpmn_engine_core::staged_output::StagedToken>> {
        if self.incomplete || self.cleared {
            return None;
        }
        let mut out = Vec::new();
        for (expected, (seq, chunk)) in (0u64..).zip(&self.chunks) {
            if *seq != expected {
                return None;
            }
            out.extend(chunk.iter().cloned());
        }
        Some(out)
    }

    fn finish(&mut self) {
        self.chunks.clear();
        self.finished = true;
    }
}

/// A job activation seen before its `JobCreated` reached the projection.
struct PendingAct {
    worker: String,
    activated_at: u64,
    attempts: u32,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Outcome {
    Active,
    Completed,
    Terminated,
}

impl Outcome {
    fn as_str(self) -> &'static str {
        match self {
            Outcome::Active => "active",
            Outcome::Completed => "completed",
            Outcome::Terminated => "terminated",
        }
    }
}

#[derive(Clone)]
struct InstanceTrace {
    instance_key: u64,
    process_id: String,
    version: Option<i32>,
    business_id: Option<String>,
    tags: Vec<String>,
    started_at: u64,
    ended_at: Option<u64>,
    /// Last time any event touched this instance (used to bound open spans).
    last_at: u64,
    outcome: Outcome,
    elements: Vec<ElementTrace>,
    by_eik: BTreeMap<u64, usize>,
    by_job: BTreeMap<u64, usize>,
    incidents: Vec<IncidentRec>,
    path: Vec<String>,
    /// The instance's creation inputs (`ProcessInstanceCreated.variables`), kept
    /// only when variable capture is enabled. This is the signal the optimization plane's T2
    /// replay needs (the original inputs, not the current merged state).
    creation_variables: Option<VarSnapshot>,
    /// Running merged instance variables, maintained only while capture is on so
    /// an incident can snapshot the state the failing expression saw. Not
    /// serialized directly — only sampled into `IncidentRec::variables`.
    current_variables: Option<BTreeMap<String, Value>>,
    /// The instance's terminal ROOT variable state (#1739), snapshotted from
    /// `current_variables` when the instance ends (capture on only). This is
    /// what a replay's terminal output is compared against — separately from
    /// the stimulus inputs, which are not a faithful fold of root state (a
    /// boundary message's payload is local to the boundary unless propagated).
    terminal_variables: Option<VarSnapshot>,
    /// Ordered recorded-input log (Tier 2), kept only when stimulus capture is on.
    /// Each entry is one external stimulus the instance consumed; replaying the
    /// creation inputs then these deltas in order reproduces the run's inputs.
    stimuli: Option<Vec<Stimulus>>,
    /// Index of the stimulus awaiting its output `VariablesUpdated` (a completion
    /// event is immediately followed by its variable merge, if any). Bounded to
    /// the immediate aftermath: cleared once the token advances past the element.
    pending_stimulus: Option<usize>,
    /// Set once the per-instance stimulus cap is hit.
    stimuli_truncated: bool,
}

/// One external stimulus consumed by an instance, in observed order.
#[derive(Clone)]
struct Stimulus {
    seq: u32,
    at: u64,
    /// `jobCompleted` | `userTaskCompleted` | `message` | `timer` | `variablesSet`.
    kind: &'static str,
    /// Job type (for `jobCompleted`) or element id (messages / timers); `None`
    /// where the projection cannot attribute one (e.g. a bare `variablesSet`).
    reference: Option<String>,
    /// The variable delta this stimulus carried into the instance (the worker
    /// output / message payload). `None` for a payload-less stimulus (e.g. a
    /// timer fire, or a completion with no output).
    variables: Option<VarSnapshot>,
}

#[derive(Clone)]
struct ElementTrace {
    element_id: String,
    element_instance_key: u64,
    scope: u64,
    entered_at: u64,
    exited_at: Option<u64>,
    incidents: u32,
    job: Option<JobTrace>,
}

#[derive(Clone)]
struct JobTrace {
    job_key: u64,
    job_type: String,
    worker: Option<String>,
    created_at: u64,
    activated_at: Option<u64>,
    completed_at: Option<u64>,
    attempts: u32,
    failures: u32,
}

#[derive(Clone)]
struct IncidentRec {
    element_id: String,
    element_instance_key: u64,
    kind: String,
    reason: String,
    raised_at: u64,
    resolved_at: Option<u64>,
    /// The instance variables visible when the incident was raised — what a FEEL
    /// expression that threw was evaluated against. `None` unless capture is on.
    variables: Option<VarSnapshot>,
}

impl TraceStore {
    pub fn new(capacity: usize) -> Self {
        Self::build(
            capacity,
            false,
            false,
            DEFAULT_VARS_MAX_BYTES,
            DEFAULT_STIMULI_MAX,
        )
    }

    /// Like [`new`], but with variable capture enabled and a snapshot byte cap.
    /// Used where the caller explicitly opts into capturing variables.
    pub fn with_variables(capacity: usize, vars_max_bytes: usize) -> Self {
        Self::build(
            capacity,
            true,
            false,
            vars_max_bytes.max(1),
            DEFAULT_STIMULI_MAX,
        )
    }

    /// Like [`new`], but with both variable capture and the recorded-input
    /// stimulus log (Tier 2) enabled. Used in tests / explicit opt-in.
    pub fn with_capture(capacity: usize, vars_max_bytes: usize, stimuli_max: usize) -> Self {
        Self::build(
            capacity,
            true,
            true,
            vars_max_bytes.max(1),
            stimuli_max.max(1),
        )
    }

    /// Test-only: a store with capture on and an explicit NDJSON durability sink.
    #[cfg(test)]
    fn with_sink(capacity: usize, cfg: sink::SinkConfig) -> Self {
        Self::build_with_sink(
            capacity,
            true,
            true,
            DEFAULT_VARS_MAX_BYTES,
            DEFAULT_STIMULI_MAX,
            Some(TraceSink::spawn(cfg)),
        )
    }

    fn build(
        capacity: usize,
        capture_vars: bool,
        capture_stimuli: bool,
        vars_max_bytes: usize,
        stimuli_max: usize,
    ) -> Self {
        Self::build_with_sink(
            capacity,
            capture_vars,
            capture_stimuli,
            vars_max_bytes,
            stimuli_max,
            None,
        )
    }

    fn build_with_sink(
        capacity: usize,
        capture_vars: bool,
        capture_stimuli: bool,
        vars_max_bytes: usize,
        stimuli_max: usize,
        sink: Option<TraceSink>,
    ) -> Self {
        Self {
            inner: Mutex::new(Inner {
                capacity: capacity.max(1),
                capture_vars,
                capture_stimuli,
                vars_max_bytes,
                stimuli_max: stimuli_max.max(1),
                instances: BTreeMap::new(),
                order: VecDeque::new(),
                versions: BTreeMap::new(),
                pending_acts: BTreeMap::new(),
                sink,
                finished_tail: VecDeque::new(),
                staged_signal: BTreeMap::new(),
                position: 0,
                cursors: BTreeMap::new(),
            }),
        }
    }

    /// Builds a store sized from `NANOBPMN_TRACE_CAPACITY` (default 2000).
    /// Variable capture is opt-in via `NANOBPMN_TRACE_VARIABLES` (truthy), with
    /// the per-snapshot byte cap from `NANOBPMN_TRACE_VARIABLES_MAX_BYTES`
    /// (default 16384). The Tier-2 recorded-input log is opt-in via
    /// `NANOBPMN_TRACE_STIMULI` (truthy), capped per instance by
    /// `NANOBPMN_TRACE_STIMULI_MAX` (default 1024); enabling it implies variable
    /// capture so the replay has both its creation inputs and its deltas.
    ///
    /// Durability is opt-in via `NANOBPMN_TRACE_FILE=<path>`: when set, each
    /// finished instance is appended to the file as one NDJSON line and dropped
    /// from the ring, so history survives restart and memory stays bounded by the
    /// active set even with capture on (issue #1343). See [`sink`] for the full
    /// `NANOBPMN_TRACE_FILE_*` set.
    pub fn from_env() -> Self {
        let cap = std::env::var("NANOBPMN_TRACE_CAPACITY")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|n| *n > 0)
            .unwrap_or(DEFAULT_CAPACITY);
        let capture_stimuli = env_flag("NANOBPMN_TRACE_STIMULI");
        // Stimulus capture needs creation inputs to be a complete replay record,
        // so it implies variable capture.
        let capture_vars = capture_stimuli || env_flag("NANOBPMN_TRACE_VARIABLES");
        let vars_max_bytes = std::env::var("NANOBPMN_TRACE_VARIABLES_MAX_BYTES")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|n| *n > 0)
            .unwrap_or(DEFAULT_VARS_MAX_BYTES);
        let stimuli_max = std::env::var("NANOBPMN_TRACE_STIMULI_MAX")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .filter(|n| *n > 0)
            .unwrap_or(DEFAULT_STIMULI_MAX);
        Self::build_with_sink(
            cap,
            capture_vars,
            capture_stimuli,
            vars_max_bytes,
            stimuli_max,
            TraceSink::from_env(),
        )
    }

    /// Folds one exporter batch into the trace store, continuing the journal
    /// position from the previous batch of partition 0. `now` is the server's
    /// observation time for this batch (ms since the Unix epoch).
    pub fn ingest(&self, events: &[&Event], now: u64) {
        self.ingest_on(0, events, now);
    }

    /// Folds one unstamped exporter batch of `partition`, continuing that
    /// partition's journal cursor.
    pub fn ingest_on(&self, partition: u64, events: &[&Event], now: u64) {
        // Read the cursor and fold under ONE lock acquisition: releasing it
        // between the two lets a concurrent exporter's `ingest_at` move the
        // cursor, so this batch would reset it from a stale base and fresh
        // staged output would be fenced as a replay (#3611).
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let base = inner.cursors.get(&partition).copied().unwrap_or(0);
        inner.fold_from(partition, events, base, now);
    }

    /// Folds one exporter batch of `partition` whose first event sits at
    /// absolute, 1-based position `base + 1` of that partition's journal (the
    /// exporter batch's stamped position), so a replayed event carries the
    /// position it had the first time and its staged signal output is fenced
    /// by it (#3611). Cursors are per partition: positions of different
    /// partitions never fence each other.
    pub fn ingest_at(&self, partition: u64, events: &[&Event], base: u64, now: u64) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.fold_from(partition, events, base, now);
    }

    /// Records a batch of job activations — `(instance_key, job_key)` pairs all
    /// locked to `worker` at observation time `now`. Activation locks are
    /// ephemeral (never journaled/exported), so this is fed straight from the
    /// activation chokepoint; it is what lets `queueMs` / `serviceMs` / `worker`
    /// / `attempts` populate. Tolerant of the exporter race: an activation seen
    /// before its `JobCreated` is buffered and applied on fold.
    pub fn record_activations(&self, acts: &[(u64, u64)], worker: &str, now: u64) {
        if acts.is_empty() {
            return;
        }
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        for &(instance_key, job_key) in acts {
            inner.record_activation(instance_key, job_key, worker, now);
        }
    }

    /// Recent instance summaries, most-recent first, capped at `limit`.
    pub fn list(&self, limit: usize) -> Vec<TraceSummaryDto> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner
            .order
            .iter()
            .rev()
            .filter_map(|k| inner.instances.get(k))
            .take(limit)
            .map(InstanceTrace::summary)
            .collect()
    }

    /// The full trace for one instance (design doc §3 shape).
    pub fn get(&self, instance_key: u64) -> Option<InstanceTraceDto> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.instances.get(&instance_key).map(InstanceTrace::dto)
    }

    /// Durability-sink counters `(written, dropped, errors)` when
    /// `NANOBPMN_TRACE_FILE` is configured, else `None`. `written` counts traces
    /// whose bytes survived a successful flush to the OS; `dropped` counts
    /// finished traces discarded because the bounded writer budget was full
    /// (back-pressure is never applied to the engine); `errors` counts traces
    /// lost to a write/flush failure (e.g. a full disk) after reaching the
    /// writer, **plus** each failed rotation/reopen or pre-rotation repair —
    /// an operation failure that loses no trace — so the counter stays
    /// monotonic for alerting. Useful for a metric/log.
    pub fn sink_stats(&self) -> Option<(u64, u64, u64)> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner
            .sink
            .as_ref()
            .map(|s| (s.written(), s.dropped(), s.errors()))
    }

    /// The instance trace as an OTLP/JSON trace document (resource → scope →
    /// spans): one root span for the instance, a child span per element instance,
    /// and a grandchild span per job. Ingestible by an OpenTelemetry collector.
    pub fn otel(&self, instance_key: u64) -> Option<serde_json::Value> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.instances.get(&instance_key).map(InstanceTrace::otel)
    }

    /// The current capture configuration and in-memory ring state.
    pub fn config(&self) -> TraceConfigDto {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.config()
    }

    /// Toggles variable / stimulus capture at runtime. Omitted (`None`) fields
    /// are left unchanged. Enforces the same implication as [`from_env`]:
    /// stimulus capture requires variable capture (a complete replay record),
    /// and clearing variable capture also clears stimulus capture. Returns the
    /// resulting configuration. Node-local and not persisted — a restart resets
    /// capture to the `NANOBPMN_TRACE_*` env defaults.
    pub fn set_capture(&self, variables: Option<bool>, stimuli: Option<bool>) -> TraceConfigDto {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mut vars = variables.unwrap_or(inner.capture_vars);
        let mut stim = stimuli.unwrap_or(inner.capture_stimuli);
        // Enabling the dependent (stimuli) implies the base (variables)...
        if stim {
            vars = true;
        }
        // ...but an explicit request to disable the base dominates: clearing
        // variable capture also clears stimulus capture (the documented rule).
        // This resolves a contradictory request — `{variables:false,
        // stimuli:true}` — deterministically to both-off rather than a
        // surprising both-on-then-off state.
        if variables == Some(false) {
            vars = false;
        }
        // Final invariant repair for any residual carried-over combination so
        // `stimuli ⇒ variables` always holds.
        if !vars {
            stim = false;
            // #3611: buffered staged outputs are only kept for capture;
            // drop them, marking each commit's output unavailable.
            for staged in inner.staged_signal.values_mut() {
                if !staged.finished {
                    staged.chunks.clear();
                    staged.incomplete = true;
                }
            }
        }
        inner.capture_vars = vars;
        inner.capture_stimuli = stim;
        inner.config()
    }
}

impl Inner {
    /// Folds `events` as journal positions `base + 1 ..`, under the caller's
    /// lock, so cursor and fold can never interleave with another batch.
    /// Positions at or below the high-water mark were already folded and are
    /// skipped, and the cursor ends at the high-water mark: a replay that
    /// overlaps already ingested positions never rewinds it, so a later
    /// `ingest` cannot reuse an old position.
    fn fold_from(&mut self, partition: u64, events: &[&Event], base: u64, now: u64) {
        let high_water = self.cursors.get(&partition).copied().unwrap_or(0);
        self.position = base;
        for ev in events {
            self.position = self.position.saturating_add(1);
            // Fence EVERY already-folded position, not only staged records:
            // re-applying an ordinary event (e.g. `ProcessInstanceCreated`)
            // while its staged output stays fenced would rewind the trace
            // to pre-commit state (#3611).
            if self.position <= high_water {
                continue;
            }
            self.apply(ev, now);
        }
        self.cursors
            .insert(partition, self.position.max(high_water));
    }

    fn config(&self) -> TraceConfigDto {
        // Saturating conversions: the OpenAPI model is signed `int32`/`int64`,
        // so clamp to the signed max to avoid both truncation and a panic on
        // the DTO → generated-model round-trip. These counts are tiny in
        // practice (ring capacity, live instance count), so clamping is inert.
        let i32_max = i32::MAX as usize;
        let i64_max = i64::MAX as usize;
        TraceConfigDto {
            capture_variables: self.capture_vars,
            capture_stimuli: self.capture_stimuli,
            capacity: self.capacity.min(i32_max) as u32,
            vars_max_bytes: self.vars_max_bytes.min(i64_max) as u64,
            stimuli_max: self.stimuli_max.min(i32_max) as u32,
            traced_instances: self.instances.len().min(i32_max) as u32,
        }
    }

    fn apply(&mut self, ev: &Event, now: u64) {
        match ev {
            // #3611: a staged signal output is invisible until its commit.
            Event::SignalOutputStaged {
                instance_key,
                subscription_key,
                signal_key,
                seq,
                tokens,
                ..
            } => {
                // Buffer only what a commit can publish: a retained trace
                // with variable capture on. Anything else marks the output
                // unavailable, so it never costs memory outside the ring.
                if !self.instances.contains_key(instance_key) {
                    // No trace to publish into (never retained, or evicted).
                    self.staged_signal.remove(subscription_key);
                    return;
                }
                let retain = self.capture_vars;
                let position = self.position;
                let entry = self
                    .staged_signal
                    .entry(*subscription_key)
                    .or_insert_with(|| StagedSignal::new(*instance_key, *signal_key));
                if !entry.advance(position) {
                    return;
                }
                // A fresh chunk of another generation replaces the current
                // one, as the engine's applier does (keeping the fence).
                if entry.signal_key != *signal_key || entry.finished {
                    *entry = StagedSignal::new(*instance_key, *signal_key);
                    entry.position = position;
                }
                entry.cleared = false;
                if retain && !entry.incomplete {
                    entry.chunks.entry(*seq).or_insert_with(|| tokens.clone());
                } else {
                    entry.chunks.clear();
                    entry.incomplete = true;
                }
            }
            Event::SignalOutputStagingCleared {
                subscription_key,
                signal_key,
                ..
            } => {
                let position = self.position;
                if let Some(entry) = self.staged_signal.get_mut(subscription_key)
                    && entry.advance(position)
                    && entry.signal_key == *signal_key
                    && !entry.finished
                {
                    // Drop only this attempt: staging may restart under the
                    // same key, and a fresh attempt is complete again.
                    entry.chunks.clear();
                    entry.incomplete = false;
                    entry.cleared = true;
                }
            }
            Event::SignalOutputCommitted {
                instance_key,
                subscription_key,
                signal_key,
            } => {
                // A replayed commit, or another generation's, never touches
                // the live buffer.
                let position = self.position;
                let Some(entry) = self.staged_signal.get_mut(subscription_key) else {
                    return;
                };
                if !entry.advance(position) || entry.signal_key != *signal_key || entry.finished {
                    return;
                }
                let tokens = entry.tokens();
                entry.finish();
                match tokens.and_then(|t| nanobpmn_engine_core::staged_output::decode(&t)) {
                    Some(records) => {
                        for record in &coalesce_variable_updates(records) {
                            self.apply(record, now);
                        }
                    }
                    // A skipped chunk or an undecodable stream: the
                    // instance's running state is now incomplete, so never
                    // publish a stale or partial snapshot (#1759).
                    None => {
                        if let Some(t) = self.instances.get_mut(instance_key) {
                            t.current_variables = None;
                        }
                    }
                }
            }
            Event::ProcessDeployed {
                version, process, ..
            } => {
                let entry = self.versions.entry(process.id.clone()).or_insert(*version);
                if *version > *entry {
                    *entry = *version;
                }
            }
            Event::ProcessInstanceCreated {
                instance_key,
                process_id,
                variables,
                created_at,
                tags,
                business_id,
                version: pinned_version,
                ..
            } => {
                // Prefer the version the instance was pinned to at creation
                // (a by-key / by-id+version create may target a non-latest
                // version); fall back to the latest deployed so far for events
                // written before version pinning (`pinned_version == 0`).
                let version = if *pinned_version != 0 {
                    Some(*pinned_version)
                } else {
                    self.versions.get(process_id).copied()
                };
                let started = if *created_at != 0 { *created_at } else { now };
                let (creation_variables, current_variables) = if self.capture_vars {
                    (
                        Some(snapshot_vars(variables, self.vars_max_bytes)),
                        Some(variables.clone()),
                    )
                } else {
                    (None, None)
                };
                let trace = InstanceTrace {
                    instance_key: *instance_key,
                    process_id: process_id.clone(),
                    version,
                    business_id: business_id.clone(),
                    tags: tags.clone(),
                    started_at: started,
                    ended_at: None,
                    last_at: now,
                    outcome: Outcome::Active,
                    elements: Vec::new(),
                    by_eik: BTreeMap::new(),
                    by_job: BTreeMap::new(),
                    incidents: Vec::new(),
                    path: Vec::new(),
                    creation_variables,
                    current_variables,
                    terminal_variables: None,
                    stimuli: if self.capture_stimuli {
                        Some(Vec::new())
                    } else {
                        None
                    },
                    pending_stimulus: None,
                    stimuli_truncated: false,
                };
                self.insert(*instance_key, trace);
            }
            Event::VariablesUpdated {
                instance_key,
                variables,
            } => {
                if !self.capture_vars {
                    // An update we do not observe makes the running root state
                    // incomplete for good: invalidate it so neither a terminal
                    // nor an incident snapshot can publish stale values, even
                    // if capture is re-enabled later (#1759).
                    if let Some(t) = self.instances.get_mut(instance_key) {
                        t.current_variables = None;
                    }
                    return;
                }
                if let Some(t) = self.instances.get_mut(instance_key) {
                    t.last_at = now;
                    // `None` means the history is incomplete (capture was off at
                    // creation or was interrupted): never rebuild a partial map.
                    if let Some(running) = t.current_variables.as_mut() {
                        for (k, v) in variables {
                            running.insert(k.clone(), v.clone());
                        }
                    }
                    // Tier 2: attribute this delta to the completion it followed
                    // (a job/user-task output; a message payload is read from
                    // its own event, #1739). With no
                    // pending completion it is a standalone set-variables delta.
                    if self.capture_stimuli {
                        let snap = snapshot_vars(variables, self.vars_max_bytes);
                        match t.pending_stimulus.take() {
                            Some(idx) => {
                                if let Some(s) = t.stimuli.as_mut().and_then(|v| v.get_mut(idx)) {
                                    s.variables = Some(snap);
                                }
                            }
                            None => {
                                t.record_stimulus(
                                    "variablesSet",
                                    None,
                                    Some(snap),
                                    now,
                                    self.stimuli_max,
                                );
                            }
                        }
                    }
                }
            }
            Event::ElementActivating {
                instance_key,
                element_instance_key,
                element_id,
                scope,
                ..
            } => {
                if let Some(t) = self.instances.get_mut(instance_key) {
                    t.last_at = now;
                    let fresh = !t.by_eik.contains_key(element_instance_key);
                    let idx = t.element_mut(*element_instance_key, element_id, now);
                    // A token parked in `ACTIVATING` on an activation-time
                    // incident never emits `ElementActivated`; record its scope
                    // here. `0` (root, or a legacy record without the field)
                    // never overwrites an already-known scope.
                    if *scope != 0 {
                        t.elements[idx].scope = *scope;
                    }
                    if fresh {
                        t.path.push(element_id.clone());
                    }
                }
            }
            Event::ElementActivated {
                instance_key,
                element_instance_key,
                element_id,
                scope,
            } => {
                if let Some(t) = self.instances.get_mut(instance_key) {
                    t.last_at = now;
                    let idx = t.element_mut(*element_instance_key, element_id, now);
                    t.elements[idx].scope = *scope;
                }
            }
            Event::ElementTerminated {
                instance_key,
                element_instance_key,
                ..
            } => {
                // Interrupted (#1535): the element exits without completing.
                if let Some(t) = self.instances.get_mut(instance_key) {
                    t.last_at = now;
                    if let Some(&idx) = t.by_eik.get(element_instance_key) {
                        t.elements[idx].exited_at = Some(now);
                    }
                }
            }
            Event::ElementCompleted {
                instance_key,
                element_instance_key,
                ..
            } => {
                if let Some(t) = self.instances.get_mut(instance_key) {
                    t.last_at = now;
                    if let Some(&idx) = t.by_eik.get(element_instance_key) {
                        t.elements[idx].exited_at = Some(now);
                    }
                    // The token has advanced past the completed element, so any
                    // completion still awaiting an output had none — stop a later
                    // unrelated delta from being mis-attributed to it.
                    t.pending_stimulus = None;
                }
            }
            Event::JobCreated {
                job_key,
                instance_key,
                element_instance_key,
                element_id,
                job_type,
                ..
            } => {
                // Apply any activation that raced ahead of this fold (see
                // `pending_acts`). Removed before borrowing the instance.
                let pending = self.pending_acts.remove(job_key);
                if let Some(t) = self.instances.get_mut(instance_key) {
                    t.last_at = now;
                    let idx = t.element_mut(*element_instance_key, element_id, now);
                    let mut job = JobTrace {
                        job_key: *job_key,
                        job_type: job_type.clone(),
                        worker: None,
                        created_at: now,
                        activated_at: None,
                        completed_at: None,
                        attempts: 0,
                        failures: 0,
                    };
                    if let Some(p) = pending {
                        job.worker = Some(p.worker);
                        job.activated_at = Some(p.activated_at);
                        job.attempts = p.attempts;
                    }
                    t.elements[idx].job = Some(job);
                    t.by_job.insert(*job_key, idx);
                }
            }
            Event::JobActivated {
                job_key,
                instance_key,
                worker,
                ..
            } => {
                if let Some(t) = self.instances.get_mut(instance_key) {
                    t.last_at = now;
                    if let Some(&idx) = t.by_job.get(job_key)
                        && let Some(job) = t.elements[idx].job.as_mut()
                    {
                        job.attempts += 1;
                        job.worker = Some(worker.clone());
                        if job.activated_at.is_none() {
                            job.activated_at = Some(now);
                        }
                    }
                }
            }
            Event::JobCompleted {
                job_key,
                instance_key,
                ..
            } => {
                if let Some(t) = self.instances.get_mut(instance_key) {
                    t.last_at = now;
                    let mut job_type = None;
                    if let Some(&idx) = t.by_job.get(job_key)
                        && let Some(job) = t.elements[idx].job.as_mut()
                    {
                        job.completed_at = Some(now);
                        job_type = Some(job.job_type.clone());
                    }
                    // Tier 2: a job completion is an external input; its output
                    // variables (if any) arrive on the next `VariablesUpdated`,
                    // which attaches to this pending stimulus.
                    if self.capture_stimuli {
                        let idx = t.record_stimulus(
                            "jobCompleted",
                            job_type,
                            None,
                            now,
                            self.stimuli_max,
                        );
                        t.pending_stimulus = idx;
                    }
                }
            }
            Event::JobFailed {
                job_key,
                instance_key,
                ..
            } => {
                if let Some(t) = self.instances.get_mut(instance_key) {
                    t.last_at = now;
                    if let Some(&idx) = t.by_job.get(job_key)
                        && let Some(job) = t.elements[idx].job.as_mut()
                    {
                        job.failures += 1;
                    }
                }
            }
            Event::IncidentRaised {
                instance_key,
                element_instance_key,
                element_id,
                kind,
                reason,
                created_at,
                ..
            } => {
                if let Some(t) = self.instances.get_mut(instance_key) {
                    t.last_at = now;
                    let raised = if *created_at != 0 { *created_at } else { now };
                    if let Some(&idx) = t.by_eik.get(element_instance_key) {
                        t.elements[idx].incidents += 1;
                    }
                    let variables = if self.capture_vars {
                        t.current_variables
                            .as_ref()
                            .map(|m| snapshot_vars(m, self.vars_max_bytes))
                    } else {
                        None
                    };
                    t.incidents.push(IncidentRec {
                        element_id: element_id.clone(),
                        element_instance_key: *element_instance_key,
                        kind: format!("{kind:?}"),
                        reason: reason.clone(),
                        raised_at: raised,
                        resolved_at: None,
                        variables,
                    });
                }
            }
            Event::IncidentResolved {
                instance_key,
                resolved_at,
                ..
            } => {
                if let Some(t) = self.instances.get_mut(instance_key) {
                    t.last_at = now;
                    let when = if *resolved_at != 0 { *resolved_at } else { now };
                    if let Some(rec) = t
                        .incidents
                        .iter_mut()
                        .rev()
                        .find(|r| r.resolved_at.is_none())
                    {
                        rec.resolved_at = Some(when);
                    }
                }
            }
            Event::ProcessInstanceCompleted { instance_key } => {
                self.finalize_instance(*instance_key, Outcome::Completed, now);
            }
            Event::ProcessInstanceTerminated { instance_key, .. } => {
                self.finalize_instance(*instance_key, Outcome::Terminated, now);
            }
            // --- Tier 2 recorded-input stimuli (only when enabled) -------------
            Event::UserTaskCompleted { instance_key, .. } => {
                if self.capture_stimuli
                    && let Some(t) = self.instances.get_mut(instance_key)
                {
                    t.last_at = now;
                    let idx =
                        t.record_stimulus("userTaskCompleted", None, None, now, self.stimuli_max);
                    t.pending_stimulus = idx;
                }
            }
            Event::MessageCorrelated {
                instance_key,
                element_id,
                variables,
                ..
            } => {
                // The payload is read FROM THE EVENT (#1739) — never inferred
                // from the variable writes that follow, which cannot tell a
                // payload from a mapping/propagation write. The message claims
                // no later write (and none is suppressed): any pending
                // completion is closed, and the engine's own merge/propagation
                // writes that follow are recorded like any other root write.
                if let Some(t) = self.instances.get_mut(instance_key) {
                    t.last_at = now;
                    t.pending_stimulus = None;
                    if self.capture_stimuli {
                        let snap = (!variables.is_empty())
                            .then(|| snapshot_vars(variables, self.vars_max_bytes));
                        t.record_stimulus(
                            "message",
                            Some(element_id.clone()),
                            snap,
                            now,
                            self.stimuli_max,
                        );
                    }
                }
            }
            Event::RemoteMessageCorrelation {
                instance_key,
                element_id,
                variables,
                ..
            } => {
                // Cross-partition: the message payload is carried inline, so the
                // stimulus is complete on its own (no following local merge).
                if self.capture_stimuli {
                    let snap = snapshot_vars(variables, self.vars_max_bytes);
                    if let Some(t) = self.instances.get_mut(instance_key) {
                        t.last_at = now;
                        t.record_stimulus(
                            "message",
                            Some(element_id.clone()),
                            Some(snap),
                            now,
                            self.stimuli_max,
                        );
                    }
                }
            }
            Event::TimerTriggered {
                instance_key,
                element_id,
                ..
            } => {
                // A timer fire carries no payload, but its occurrence and timing
                // are part of the recorded input ordering.
                if self.capture_stimuli
                    && let Some(t) = self.instances.get_mut(instance_key)
                {
                    t.last_at = now;
                    t.record_stimulus(
                        "timer",
                        Some(element_id.clone()),
                        None,
                        now,
                        self.stimuli_max,
                    );
                }
            }
            _ => {}
        }
    }

    /// Inserts a new instance trace, evicting the oldest if over capacity.
    ///
    /// When the durability sink is configured, an **active** instance is never
    /// evicted: evicting one would lose its in-flight trace, so its terminal
    /// event would later find no DTO and emit no NDJSON line — silently
    /// defeating the sink's every-finished-trace durability contract. Instead
    /// the oldest **finished-tail** entry is retired first (the tail is only a
    /// console convenience; those traces are already durable). Only when no
    /// finished-tail entry remains is the oldest active instance evicted, the
    /// pre-sink behaviour retained as a last-resort bound on memory. With the
    /// sink off there is no finished tail, so this degenerates to the original
    /// oldest-first eviction.
    fn insert(&mut self, key: u64, trace: InstanceTrace) {
        if self.instances.insert(key, trace).is_none() {
            self.order.push_back(key);
        }
        while self.order.len() > self.capacity {
            // Prefer retiring an already-durable finished-tail entry (front =
            // oldest) over evicting a live trace. `remove_instance` guarantees
            // the entry leaves `order`, so this branch always makes progress.
            if self.sink.is_some()
                && let Some(old) = self.finished_tail.pop_front()
            {
                self.remove_instance(old);
                continue;
            }
            if let Some(old) = self.order.pop_front() {
                self.instances.remove(&old);
                self.staged_signal.retain(|_, s| s.instance_key != old);
            }
        }
    }

    /// Applies a terminal transition (`Completed`/`Terminated`) exactly once.
    ///
    /// Both terminal arms funnel through here so the duplicate-terminal guard
    /// has a single source of truth. A duplicate terminal for a trace still
    /// retained in the console tail (its key already in `finished_tail`) is
    /// skipped **entirely**: its durable NDJSON record was written on the first
    /// terminal and is immutable, so mutating the retained console copy's
    /// `ended_at`/`last_at`/`outcome` here would silently diverge the console
    /// view's end time/duration from the frozen durable record. `finish_instance`
    /// already refuses to re-sink such a key; this guard additionally refuses to
    /// re-finalize it. With no sink (or `tail == 0`) `finished_tail` is empty, so
    /// the default path is unchanged.
    fn finalize_instance(&mut self, key: u64, outcome: Outcome, now: u64) {
        if self.finished_tail.contains(&key) {
            return;
        }
        if let Some(t) = self.instances.get_mut(&key) {
            t.last_at = now;
            t.ended_at = Some(now);
            t.outcome = outcome;
            t.terminal_variables = t
                .current_variables
                .as_ref()
                .map(|m| snapshot_vars(m, self.vars_max_bytes));
        }
        self.finish_instance(key);
    }

    /// Flushes a just-finished instance to the durability sink (one NDJSON line)
    /// and drops it from the in-memory ring, keeping at most `sink.tail()`
    /// recently-finished instances for the console. A no-op when no sink is
    /// configured, so the default path is unchanged.
    ///
    /// A terminal event for an instance the ring no longer holds (evicted,
    /// restarted away, or a duplicate terminal) is ignored entirely: it has no
    /// DTO to sink, and appending its key to `finished_tail` would let a phantom
    /// entry evict a genuinely retained recent trace.
    ///
    /// A duplicate terminal for an instance that is *still* retained in the ring
    /// because it sits in the console tail (`tail > 0`) is likewise ignored: its
    /// key already appears in `finished_tail`, so re-sinking its DTO would append
    /// the same trace twice and re-pushing its key would double-count it against
    /// the tail bound. The `finished_tail` membership check closes that
    /// exactly-once gap for every nonzero tail (the `tail == 0` case is covered by
    /// the untracked-terminal early return, since the first terminal removes it).
    fn finish_instance(&mut self, key: u64) {
        let tail = match self.sink.as_ref() {
            None => return,
            Some(sink) => {
                if self.finished_tail.contains(&key) {
                    // Already finished and sunk on an earlier terminal; retained
                    // only for the console. A second terminal is a duplicate.
                    return;
                }
                if let Some(t) = self.instances.get(&key) {
                    if let Ok(line) = serde_json::to_string(&t.dto()) {
                        sink.append(line);
                    }
                } else {
                    // Untracked terminal: nothing to sink, nothing to retain.
                    return;
                }
                sink.tail()
            }
        };
        if tail == 0 {
            self.remove_instance(key);
        } else {
            self.finished_tail.push_back(key);
            while self.finished_tail.len() > tail {
                if let Some(old) = self.finished_tail.pop_front()
                    && old != key
                {
                    self.remove_instance(old);
                }
            }
            // The tail counts against ring capacity. If retaining it overfills
            // the ring, retire the oldest finished-tail entries (already
            // durable) before any active instance is at risk of eviction. This
            // may retire `key` itself when the ring is already full of active
            // instances — correct: a finished trace is durable, so it yields to
            // live ones.
            while self.order.len() > self.capacity
                && let Some(old) = self.finished_tail.pop_front()
            {
                self.remove_instance(old);
            }
        }
    }

    /// Removes an instance from the ring (both the map and the insertion order),
    /// used when the durability sink has taken ownership of a finished trace.
    fn remove_instance(&mut self, key: u64) {
        if self.instances.remove(&key).is_some() {
            self.order.retain(|&k| k != key);
        }
        self.staged_signal.retain(|_, s| s.instance_key != key);
    }

    /// Folds one job activation into its trace, or buffers it if the matching
    /// `JobCreated` has not been projected yet (exporter race). `activated_at` is
    /// set on the first activation only (so `queueMs` reflects the initial queue
    /// wait); `attempts` counts every activation (lease re-activations included).
    fn record_activation(&mut self, instance_key: u64, job_key: u64, worker: &str, now: u64) {
        if let Some(t) = self.instances.get_mut(&instance_key)
            && let Some(&idx) = t.by_job.get(&job_key)
            && let Some(job) = t.elements[idx].job.as_mut()
        {
            job.attempts += 1;
            job.worker = Some(worker.to_string());
            if job.activated_at.is_none() {
                job.activated_at = Some(now);
            }
            if now > t.last_at {
                t.last_at = now;
            }
            return;
        }
        // JobCreated not folded yet (or the instance was evicted): buffer it.
        let entry = self.pending_acts.entry(job_key).or_insert(PendingAct {
            worker: worker.to_string(),
            activated_at: now,
            attempts: 0,
        });
        entry.attempts += 1;
        entry.worker = worker.to_string();
        if now < entry.activated_at {
            entry.activated_at = now;
        }
        // Defensive bound: stale entries only lose activation metadata for a
        // since-evicted job, never correctness.
        if self.pending_acts.len() > self.capacity.saturating_mul(4)
            && let Some(&k) = self.pending_acts.keys().find(|&&k| k != job_key)
        {
            self.pending_acts.remove(&k);
        }
    }
}

impl InstanceTrace {
    /// Returns the index of the element instance, creating it on first sight.
    fn element_mut(&mut self, eik: u64, element_id: &str, now: u64) -> usize {
        if let Some(&idx) = self.by_eik.get(&eik) {
            return idx;
        }
        let idx = self.elements.len();
        self.elements.push(ElementTrace {
            element_id: element_id.to_string(),
            element_instance_key: eik,
            scope: 0,
            entered_at: now,
            exited_at: None,
            incidents: 0,
            job: None,
        });
        self.by_eik.insert(eik, idx);
        idx
    }

    /// Appends a recorded-input stimulus, honouring the per-instance cap. Returns
    /// the new index (so a completion's deferred output can be attached later) or
    /// `None` when capture is off or the cap was reached.
    fn record_stimulus(
        &mut self,
        kind: &'static str,
        reference: Option<String>,
        variables: Option<VarSnapshot>,
        at: u64,
        max: usize,
    ) -> Option<usize> {
        let log = self.stimuli.as_mut()?;
        if log.len() >= max {
            self.stimuli_truncated = true;
            return None;
        }
        let idx = log.len();
        log.push(Stimulus {
            seq: idx as u32,
            at,
            kind,
            reference,
            variables,
        });
        Some(idx)
    }

    fn summary(&self) -> TraceSummaryDto {
        TraceSummaryDto {
            instance_key: self.instance_key.to_string(),
            process_id: self.process_id.clone(),
            version: self.version,
            business_id: self.business_id.clone(),
            outcome: self.outcome.as_str(),
            started_at: self.started_at,
            ended_at: self.ended_at,
            duration_ms: self.ended_at.map(|e| e.saturating_sub(self.started_at)),
            element_count: self.elements.len(),
            incident_count: self.incidents.len(),
        }
    }

    fn dto(&self) -> InstanceTraceDto {
        InstanceTraceDto {
            instance_key: self.instance_key.to_string(),
            process_id: self.process_id.clone(),
            version: self.version,
            business_id: self.business_id.clone(),
            tags: self.tags.clone(),
            started_at: self.started_at,
            ended_at: self.ended_at,
            duration_ms: self.ended_at.map(|e| e.saturating_sub(self.started_at)),
            outcome: self.outcome.as_str(),
            elements: self
                .elements
                .iter()
                .map(|e| {
                    let job = e.job.as_ref().map(|j| JobDto {
                        job_type: j.job_type.clone(),
                        worker: j.worker.clone(),
                        created_at: j.created_at,
                        activated_at: j.activated_at,
                        completed_at: j.completed_at,
                        // Total parked + service time. Reliable because both
                        // endpoints are exported (unlike activation).
                        wait_ms: j.completed_at.map(|c| c.saturating_sub(j.created_at)),
                        queue_ms: j.activated_at.map(|a| a.saturating_sub(j.created_at)),
                        service_ms: match (j.activated_at, j.completed_at) {
                            (Some(a), Some(c)) => Some(c.saturating_sub(a)),
                            _ => None,
                        },
                        attempts: j.attempts,
                        failures: j.failures,
                    });
                    ElementDto {
                        element_id: e.element_id.clone(),
                        element_instance_key: e.element_instance_key.to_string(),
                        scope: e.scope.to_string(),
                        entered_at: e.entered_at,
                        exited_at: e.exited_at,
                        duration_ms: e.exited_at.map(|x| x.saturating_sub(e.entered_at)),
                        incidents: e.incidents,
                        job,
                    }
                })
                .collect(),
            incidents: self
                .incidents
                .iter()
                .map(|i| IncidentDto {
                    element_id: i.element_id.clone(),
                    element_instance_key: i.element_instance_key.to_string(),
                    kind: i.kind.clone(),
                    reason: i.reason.clone(),
                    raised_at: i.raised_at,
                    resolved_at: i.resolved_at,
                    variables: i.variables.as_ref().map(VarSnapshot::dto),
                })
                .collect(),
            path: self.path.clone(),
            creation_variables: self.creation_variables.as_ref().map(VarSnapshot::dto),
            terminal_variables: self.terminal_variables.as_ref().map(VarSnapshot::dto),
            stimuli: self.stimuli.as_ref().map(|log| {
                log.iter()
                    .map(|s| StimulusDto {
                        seq: s.seq,
                        at: s.at,
                        kind: s.kind,
                        reference: s.reference.clone(),
                        variables: s.variables.as_ref().map(VarSnapshot::dto),
                    })
                    .collect()
            }),
            stimuli_truncated: self.stimuli_truncated,
        }
    }

    /// Renders the trace as an OTLP/JSON trace document.
    fn otel(&self) -> serde_json::Value {
        use serde_json::json;

        let trace_id = format!("{:032x}", self.instance_key as u128);
        let root_span_id = span_id(self.instance_key);
        let inst_end = self.ended_at.unwrap_or(self.last_at);

        let mut spans = Vec::new();
        spans.push(json!({
            "traceId": trace_id,
            "spanId": root_span_id,
            "name": format!("process {}", self.process_id),
            "kind": 1,
            "startTimeUnixNano": nanos(self.started_at),
            "endTimeUnixNano": nanos(inst_end),
            "attributes": [
                attr_str("nanobpmn.process_id", &self.process_id),
                attr_str("nanobpmn.instance_key", &self.instance_key.to_string()),
                attr_str("nanobpmn.outcome", self.outcome.as_str()),
                attr_int("nanobpmn.element_count", self.elements.len() as i64),
                attr_int("nanobpmn.incident_count", self.incidents.len() as i64),
            ],
        }));

        for e in &self.elements {
            let el_span = span_id(e.element_instance_key);
            let el_end = e.exited_at.unwrap_or(self.last_at);
            spans.push(json!({
                "traceId": trace_id,
                "spanId": el_span,
                "parentSpanId": root_span_id,
                "name": e.element_id,
                "kind": 1,
                "startTimeUnixNano": nanos(e.entered_at),
                "endTimeUnixNano": nanos(el_end),
                "attributes": [
                    attr_str("nanobpmn.element_id", &e.element_id),
                    attr_int("nanobpmn.incidents", e.incidents as i64),
                ],
            }));

            if let Some(j) = &e.job {
                let j_start = j.activated_at.unwrap_or(j.created_at);
                let j_end = j.completed_at.unwrap_or(self.last_at);
                let mut attrs = vec![
                    attr_str("nanobpmn.job_type", &j.job_type),
                    attr_int("nanobpmn.attempts", j.attempts as i64),
                    attr_int("nanobpmn.failures", j.failures as i64),
                ];
                if let Some(w) = &j.worker {
                    attrs.push(attr_str("nanobpmn.worker", w));
                }
                if let Some(a) = j.activated_at {
                    attrs.push(attr_int(
                        "nanobpmn.queue_ms",
                        a.saturating_sub(j.created_at) as i64,
                    ));
                }
                if let Some(c) = j.completed_at {
                    attrs.push(attr_int(
                        "nanobpmn.wait_ms",
                        c.saturating_sub(j.created_at) as i64,
                    ));
                }
                if let (Some(a), Some(c)) = (j.activated_at, j.completed_at) {
                    attrs.push(attr_int("nanobpmn.service_ms", c.saturating_sub(a) as i64));
                }
                spans.push(json!({
                    "traceId": trace_id,
                    "spanId": span_id(j.job_key ^ 0x6a6f_6200),
                    "parentSpanId": el_span,
                    "name": format!("job {}", j.job_type),
                    "kind": 3,
                    "startTimeUnixNano": nanos(j_start),
                    "endTimeUnixNano": nanos(j_end),
                    "attributes": attrs,
                }));
            }
        }

        json!({
            "resourceSpans": [{
                "resource": {
                    "attributes": [ attr_str("service.name", "nanobpmn") ]
                },
                "scopeSpans": [{
                    "scope": { "name": "nanobpmn.engine" },
                    "spans": spans,
                }]
            }]
        })
    }
}

fn span_id(seed: u64) -> String {
    // Mix so distinct keys (instance vs element) don't collide on low bits.
    let mixed = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ (seed >> 29);
    format!("{mixed:016x}")
}

/// OTLP encodes 64-bit unix-nano timestamps as decimal strings.
fn nanos(ms: u64) -> String {
    (ms.saturating_mul(1_000_000)).to_string()
}

fn attr_str(key: &str, value: &str) -> serde_json::Value {
    serde_json::json!({ "key": key, "value": { "stringValue": value } })
}

fn attr_int(key: &str, value: i64) -> serde_json::Value {
    serde_json::json!({ "key": key, "value": { "intValue": value } })
}

// ---------------------------------------------------------------------------
// DTOs (camelCase, keys as strings — matching the console's metrics/health DTOs)
// ---------------------------------------------------------------------------

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TraceConfigDto {
    pub capture_variables: bool,
    pub capture_stimuli: bool,
    pub capacity: u32,
    pub vars_max_bytes: u64,
    pub stimuli_max: u32,
    pub traced_instances: u32,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TraceSummaryDto {
    pub instance_key: String,
    pub process_id: String,
    pub version: Option<i32>,
    pub business_id: Option<String>,
    pub outcome: &'static str,
    pub started_at: u64,
    pub ended_at: Option<u64>,
    pub duration_ms: Option<u64>,
    pub element_count: usize,
    pub incident_count: usize,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InstanceTraceDto {
    pub instance_key: String,
    pub process_id: String,
    pub version: Option<i32>,
    pub business_id: Option<String>,
    pub tags: Vec<String>,
    pub started_at: u64,
    pub ended_at: Option<u64>,
    pub duration_ms: Option<u64>,
    pub outcome: &'static str,
    pub elements: Vec<ElementDto>,
    pub incidents: Vec<IncidentDto>,
    pub path: Vec<String>,
    /// The instance creation inputs, when variable capture is enabled. Omitted
    /// from the JSON entirely when capture is off.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub creation_variables: Option<VariablesDto>,
    /// The instance's terminal root variable state (#1739), when variable
    /// capture is enabled and the instance has ended. Omitted otherwise.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub terminal_variables: Option<VariablesDto>,
    /// The ordered recorded-input log (Tier 2), when stimulus capture is enabled.
    /// Omitted from the JSON entirely when capture is off.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stimuli: Option<Vec<StimulusDto>>,
    /// True when the per-instance stimulus cap was reached and later inputs were
    /// dropped from the log.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub stimuli_truncated: bool,
}

/// One recorded external input on the trace's Tier-2 log.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StimulusDto {
    pub seq: u32,
    pub at: u64,
    pub kind: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reference: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub variables: Option<VariablesDto>,
}

/// A captured variable map exposed on the trace. `values` is the JSON object of
/// variable name → value; it is omitted (with `truncated: true`) when the
/// snapshot exceeded the configured byte cap.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct VariablesDto {
    pub truncated: bool,
    pub bytes: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub values: Option<serde_json::Value>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ElementDto {
    pub element_id: String,
    pub element_instance_key: String,
    pub scope: String,
    pub entered_at: u64,
    pub exited_at: Option<u64>,
    pub duration_ms: Option<u64>,
    pub incidents: u32,
    pub job: Option<JobDto>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct JobDto {
    #[serde(rename = "type")]
    pub job_type: String,
    pub worker: Option<String>,
    pub created_at: u64,
    pub activated_at: Option<u64>,
    pub completed_at: Option<u64>,
    pub wait_ms: Option<u64>,
    pub queue_ms: Option<u64>,
    pub service_ms: Option<u64>,
    pub attempts: u32,
    pub failures: u32,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct IncidentDto {
    pub element_id: String,
    pub element_instance_key: String,
    pub kind: String,
    pub reason: String,
    pub raised_at: u64,
    pub resolved_at: Option<u64>,
    /// The instance variables the failing element saw, when capture is enabled.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub variables: Option<VariablesDto>,
}

#[cfg(test)]
mod tests {
    use nanobpmn_engine_core::IncidentKind;

    use super::*;

    fn created(key: u64, vars: &[(&str, Value)]) -> Event {
        Event::ProcessInstanceCreated {
            instance_key: key,
            process_id: "p".to_string(),
            variables: vars
                .iter()
                .map(|(k, v)| (k.to_string(), v.clone()))
                .collect(),
            created_at: 100,
            tags: vec![],
            business_id: None,
            process_definition_key: 0,
            version: 0,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        }
    }

    fn incident(key: u64, eik: u64) -> Event {
        Event::IncidentRaised {
            incident_key: 9,
            instance_key: key,
            element_instance_key: eik,
            element_id: "gw".to_string(),
            kind: IncidentKind::ExpressionEvaluation,
            reason: "FEEL: '+'(amount, null)".to_string(),
            job_key: None,
            created_at: 200,
            redrive: None,
        }
    }

    #[test]
    fn capture_off_keeps_no_variables() {
        let store = TraceStore::new(8);
        store.ingest(&[&created(1, &[("amount", Value::Int(5))])], 1000);
        store.ingest(&[&incident(1, 0)], 1100);
        let dto = store.get(1).unwrap();
        assert!(dto.creation_variables.is_none());
        assert!(dto.incidents[0].variables.is_none());
    }

    #[test]
    fn set_capture_toggles_flags_and_enforces_implication() {
        let store = TraceStore::new(8);
        // Defaults: everything off.
        let c = store.config();
        assert!(!c.capture_variables && !c.capture_stimuli);
        assert_eq!(c.capacity, 8);

        // Enabling variables alone leaves stimuli off.
        let c = store.set_capture(Some(true), None);
        assert!(c.capture_variables && !c.capture_stimuli);

        // Enabling stimuli implies variables even if variables is not sent.
        let c = store.set_capture(None, Some(true));
        assert!(c.capture_variables && c.capture_stimuli);

        // Omitted fields are left unchanged.
        let c = store.set_capture(None, None);
        assert!(c.capture_variables && c.capture_stimuli);

        // Clearing variables also clears stimuli.
        let c = store.set_capture(Some(false), None);
        assert!(!c.capture_variables && !c.capture_stimuli);

        // A contradictory request resolves deterministically to both-off: an
        // explicit variables=false dominates (clearing the base clears the
        // dependent), matching the documented rule.
        store.set_capture(Some(true), Some(true));
        let c = store.set_capture(Some(false), Some(true));
        assert!(!c.capture_variables && !c.capture_stimuli);
    }

    #[test]
    fn set_capture_takes_effect_on_subsequent_ingest() {
        let store = TraceStore::new(8);
        store.ingest(&[&created(1, &[("amount", Value::Int(5))])], 1000);
        assert!(store.get(1).unwrap().creation_variables.is_none());

        store.set_capture(Some(true), None);
        store.ingest(&[&created(2, &[("amount", Value::Int(9))])], 2000);
        assert!(store.get(2).unwrap().creation_variables.is_some());
    }

    #[test]
    fn captures_creation_inputs_and_incident_snapshot() {
        let store = TraceStore::with_variables(8, 16 * 1024);
        store.ingest(&[&created(1, &[("amount", Value::Int(5))])], 1000);
        // A later merge should be visible to the incident snapshot.
        store.ingest(
            &[&Event::VariablesUpdated {
                instance_key: 1,
                variables: [("fee".to_string(), Value::Str("late".to_string()))]
                    .into_iter()
                    .collect(),
            }],
            1050,
        );
        store.ingest(&[&incident(1, 0)], 1100);
        let dto = store.get(1).unwrap();

        let creation = dto.creation_variables.expect("creation vars");
        assert!(!creation.truncated);
        let cv = creation.values.unwrap();
        assert_eq!(cv["amount"], serde_json::json!(5));
        assert!(
            cv.get("fee").is_none(),
            "creation snapshot is the original inputs only"
        );

        let snap = dto.incidents[0].variables.as_ref().expect("incident vars");
        let sv = snap.values.as_ref().unwrap();
        assert_eq!(sv["amount"], serde_json::json!(5));
        assert_eq!(
            sv["fee"],
            serde_json::json!("late"),
            "snapshot reflects merges at incident time"
        );
    }

    #[test]
    fn oversized_snapshot_is_truncated_not_retained() {
        let store = TraceStore::with_variables(8, 16);
        let big = "x".repeat(1024);
        store.ingest(&[&created(1, &[("blob", Value::Str(big))])], 1000);
        let dto = store.get(1).unwrap();
        let creation = dto.creation_variables.unwrap();
        assert!(creation.truncated);
        assert!(creation.values.is_none());
        assert!(creation.bytes > 16);
    }

    fn job_created(key: u64, job_key: u64, eik: u64, ty: &str) -> Event {
        Event::JobCreated {
            job_key,
            instance_key: key,
            element_instance_key: eik,
            element_id: format!("task-{ty}"),
            job_type: ty.to_string(),
            created_at: 0,
            priority: 50,
            retries: 3,
            secret_provenance: Vec::new(),
        }
    }

    fn vars_updated(key: u64, vars: &[(&str, Value)]) -> Event {
        Event::VariablesUpdated {
            instance_key: key,
            variables: vars
                .iter()
                .map(|(k, v)| (k.to_string(), v.clone()))
                .collect(),
        }
    }

    #[test]
    fn stimuli_off_keeps_no_log() {
        // Tier 1 only: variables captured, but no recorded-input log.
        let store = TraceStore::with_variables(8, 16 * 1024);
        store.ingest(&[&created(1, &[("a", Value::Int(1))])], 1000);
        store.ingest(&[&job_created(1, 10, 2, "classify")], 1010);
        store.ingest(
            &[
                &Event::JobCompleted {
                    job_key: 10,
                    instance_key: 1,
                    created_at: 0,
                    job_type: String::new(),
                    worker: None,
                    completed_at: 0,
                    deadline: None,
                },
                &vars_updated(1, &[("label", Value::Str("vip".into()))]),
            ],
            1020,
        );
        assert!(store.get(1).unwrap().stimuli.is_none());
    }

    #[test]
    fn records_job_output_message_and_timer_in_order() {
        let store = TraceStore::with_capture(8, 16 * 1024, 1024);
        store.ingest(&[&created(1, &[("a", Value::Int(1))])], 1000);
        store.ingest(&[&job_created(1, 10, 2, "classify")], 1010);
        // Job completes with output → JobCompleted then its VariablesUpdated.
        store.ingest(
            &[
                &Event::JobCompleted {
                    job_key: 10,
                    instance_key: 1,
                    created_at: 0,
                    job_type: String::new(),
                    worker: None,
                    completed_at: 0,
                    deadline: None,
                },
                &vars_updated(1, &[("label", Value::Str("vip".into()))]),
                &Event::ElementCompleted {
                    instance_key: 1,
                    element_instance_key: 2,
                    element_id: "task-classify".into(),
                    ended_at: 0,
                },
            ],
            1020,
        );
        // A message correlation with payload.
        store.ingest(
            &[&Event::MessageCorrelated {
                subscription_key: 5,
                message_key: 6,
                instance_key: 1,
                element_instance_key: 3,
                element_id: "catch".into(),
                variables: [("approved".to_string(), Value::Bool(true))].into(),
                boundary_element_id: None,
            }],
            1030,
        );
        // A timer fire (no payload).
        store.ingest(
            &[&Event::TimerTriggered {
                timer_key: 7,
                instance_key: 1,
                element_instance_key: 4,
                element_id: "wait".into(),
            }],
            1040,
        );

        let stimuli = store.get(1).unwrap().stimuli.expect("stimuli log");
        assert_eq!(stimuli.len(), 3);

        assert_eq!(stimuli[0].kind, "jobCompleted");
        assert_eq!(stimuli[0].reference.as_deref(), Some("classify"));
        assert_eq!(
            stimuli[0]
                .variables
                .as_ref()
                .unwrap()
                .values
                .as_ref()
                .unwrap()["label"],
            serde_json::json!("vip"),
            "job output delta attributed to its completion"
        );

        assert_eq!(stimuli[1].kind, "message");
        assert_eq!(stimuli[1].reference.as_deref(), Some("catch"));
        assert_eq!(
            stimuli[1]
                .variables
                .as_ref()
                .unwrap()
                .values
                .as_ref()
                .unwrap()["approved"],
            serde_json::json!(true)
        );

        assert_eq!(stimuli[2].kind, "timer");
        assert!(stimuli[2].variables.is_none(), "timer carries no payload");
    }

    #[test]
    fn empty_output_job_does_not_swallow_a_later_set_variables() {
        let store = TraceStore::with_capture(8, 16 * 1024, 1024);
        store.ingest(&[&created(1, &[("a", Value::Int(1))])], 1000);
        store.ingest(&[&job_created(1, 10, 2, "noop")], 1010);
        // Job completes with NO output; the token advances (ElementCompleted).
        store.ingest(
            &[
                &Event::JobCompleted {
                    job_key: 10,
                    instance_key: 1,
                    created_at: 0,
                    job_type: String::new(),
                    worker: None,
                    completed_at: 0,
                    deadline: None,
                },
                &Event::ElementCompleted {
                    instance_key: 1,
                    element_instance_key: 2,
                    element_id: "task-noop".into(),
                    ended_at: 0,
                },
            ],
            1020,
        );
        // A later standalone set-variables delta must NOT attach to the job.
        store.ingest(&[&vars_updated(1, &[("flag", Value::Bool(true))])], 1030);

        let stimuli = store.get(1).unwrap().stimuli.unwrap();
        assert_eq!(stimuli.len(), 2);
        assert_eq!(stimuli[0].kind, "jobCompleted");
        assert!(
            stimuli[0].variables.is_none(),
            "empty-output job stays varless"
        );
        assert_eq!(stimuli[1].kind, "variablesSet");
        assert_eq!(
            stimuli[1]
                .variables
                .as_ref()
                .unwrap()
                .values
                .as_ref()
                .unwrap()["flag"],
            serde_json::json!(true)
        );
    }

    #[test]
    fn adhoc_tool_activations_appear_as_read_model_element_instances() {
        // ADR 0023 seam 2: an ad-hoc container's tools are real element
        // instances in the engine event stream (ElementActivated /
        // ElementCompleted), not opaque job internals. The trace read model must
        // therefore surface each tool activation as a distinct element instance
        // scoped to the container — the observability guarantee the agentic loop
        // (and the AI-agent parity E2E) relies on.
        let store = TraceStore::new(16);
        store.ingest(&[&created(1, &[])], 1000);
        // The ad-hoc container element activates (eik 2) and parks on its agent job.
        store.ingest(
            &[&Event::ElementActivated {
                instance_key: 1,
                element_instance_key: 2,
                element_id: "AI_Agent".into(),
                scope: 1,
            }],
            1010,
        );
        // The agent returns two tools; each is activated as a child element
        // scoped to the container (eik 2).
        store.ingest(
            &[
                &Event::ElementActivated {
                    instance_key: 1,
                    element_instance_key: 3,
                    element_id: "search_recipe".into(),
                    scope: 2,
                },
                &Event::ElementActivated {
                    instance_key: 1,
                    element_instance_key: 4,
                    element_id: "book_table".into(),
                    scope: 2,
                },
            ],
            1020,
        );
        // Both tools complete, then the container completes.
        store.ingest(
            &[
                &Event::ElementCompleted {
                    instance_key: 1,
                    element_instance_key: 3,
                    element_id: "search_recipe".into(),
                    ended_at: 0,
                },
                &Event::ElementCompleted {
                    instance_key: 1,
                    element_instance_key: 4,
                    element_id: "book_table".into(),
                    ended_at: 0,
                },
            ],
            1030,
        );

        let dto = store.get(1).unwrap();
        let tool_a = dto
            .elements
            .iter()
            .find(|e| e.element_id == "search_recipe")
            .expect("tool A is a read-model element instance");
        let tool_b = dto
            .elements
            .iter()
            .find(|e| e.element_id == "book_table")
            .expect("tool B is a read-model element instance");
        assert_eq!(tool_a.element_instance_key, "3");
        assert_eq!(tool_a.scope, "2", "tool scoped to the ad-hoc container eik");
        assert!(tool_a.exited_at.is_some(), "tool completion recorded");
        assert_eq!(tool_b.element_instance_key, "4");
        assert_eq!(tool_b.scope, "2");
        assert!(tool_b.exited_at.is_some());
        // The container itself is also an element instance in the trace.
        assert!(
            dto.elements.iter().any(|e| e.element_id == "AI_Agent"),
            "the ad-hoc container is a read-model element instance"
        );
    }

    #[test]
    fn activating_only_element_is_scoped_and_legacy_zero_keeps_known_scope() {
        // A token parked in ACTIVATING on an activation-time incident never
        // emits ElementActivated: its scope must come from ElementActivating.
        let store = TraceStore::new(16);
        store.ingest(&[&created(1, &[])], 1000);
        store.ingest(
            &[&Event::ElementActivating {
                instance_key: 1,
                element_instance_key: 3,
                element_id: "task".into(),
                scope: 2,
                race: None,
                started_at: 0,
            }],
            1010,
        );
        // A re-delivered legacy (scope-less, default 0) record must not
        // clobber the known scope.
        store.ingest(
            &[&Event::ElementActivating {
                instance_key: 1,
                element_instance_key: 3,
                element_id: "task".into(),
                scope: 0,
                race: None,
                started_at: 0,
            }],
            1020,
        );
        let dto = store.get(1).unwrap();
        let task = dto
            .elements
            .iter()
            .find(|e| e.element_id == "task")
            .unwrap();
        assert_eq!(task.scope, "2");
    }

    #[test]
    fn stimulus_log_is_capped_per_instance() {
        let store = TraceStore::with_capture(8, 16 * 1024, 2);
        store.ingest(&[&created(1, &[])], 1000);
        for i in 0..5u64 {
            store.ingest(
                &[&vars_updated(1, &[("n", Value::Int(i as i64))])],
                1010 + i,
            );
        }
        let dto = store.get(1).unwrap();
        assert_eq!(dto.stimuli.unwrap().len(), 2);
        assert!(dto.stimuli_truncated);
    }

    fn temp_trace_path(tag: &str) -> std::path::PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "nano-trace-{tag}-{}-{nanos}.ndjson",
            std::process::id()
        ))
    }

    fn sink_cfg(path: std::path::PathBuf) -> sink::SinkConfig {
        sink::SinkConfig {
            path,
            max_bytes: None,
            keep: 5,
            queue_bytes: 16 * 1024 * 1024,
            flush_interval: std::time::Duration::from_millis(20),
            tail: 0,
        }
    }

    fn completed(key: u64) -> Event {
        Event::ProcessInstanceCompleted { instance_key: key }
    }

    fn terminated(key: u64) -> Event {
        Event::ProcessInstanceTerminated {
            instance_key: key,
            terminated_at: 0,
        }
    }

    fn terminating(key: u64) -> Event {
        Event::ProcessInstanceTerminating { instance_key: key }
    }

    #[test]
    fn no_sink_by_default_keeps_finished_in_ring() {
        let store = TraceStore::with_capture(8, 16 * 1024, 16);
        store.ingest(&[&created(1, &[("a", Value::Int(1))])], 1000);
        store.ingest(&[&completed(1)], 1100);
        // Default behaviour: the finished instance stays in the ring and no sink
        // stats exist.
        assert!(store.get(1).is_some());
        assert_eq!(store.list(10).len(), 1);
        assert!(store.sink_stats().is_none());
    }

    #[test]
    fn finished_instance_is_written_once_and_dropped_from_ring() {
        let path = temp_trace_path("one-line");
        let _ = std::fs::remove_file(&path);
        {
            let store = TraceStore::with_sink(8, sink_cfg(path.clone()));
            store.ingest(&[&created(1, &[("amount", Value::Int(5))])], 1000);
            // Still active → still in the ring, not yet written.
            assert!(store.get(1).is_some());
            store.ingest(&[&completed(1)], 1100);
            // Finished → gone from the ring (tail = 0).
            assert!(store.get(1).is_none());
            assert_eq!(store.list(10).len(), 0);
            // Dropping the store flushes and joins the writer.
        }
        let body = std::fs::read_to_string(&path).unwrap();
        let lines: Vec<&str> = body.lines().filter(|l| !l.is_empty()).collect();
        assert_eq!(lines.len(), 1, "exactly one NDJSON line for the instance");
        let parsed: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(parsed["instanceKey"], "1");
        assert_eq!(parsed["outcome"], "completed");
        // Same shape as GET /console/api/traces/{key}: capture fields present.
        assert_eq!(parsed["creationVariables"]["values"]["amount"], 5);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn terminated_instance_is_also_sunk() {
        let path = temp_trace_path("terminated");
        let _ = std::fs::remove_file(&path);
        {
            let store = TraceStore::with_sink(8, sink_cfg(path.clone()));
            store.ingest(&[&created(7, &[])], 1000);
            store.ingest(&[&terminated(7)], 1200);
            assert!(store.get(7).is_none());
        }
        let body = std::fs::read_to_string(&path).unwrap();
        let lines: Vec<&str> = body.lines().filter(|l| !l.is_empty()).collect();
        assert_eq!(lines.len(), 1);
        let parsed: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(parsed["outcome"], "terminated");
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn terminating_then_terminated_sinks_exactly_once() {
        // The deferred-cancellation path (cancel with listeners) emits
        // `ProcessInstanceTerminating` first, then `ProcessInstanceTerminated`
        // once termination completes. The intermediate event must not sink the
        // instance early, and the final one must sink it exactly once.
        let path = temp_trace_path("terminating-terminated");
        let _ = std::fs::remove_file(&path);
        {
            let store = TraceStore::with_sink(8, sink_cfg(path.clone()));
            store.ingest(&[&created(9, &[])], 1000);
            store.ingest(&[&terminating(9)], 1100);
            // Intermediate state: still active, still in the ring, not yet sunk.
            assert!(store.get(9).is_some(), "terminating keeps the instance");
            store.ingest(&[&terminated(9)], 1200);
            assert!(store.get(9).is_none(), "terminated drops the instance");
        }
        let body = std::fs::read_to_string(&path).unwrap();
        let lines: Vec<&str> = body.lines().filter(|l| !l.is_empty()).collect();
        assert_eq!(
            lines.len(),
            1,
            "Terminating then Terminated must produce exactly one NDJSON line"
        );
        let parsed: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(parsed["outcome"], "terminated");
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn tail_keeps_recent_finished_in_ring() {
        let path = temp_trace_path("tail");
        let _ = std::fs::remove_file(&path);
        let mut cfg = sink_cfg(path.clone());
        cfg.tail = 1;
        {
            let store = TraceStore::with_sink(8, cfg);
            store.ingest(&[&created(1, &[])], 1000);
            store.ingest(&[&completed(1)], 1100);
            // Tail = 1 keeps the most-recent finished instance visible.
            assert!(store.get(1).is_some());
            store.ingest(&[&created(2, &[])], 1200);
            store.ingest(&[&completed(2)], 1300);
            // The newer finished instance evicts the older from the tail.
            assert!(store.get(2).is_some());
            assert!(store.get(1).is_none());
        }
        // Both were still written to the file exactly once.
        let body = std::fs::read_to_string(&path).unwrap();
        let lines: Vec<&str> = body.lines().filter(|l| !l.is_empty()).collect();
        assert_eq!(lines.len(), 2);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn active_instances_stay_in_memory_with_sink_on() {
        let path = temp_trace_path("active");
        let _ = std::fs::remove_file(&path);
        {
            let store = TraceStore::with_sink(8, sink_cfg(path.clone()));
            // Two active instances, one finished: only the finished one is sunk.
            store.ingest(&[&created(1, &[])], 1000);
            store.ingest(&[&created(2, &[])], 1010);
            store.ingest(&[&completed(1)], 1100);
            assert!(store.get(1).is_none(), "finished instance dropped");
            assert!(store.get(2).is_some(), "active instance retained");
            assert_eq!(store.list(10).len(), 1);
        }
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn rotation_keeps_bounded_files() {
        let path = temp_trace_path("rotate");
        for i in 0..6 {
            let _ = std::fs::remove_file(format!("{}.{i}", path.display()));
        }
        let _ = std::fs::remove_file(&path);
        {
            let mut cfg = sink_cfg(path.clone());
            cfg.max_bytes = Some(1); // rotate on every subsequent write
            cfg.keep = 2;
            let store = TraceStore::with_sink(8, cfg);
            for k in 1..=4u64 {
                store.ingest(&[&created(k, &[])], 1000 + k);
                store.ingest(&[&completed(k)], 1050 + k);
            }
        }
        // Keep window is honoured: at most `keep` rotated files survive.
        assert!(std::fs::metadata(format!("{}.1", path.display())).is_ok());
        assert!(std::fs::metadata(format!("{}.2", path.display())).is_ok());
        assert!(
            std::fs::metadata(format!("{}.3", path.display())).is_err(),
            "rotated files beyond keep are removed"
        );
        for i in 0..6 {
            let _ = std::fs::remove_file(format!("{}.{i}", path.display()));
        }
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn queue_is_bounded_by_bytes_not_trace_count() {
        // Regression for the memory-bound finding: a count-only queue lets a
        // stalled disk retain ~queue × per-trace-payload bytes (≈64 GiB at the
        // documented defaults). The budget is in *bytes*, so a tiny budget drops
        // traces once their queued serialized size exceeds it — regardless of
        // how few traces that is. Pin a reservation directly on the sink's
        // counter (simulating a stalled writer holding one line), then append:
        // the line must be dropped even though it is the only *message* — the
        // bound is the queued bytes, not the count.
        let path = temp_trace_path("byte-bound");
        let _ = std::fs::remove_file(&path);
        let mut cfg = sink_cfg(path.clone());
        // A budget smaller than a single serialized trace.
        cfg.queue_bytes = 1;
        cfg.flush_interval = std::time::Duration::from_secs(3600); // never flush mid-test
        {
            let store = TraceStore::with_sink(8, cfg);
            // Clone the shared byte counter and release the store lock *before*
            // ingesting — `ingest` re-locks `inner`, so holding it here would
            // deadlock the non-reentrant mutex.
            let queued = {
                let inner = store.inner.lock().unwrap();
                inner.sink.as_ref().unwrap().queued_bytes.clone()
            };
            // Occupy the (1-byte) budget as a stalled writer's pending line
            // would, and hold it until after the append below.
            queued.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            store.ingest(
                &[&created(1, &[("payload", Value::Str("x".repeat(256)))])],
                1000,
            );
            store.ingest(&[&completed(1)], 1100);
            let (_written, dropped, _errors) = store.sink_stats().unwrap();
            assert_eq!(dropped, 1, "trace over an occupied byte budget is dropped");
            queued.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
        }
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn oversized_single_line_admitted_to_empty_queue() {
        // Regression for the lone-oversized-trace finding: the byte budget
        // bounds *backlog*, not one trace's size. A single trace larger than
        // the whole budget must still reach the file when the queue is empty
        // (a healthy writer drains it immediately) — otherwise the largest,
        // most replay-valuable traces (e.g. 1024 stimuli × up-to-16 KiB
        // snapshots ≈ the 16 MiB default budget) would be dropped even with an
        // idle writer. This mirrors the rotation path's `size > 0` exception.
        let path = temp_trace_path("oversized-admit");
        let _ = std::fs::remove_file(&path);
        let mut cfg = sink_cfg(path.clone());
        cfg.queue_bytes = 1; // far smaller than any real trace line
        {
            let store = TraceStore::with_sink(8, cfg);
            store.ingest(
                &[&created(1, &[("payload", Value::Str("x".repeat(256)))])],
                1000,
            );
            store.ingest(&[&completed(1)], 1100);
            // Drop flushes + joins the writer: the oversized line must have
            // been admitted and written, not dropped.
        }
        let body = std::fs::read_to_string(&path).unwrap();
        assert_eq!(
            body.lines().filter(|l| !l.is_empty()).count(),
            1,
            "the lone oversized trace is written exactly once"
        );
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn written_counts_only_after_a_successful_flush() {
        // Regression for the durability-counter finding: `written` must not
        // count a trace merely accepted into the BufWriter. With a long flush
        // interval, a trace sits buffered and `written` stays 0 until the flush
        // (here, the shutdown flush on drop) publishes it.
        let path = temp_trace_path("written-after-flush");
        let _ = std::fs::remove_file(&path);
        let mut cfg = sink_cfg(path.clone());
        cfg.flush_interval = std::time::Duration::from_secs(3600); // no periodic flush
        {
            let store = TraceStore::with_sink(8, cfg);
            store.ingest(&[&created(1, &[])], 1000);
            store.ingest(&[&completed(1)], 1100);
            // Let the writer receive (but not flush) the line.
            std::thread::sleep(std::time::Duration::from_millis(150));
            let (written, _dropped, _errors) = store.sink_stats().unwrap();
            assert_eq!(
                written, 0,
                "buffered-but-unflushed trace is not yet counted as written"
            );
            // Dropping the store flushes + joins: now it is written.
        }
        let body = std::fs::read_to_string(&path).unwrap();
        assert_eq!(body.lines().filter(|l| !l.is_empty()).count(), 1);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn flush_fires_on_absolute_deadline_despite_continuous_arrivals() {
        // Regression for the flush-starvation finding: a relative recv_timeout
        // restarts on every arrival, so a queue receiving at least one trace per
        // interval never flushes. The absolute deadline must flush even when
        // arrivals are more frequent than the interval.
        let path = temp_trace_path("absolute-deadline");
        let _ = std::fs::remove_file(&path);
        let mut cfg = sink_cfg(path.clone());
        cfg.flush_interval = std::time::Duration::from_millis(80);
        {
            let store = TraceStore::with_sink(64, cfg);
            // Send traces faster than the flush interval for several intervals.
            for k in 1..=40u64 {
                store.ingest(&[&created(k, &[])], 1000 + k);
                store.ingest(&[&completed(k)], 1050 + k);
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            // Continuous arrivals at 10 ms ≪ 80 ms interval. With a relative
            // timeout nothing would have flushed yet; with the absolute deadline
            // at least one flush has fired, so `written` is already non-zero
            // before shutdown.
            let (written, _dropped, _errors) = store.sink_stats().unwrap();
            assert!(
                written > 0,
                "absolute deadline flushes even under continuous arrivals (written={written})"
            );
        }
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn rotation_is_prospective_not_just_at_cap() {
        // Regression for the rotation off-by-one: a file just below the cap must
        // rotate *before* accepting a trace that would push it over, so a
        // segment never exceeds max_bytes by a whole trace. Use a cap larger
        // than one line but smaller than two.
        let path = temp_trace_path("prospective");
        for i in 0..4 {
            let _ = std::fs::remove_file(format!("{}.{i}", path.display()));
        }
        let _ = std::fs::remove_file(&path);
        // First, measure one line's size with no rotation.
        let line_len = {
            let p = temp_trace_path("prospective-measure");
            let _ = std::fs::remove_file(&p);
            {
                let store = TraceStore::with_sink(8, sink_cfg(p.clone()));
                store.ingest(&[&created(1, &[])], 1000);
                store.ingest(&[&completed(1)], 1100);
            }
            let n = std::fs::metadata(&p).unwrap().len();
            let _ = std::fs::remove_file(&p);
            n
        };
        {
            let mut cfg = sink_cfg(path.clone());
            // Cap fits ~1.5 lines: the second line must trigger rotation *before*
            // being appended, so segment 1 holds exactly one line.
            cfg.max_bytes = Some(line_len + line_len / 2);
            cfg.keep = 3;
            let store = TraceStore::with_sink(8, cfg);
            for k in 1..=3u64 {
                store.ingest(&[&created(k, &[])], 1000 + k);
                store.ingest(&[&completed(k)], 1050 + k);
            }
        }
        // Rotation happened (a .1 segment exists) ...
        assert!(
            std::fs::metadata(format!("{}.1", path.display())).is_ok(),
            "prospective rotation produced a rotated segment"
        );
        // ... and no single segment exceeds the cap by a whole extra line: the
        // rotated segment holds one line, not two.
        let seg1 = std::fs::metadata(format!("{}.1", path.display()))
            .unwrap()
            .len();
        assert!(
            seg1 <= line_len + 1,
            "rotated segment holds one line ({seg1} <= {}), not an over-cap append",
            line_len + 1
        );
        for i in 0..4 {
            let _ = std::fs::remove_file(format!("{}.{i}", path.display()));
        }
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn oversized_single_line_goes_to_fresh_segment() {
        // The prospective check must allow a single line larger than the cap
        // into an empty segment (size == 0), otherwise it would spin on
        // rotation forever and never write.
        let path = temp_trace_path("oversized-line");
        for i in 0..4 {
            let _ = std::fs::remove_file(format!("{}.{i}", path.display()));
        }
        let _ = std::fs::remove_file(&path);
        {
            let mut cfg = sink_cfg(path.clone());
            cfg.max_bytes = Some(8); // far smaller than any real trace line
            cfg.keep = 2;
            let store = TraceStore::with_sink(8, cfg);
            store.ingest(&[&created(1, &[])], 1000);
            store.ingest(&[&completed(1)], 1100);
        }
        // The oversized line was still written exactly once (to a fresh segment).
        let mut total = 0;
        for cand in [
            path.clone(),
            std::path::PathBuf::from(format!("{}.1", path.display())),
            std::path::PathBuf::from(format!("{}.2", path.display())),
        ] {
            if let Ok(body) = std::fs::read_to_string(&cand) {
                total += body.lines().filter(|l| !l.is_empty()).count();
            }
        }
        assert_eq!(
            total, 1,
            "the single oversized line is written exactly once"
        );
        for i in 0..4 {
            let _ = std::fs::remove_file(format!("{}.{i}", path.display()));
        }
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn capacity_eviction_retires_finished_tail_before_active() {
        // Regression for the active-eviction finding: with the sink on, an
        // *active* instance must never be evicted to make room — its terminal
        // event would then find no DTO and emit no NDJSON line. Retention
        // pressure must fall on the already-durable finished tail first.
        let path = temp_trace_path("evict-tail-first");
        let _ = std::fs::remove_file(&path);
        let mut cfg = sink_cfg(path.clone());
        cfg.tail = 4; // keep finished instances in the ring
        {
            // Capacity 2: one finished (tailed) + one active fill the ring.
            let store = TraceStore::with_sink(2, cfg);
            store.ingest(&[&created(1, &[])], 1000);
            store.ingest(&[&completed(1)], 1010); // finished, tailed (durable)
            store.ingest(&[&created(2, &[])], 1020); // active
            assert!(store.get(1).is_some() && store.get(2).is_some());
            // A third insert exceeds capacity: the durable finished tail (1) is
            // retired, NOT the active instance (2).
            store.ingest(&[&created(3, &[])], 1030);
            assert!(store.get(1).is_none(), "oldest finished-tail entry retired");
            assert!(store.get(2).is_some(), "active instance is never evicted");
            assert!(store.get(3).is_some());
        }
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn active_instance_survives_capacity_and_still_sinks() {
        // Companion to the above: an active instance that would previously have
        // been evicted over capacity must survive to its terminal event and be
        // written to the file exactly once.
        let path = temp_trace_path("active-survives");
        let _ = std::fs::remove_file(&path);
        let mut cfg = sink_cfg(path.clone());
        cfg.tail = 4;
        {
            let store = TraceStore::with_sink(2, cfg);
            store.ingest(&[&created(1, &[])], 1000);
            store.ingest(&[&completed(1)], 1010); // durable tail
            store.ingest(&[&created(2, &[])], 1020); // active
            store.ingest(&[&created(3, &[])], 1030); // over capacity → retires 1
            // The still-active instance 2 finishes and must sink.
            store.ingest(&[&completed(2)], 1040);
        }
        let body = std::fs::read_to_string(&path).unwrap();
        let lines: Vec<&str> = body.lines().filter(|l| !l.is_empty()).collect();
        assert_eq!(lines.len(), 2, "both finished instances are sunk");
        let keys: Vec<String> = lines
            .iter()
            .map(|l| {
                serde_json::from_str::<serde_json::Value>(l).unwrap()["instanceKey"]
                    .as_str()
                    .unwrap()
                    .to_string()
            })
            .collect();
        assert!(keys.iter().any(|k| k == "1"), "keys={keys:?}");
        assert!(keys.iter().any(|k| k == "2"), "active instance 2 was sunk");
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn terminal_event_for_untracked_instance_does_not_advance_tail() {
        // Regression for the phantom-tail finding: a terminal event for an
        // instance the ring no longer holds (duplicate terminal, or one evicted
        // after a restart) must not push a phantom key onto `finished_tail` —
        // the phantom would evict a genuinely retained recent trace.
        let path = temp_trace_path("phantom-tail");
        let _ = std::fs::remove_file(&path);
        let mut cfg = sink_cfg(path.clone());
        cfg.tail = 1;
        {
            let store = TraceStore::with_sink(8, cfg);
            store.ingest(&[&created(1, &[])], 1000);
            store.ingest(&[&completed(1)], 1010); // finished, tail = [1]
            assert!(store.get(1).is_some());
            // A terminal event for an instance never seen (or already gone).
            store.ingest(&[&completed(999)], 1020);
            // The phantom key must not have evicted the real retained trace.
            assert!(
                store.get(1).is_some(),
                "phantom terminal must not evict the retained finished trace"
            );
        }
        // Only the genuinely finished instance was written.
        let body = std::fs::read_to_string(&path).unwrap();
        assert_eq!(body.lines().filter(|l| !l.is_empty()).count(), 1);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn duplicate_terminal_sinks_exactly_once() {
        // A duplicate terminal event for an already-sunk (tail = 0) instance is
        // untracked: it must not produce a second NDJSON line.
        let path = temp_trace_path("dup-terminal");
        let _ = std::fs::remove_file(&path);
        {
            let store = TraceStore::with_sink(8, sink_cfg(path.clone())); // tail = 0
            store.ingest(&[&created(1, &[])], 1000);
            store.ingest(&[&completed(1)], 1010);
            store.ingest(&[&completed(1)], 1020); // duplicate terminal
        }
        let body = std::fs::read_to_string(&path).unwrap();
        assert_eq!(
            body.lines().filter(|l| !l.is_empty()).count(),
            1,
            "a duplicate terminal sinks the instance exactly once"
        );
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn duplicate_terminal_with_console_tail_sinks_exactly_once() {
        // Regression for the exactly-once gap with console retention enabled:
        // with `tail > 0` the first terminal leaves the instance in `instances`
        // (retained for the console), so a duplicate terminal must NOT re-sink
        // its DTO nor push its key onto `finished_tail` a second time.
        let path = temp_trace_path("dup-terminal-tail");
        let _ = std::fs::remove_file(&path);
        {
            let mut cfg = sink_cfg(path.clone());
            cfg.tail = 2;
            let store = TraceStore::with_sink(8, cfg);
            store.ingest(&[&created(1, &[])], 1000);
            store.ingest(&[&completed(1)], 1010); // finished, tail = [1]
            assert!(store.get(1).is_some(), "retained in the console tail");
            store.ingest(&[&completed(1)], 1020); // duplicate terminal
            store.ingest(&[&terminated(1)], 1030); // and a differently-typed one
            assert!(
                store.get(1).is_some(),
                "duplicate terminals must not evict the retained trace"
            );
        }
        let body = std::fs::read_to_string(&path).unwrap();
        assert_eq!(
            body.lines().filter(|l| !l.is_empty()).count(),
            1,
            "a duplicate terminal with a nonzero tail still sinks exactly once"
        );
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn duplicate_terminal_does_not_mutate_retained_console_trace() {
        // Regression for the console/durable divergence finding: with a nonzero
        // console tail the first terminal sinks the DTO durably but leaves the
        // trace in `instances` for the console. A later duplicate terminal must
        // NOT re-stamp its `ended_at`/`outcome`, or the console view would drift
        // away from the immutable durable NDJSON record.
        let path = temp_trace_path("dup-terminal-no-mutate");
        let _ = std::fs::remove_file(&path);
        let mut cfg = sink_cfg(path.clone());
        cfg.tail = 2;
        let store = TraceStore::with_sink(8, cfg);
        store.ingest(&[&created(1, &[])], 1000);
        store.ingest(&[&completed(1)], 1010); // first terminal: sunk at 1010
        let first = store.get(1).expect("retained in the console tail");
        assert_eq!(first.ended_at, Some(1010));
        assert_eq!(first.outcome, "completed");

        // A duplicate completion AND a differently-typed terminal, both later.
        store.ingest(&[&completed(1)], 1020);
        store.ingest(&[&terminated(1)], 1030);
        let after = store.get(1).expect("still retained");
        assert_eq!(
            after.ended_at,
            Some(1010),
            "duplicate terminal must not re-stamp the retained console end time"
        );
        assert_eq!(
            after.duration_ms, first.duration_ms,
            "duplicate terminal must not change the retained duration"
        );
        assert_eq!(
            after.outcome, "completed",
            "a later Terminated must not flip the already-finalized outcome"
        );
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    #[cfg(unix)]
    fn rotate_aborts_before_touching_active_when_shift_fails() {
        // Regression for the rotation finding: if shifting an intermediate
        // segment fails, the active file must NOT be renamed onto `.1` — on
        // platforms where `rename` replaces the destination that would
        // overwrite the newest rotated segment. Force every shift to fail by
        // making the containing directory read-only (no write permission →
        // `rename` returns EACCES), then assert the active file is untouched.
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!(
            "nano-trace-rotate-abort-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let active = dir.join("trace.ndjson");
        std::fs::write(&active, b"active\n").unwrap();
        std::fs::write(dir.join("trace.ndjson.1"), b"one\n").unwrap();
        std::fs::write(dir.join("trace.ndjson.2"), b"two\n").unwrap();
        // Read-only directory: no segment can be renamed within it.
        let mut perms = std::fs::metadata(&dir).unwrap().permissions();
        perms.set_mode(0o555);
        std::fs::set_permissions(&dir, perms).unwrap();

        let res = sink::rotate(&active, 5);

        // A read-only directory only blocks `rename` for a non-root user; root
        // bypasses the permission check. Detect that by probing whether a write
        // is still possible — while the mode is still 0o555, before restoring —
        // and skip if so. (Probing after the restore would always succeed and
        // skip the assertions for every user.)
        let probe = dir.join(".probe");
        let still_writable = std::fs::write(&probe, b"x").is_ok();
        let _ = std::fs::remove_file(&probe);

        // Restore writability before any assertion (and before the early return)
        // so cleanup cannot leave a read-only temp dir behind.
        let mut perms = std::fs::metadata(&dir).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&dir, perms).unwrap();

        if still_writable {
            let _ = std::fs::remove_dir_all(&dir);
            return;
        }
        assert!(
            res.is_err(),
            "a failed intermediate shift aborts rotation (got {res:?})"
        );
        assert!(
            active.exists(),
            "the active file is left in place when a shift fails"
        );
        assert_eq!(
            std::fs::read_to_string(dir.join("trace.ndjson.1")).unwrap(),
            "one\n",
            "the newest rotated segment is not overwritten"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    // --- #1739: the message payload is read from the event ------------------

    fn stimulus_values(s: &StimulusDto) -> Option<serde_json::Value> {
        s.variables.as_ref().and_then(|v| v.values.clone())
    }

    /// Drive a real engine and feed every command's events to the store, so the
    /// tests exercise the engine's actual emission order, not a hand-written one.
    struct Run {
        engine: nanobpmn_engine_core::Engine,
        store: TraceStore,
        now: u64,
    }

    impl Run {
        fn new(def: nanobpmn_engine_core::ProcessDefinition) -> Self {
            let mut run = Run {
                engine: nanobpmn_engine_core::Engine::new(),
                store: TraceStore::with_capture(8, 16 * 1024, 1024),
                now: 1000,
            };
            run.cmd(nanobpmn_engine_core::Command::DeployProcess(def));
            run
        }
        fn cmd(&mut self, c: nanobpmn_engine_core::Command) -> Vec<Event> {
            self.now += 10;
            let evs = self.engine.apply_command_at(c, self.now).unwrap();
            let refs: Vec<&Event> = evs.iter().collect();
            self.store.ingest(&refs, self.now);
            evs
        }
        fn create(&mut self, process_id: &str) -> u64 {
            let evs = self.cmd(nanobpmn_engine_core::Command::CreateInstance {
                process_id: process_id.into(),
                variables: [("orderId".to_string(), Value::Str("A".into()))].into(),
                tags: Vec::new(),
                business_id: None,
                process_definition_key: None,
                version: None,
            });
            evs.iter()
                .find_map(|e| match e {
                    Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
                    _ => None,
                })
                .unwrap()
        }
        fn correlate(&mut self, name: &str, vars: &[(&str, Value)]) {
            self.cmd(nanobpmn_engine_core::Command::CorrelateMessage {
                synchronous_correlation: false,
                message_name: name.into(),
                correlation_key: "A".into(),
                variables: vars
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.clone()))
                    .collect(),
                business_id: None,
                message_key: None,
                time_to_live: None,
                message_id: None,
                deadline: None,
            });
        }
        fn set(&mut self, instance_key: u64, vars: &[(&str, Value)]) {
            self.cmd(nanobpmn_engine_core::Command::SetVariables {
                scope_key: instance_key,
                variables: vars
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.clone()))
                    .collect(),
                local: false,
            });
        }
        fn stimuli(&self, instance_key: u64) -> Vec<StimulusDto> {
            self.store.get(instance_key).unwrap().stimuli.unwrap()
        }
    }

    fn boundary_process(interrupting: bool) -> nanobpmn_engine_core::ProcessDefinition {
        let b = nanobpmn_engine_core::ProcessBuilder::new("p")
            .start_event("start")
            .service_task("charge", "payment");
        let b = if interrupting {
            b.message_boundary_event("onMsg", "charge", "msg", "orderId")
        } else {
            b.non_interrupting_message_boundary_event("onMsg", "charge", "msg", "orderId")
        };
        b.end_event("done")
            .end_event("handled")
            .connect("start", "charge")
            .connect("charge", "done")
            .connect("onMsg", "handled")
            .build()
            .unwrap()
    }

    fn kinds(stimuli: &[StimulusDto]) -> Vec<&'static str> {
        stimuli.iter().map(|s| s.kind).collect()
    }

    #[test]
    fn interrupting_boundary_payload_is_read_from_the_event_not_an_overlapping_write() {
        let mut run = Run::new(boundary_process(true));
        let ik = run.create("p");
        // An external write to the payload's key just before the message.
        run.set(ik, &[("reason", Value::Str("pre".into()))]);
        run.correlate("msg", &[("reason", Value::Str("fraud".into()))]);
        let stimuli = run.stimuli(ik);
        let msg: Vec<_> = stimuli.iter().filter(|s| s.kind == "message").collect();
        assert_eq!(msg.len(), 1, "one message stimulus: {:?}", kinds(&stimuli));
        assert_eq!(
            stimulus_values(msg[0]),
            Some(serde_json::json!({"reason": "fraud"})),
            "the payload is the message's own, not a neighbouring write"
        );
        assert_eq!(msg[0].reference.as_deref(), Some("charge"));
    }

    #[test]
    fn payload_less_message_does_not_claim_a_later_write() {
        let mut run = Run::new(boundary_process(false));
        let ik = run.create("p");
        run.correlate("msg", &[]);
        run.set(ik, &[("note", Value::Str("later".into()))]);
        let stimuli = run.stimuli(ik);
        assert_eq!(kinds(&stimuli), ["message", "variablesSet"]);
        assert_eq!(stimulus_values(&stimuli[0]), None, "payload-less message");
        assert_eq!(
            stimulus_values(&stimuli[1]),
            Some(serde_json::json!({"note": "later"}))
        );
    }

    #[test]
    fn non_interrupting_boundary_payloads_are_read_from_each_event() {
        let mut run = Run::new(boundary_process(false));
        let ik = run.create("p");
        run.correlate("msg", &[("n", Value::Int(1))]);
        run.correlate("msg", &[("n", Value::Int(2))]);
        let stimuli = run.stimuli(ik);
        let msgs: Vec<_> = stimuli
            .iter()
            .filter(|s| s.kind == "message")
            .map(stimulus_values)
            .collect();
        assert_eq!(
            msgs,
            [
                Some(serde_json::json!({"n": 1})),
                Some(serde_json::json!({"n": 2}))
            ],
            "each correlation carries its own payload: {:?}",
            kinds(&stimuli)
        );
    }

    #[test]
    fn terminal_root_state_is_recorded_separately_from_stimuli() {
        let mut run = Run::new(boundary_process(true));
        let ik = run.create("p");
        run.correlate("msg", &[("reason", Value::Str("fraud".into()))]);
        let dto = run.store.get(ik).unwrap();
        assert_eq!(dto.outcome, "completed");
        let terminal = dto
            .terminal_variables
            .and_then(|v| v.values)
            .expect("terminal root state");
        assert_eq!(terminal["orderId"], serde_json::json!("A"));
        // The interrupting boundary's payload is local to the boundary and
        // propagated to the process scope on its completion (Zeebe parity).
        assert_eq!(terminal["reason"], serde_json::json!("fraud"));
    }

    /// Class guard (#1739): the trace store must never reconstruct a message
    /// payload from variable writes. A payload-less `MessageCorrelated`
    /// immediately followed by a write keeps an EMPTY payload; the write is its
    /// own stimulus.
    #[test]
    fn message_payload_is_never_reconstructed_from_variable_writes() {
        let store = TraceStore::with_capture(8, 16 * 1024, 1024);
        store.ingest(&[&created(1, &[])], 1000);
        store.ingest(
            &[
                &Event::MessageCorrelated {
                    subscription_key: 5,
                    message_key: 6,
                    instance_key: 1,
                    element_instance_key: 3,
                    element_id: "catch".into(),
                    variables: BTreeMap::new(),
                    boundary_element_id: None,
                },
                &vars_updated(1, &[("x", Value::Int(1))]),
            ],
            1010,
        );
        let stimuli = store.get(1).unwrap().stimuli.unwrap();
        assert_eq!(kinds(&stimuli), ["message", "variablesSet"]);
        assert_eq!(stimulus_values(&stimuli[0]), None);
    }

    /// Class guard (#1759): a root-state history interrupted by a capture
    /// toggle is incomplete, so no terminal snapshot may publish stale values —
    /// even after capture is re-enabled.
    #[test]
    fn interrupted_capture_publishes_no_stale_terminal_state() {
        let store = TraceStore::with_capture(8, 16 * 1024, 1024);
        store.ingest(&[&created(1, &[("x", Value::Int(0))])], 1000);
        store.set_capture(Some(false), None);
        store.ingest(&[&vars_updated(1, &[("x", Value::Int(1))])], 1010);
        store.set_capture(Some(true), None);
        store.ingest(&[&vars_updated(1, &[("y", Value::Int(2))])], 1020);
        store.ingest(&[&completed(1)], 1030);
        assert!(store.get(1).unwrap().terminal_variables.is_none());
    }

    /// Sibling (#1759): an instance created while capture was off has no root
    /// baseline; enabling capture mid-flight must not build a partial terminal.
    #[test]
    fn capture_enabled_mid_instance_publishes_no_partial_terminal_state() {
        let store = TraceStore::new(8);
        store.ingest(&[&created(1, &[("x", Value::Int(0))])], 1000);
        store.set_capture(Some(true), None);
        store.ingest(&[&vars_updated(1, &[("y", Value::Int(2))])], 1010);
        store.ingest(&[&completed(1)], 1020);
        assert!(store.get(1).unwrap().terminal_variables.is_none());
    }
}

/// #3611: a signal recipient's output can be staged in chunks
/// (`SignalOutputStaged`) and applied only on its `SignalOutputCommitted`.
/// The trace's variable snapshots must then equal the unbounded delivery's.
#[cfg(test)]
mod staged_signal_output_tests {
    use std::collections::BTreeMap;

    use nanobpmn_engine_core::{Command, Engine, Event, IoMapping, Mapping, ProcessBuilder, Value};

    use super::{InstanceTraceDto, TraceStore};

    /// Runs one broadcast to completion under `budget`; `replay_twice`
    /// re-ingests every batch (an overlapping exporter replay).
    fn run(budget: u64, replay_twice: bool) -> (InstanceTraceDto, usize) {
        run_with(budget, replay_twice, false)
    }

    /// As [`run`]; `replay_prefix` re-ingests the whole journal from
    /// position 1 at the end (a full-prefix exporter replay).
    fn run_with(budget: u64, replay_twice: bool, replay_prefix: bool) -> (InstanceTraceDto, usize) {
        let mut journal: Vec<Event> = Vec::new();
        let outputs = (0..12)
            .map(|i| Mapping {
                source: "=blob".into(),
                target: format!("copy{i}"),
            })
            .collect();
        let def = ProcessBuilder::new("p")
            .start_event("s")
            .signal_intermediate_catch_event("await", "go")
            .end_event("e")
            .connect("s", "await")
            .connect("await", "e")
            .with_io(
                "await",
                IoMapping {
                    inputs: Vec::new(),
                    outputs,
                },
            )
            .build()
            .unwrap();
        let mut engine = Engine::new();
        engine.set_fanout_byte_budget(budget);
        let store = TraceStore::with_capture(8, 4 << 20, 1024);
        let mut staged = 0;
        let mut feed = |evs: Vec<Event>, store: &TraceStore| {
            staged += evs
                .iter()
                .filter(|e| matches!(e, Event::SignalOutputStaged { .. }))
                .count();
            let refs: Vec<&Event> = evs.iter().collect();
            let base = cursor(store);
            journal.extend(evs.iter().cloned());
            store.ingest(&refs, 1);
            if replay_twice {
                // The replay carries the batch's original positions.
                store.ingest_at(0, &refs, base, 1);
            }
        };
        feed(
            engine.apply_command(Command::DeployProcess(def)).unwrap(),
            &store,
        );
        let blob = BTreeMap::from([("blob".to_owned(), Value::Str("x".repeat(40_000)))]);
        let created = engine
            .apply_command(Command::create_instance_with("p", blob))
            .unwrap();
        let ik = created
            .iter()
            .find_map(|e| match e {
                Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
                _ => None,
            })
            .unwrap();
        feed(created, &store);
        feed(
            engine
                .apply_command(Command::BroadcastSignal {
                    signal_name: "go".into(),
                    variables: BTreeMap::new(),
                    signal_key: None,
                })
                .unwrap(),
            &store,
        );
        while let Some(key) = engine.pending_fanout_keys().first().copied() {
            feed(
                engine
                    .apply_command(Command::ContinueFanout { key })
                    .unwrap(),
                &store,
            );
        }
        if replay_prefix {
            let refs: Vec<&Event> = journal.iter().collect();
            store.ingest_at(0, &refs, 0, 1);
        }
        (store.get(ik).unwrap(), staged)
    }

    fn terminal(t: &InstanceTraceDto) -> Option<serde_json::Value> {
        t.terminal_variables.as_ref().and_then(|v| v.values.clone())
    }

    fn stimuli(t: &InstanceTraceDto) -> Vec<(&'static str, Option<serde_json::Value>)> {
        t.stimuli
            .iter()
            .flatten()
            .map(|s| (s.kind, s.variables.as_ref().and_then(|v| v.values.clone())))
            .collect()
    }

    #[test]
    fn committed_staged_output_matches_the_unbounded_trace() {
        let (baseline, none) = run(u64::MAX, false);
        assert_eq!(none, 0, "the baseline is unstaged");
        let terminal_base = terminal(&baseline);
        assert!(
            terminal_base
                .as_ref()
                .is_some_and(|v| v.get("copy11").is_some()),
            "the baseline captures the outputs: {terminal_base:?}"
        );
        for replay_twice in [false, true] {
            let (staged, chunks) = run(100_000, replay_twice);
            assert!(chunks >= 2, "the output is staged in several chunks");
            assert_eq!(terminal(&staged), terminal_base, "replay={replay_twice}");
            assert_eq!(
                stimuli(&staged),
                stimuli(&baseline),
                "replay={replay_twice}"
            );
            assert_eq!(staged.outcome, baseline.outcome);
            assert_eq!(staged.path, baseline.path);
        }
    }

    /// #4072: an incident raised after the commit snapshots the variables the
    /// failing element saw. With a staged output those are the committed
    /// values, exactly as in the unbounded delivery's trace.
    #[test]
    fn an_incident_after_the_commit_snapshots_the_committed_values() {
        let trace = |budget: u64| -> (InstanceTraceDto, usize) {
            let outputs = (0..12)
                .map(|i| Mapping {
                    source: "=blob".into(),
                    target: format!("copy{i}"),
                })
                .collect();
            // No condition holds at the gateway, so it raises an incident.
            let def = ProcessBuilder::new("p")
                .start_event("s")
                .signal_intermediate_catch_event("await", "go")
                .exclusive_gateway("gw")
                .end_event("e")
                .connect("s", "await")
                .connect("await", "gw")
                .connect_when("gw", "e", "=copy0 = \"other\"")
                .with_io(
                    "await",
                    IoMapping {
                        inputs: Vec::new(),
                        outputs,
                    },
                )
                .build()
                .unwrap();
            let mut engine = Engine::new();
            engine.set_fanout_byte_budget(budget);
            let store = TraceStore::with_capture(8, 4 << 20, 1024);
            let mut journal = engine.apply_command(Command::DeployProcess(def)).unwrap();
            let blob = BTreeMap::from([("blob".to_owned(), Value::Str("x".repeat(40_000)))]);
            journal.extend(
                engine
                    .apply_command(Command::create_instance_with("p", blob))
                    .unwrap(),
            );
            journal.extend(
                engine
                    .apply_command(Command::BroadcastSignal {
                        signal_name: "go".into(),
                        variables: BTreeMap::new(),
                        signal_key: None,
                    })
                    .unwrap(),
            );
            while let Some(key) = engine.pending_fanout_keys().first().copied() {
                journal.extend(
                    engine
                        .apply_command(Command::ContinueFanout { key })
                        .unwrap(),
                );
            }
            let ik = journal
                .iter()
                .find_map(|e| match e {
                    Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
                    _ => None,
                })
                .unwrap();
            let chunks = journal
                .iter()
                .filter(|e| matches!(e, Event::SignalOutputStaged { .. }))
                .count();
            store.ingest(&journal.iter().collect::<Vec<_>>(), 1);
            (store.get(ik).unwrap(), chunks)
        };
        let incidents = |t: &InstanceTraceDto| -> Vec<(String, String, serde_json::Value)> {
            t.incidents
                .iter()
                .map(|i| {
                    let values = i.variables.as_ref().and_then(|v| v.values.clone());
                    (
                        i.element_id.clone(),
                        i.kind.clone(),
                        values.expect("the incident snapshots its variables"),
                    )
                })
                .collect()
        };
        let (baseline, none) = trace(u64::MAX);
        assert_eq!(none, 0, "the baseline is unstaged");
        let want = incidents(&baseline);
        assert_eq!(want.len(), 1);
        assert!(
            want[0].2.get("copy11").is_some(),
            "the outputs are captured"
        );
        let (staged, chunks) = trace(100_000);
        assert!(chunks >= 2, "the output is staged in several chunks");
        assert!(incidents(&staged) == want, "the committed values are shown");
    }

    /// A full-prefix replay re-delivers `ProcessInstanceCreated` (variables
    /// before the output) with the staged chunks and commit at their original
    /// positions. Every already-folded position is fenced, not only the staged
    /// ones, so the replayed creation cannot reset the committed variables.
    #[test]
    fn full_prefix_replay_keeps_the_committed_terminal_state() {
        let (baseline, _) = run(u64::MAX, false);
        for budget in [u64::MAX, 100_000] {
            let (replayed, _) = run_with(budget, false, true);
            assert_eq!(terminal(&replayed), terminal(&baseline), "budget={budget}");
            assert_eq!(stimuli(&replayed), stimuli(&baseline), "budget={budget}");
            assert_eq!(replayed.path, baseline.path, "budget={budget}");
        }
    }

    /// A trace store holding one live instance, plus its key.
    fn live_instance(capture: bool) -> (TraceStore, u64) {
        let (store, _, ik) = live_instance_in(capture, 8);
        (store, ik)
    }

    fn live_instance_in(capture: bool, capacity: usize) -> (TraceStore, Engine, u64) {
        let def = ProcessBuilder::new("p")
            .start_event("s")
            .signal_intermediate_catch_event("await", "go")
            .end_event("e")
            .connect("s", "await")
            .connect("await", "e")
            .build()
            .unwrap();
        let mut engine = Engine::new();
        let store = if capture {
            TraceStore::with_capture(capacity, 4 << 20, 1024)
        } else {
            TraceStore::new(capacity)
        };
        let deployed = engine.apply_command(Command::DeployProcess(def)).unwrap();
        store.ingest(&deployed.iter().collect::<Vec<_>>(), 1);
        let created = engine
            .apply_command(Command::create_instance_with("p", BTreeMap::new()))
            .unwrap();
        let ik = created
            .iter()
            .find_map(|e| match e {
                Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
                _ => None,
            })
            .unwrap();
        store.ingest(&created.iter().collect::<Vec<_>>(), 1);
        (store, engine, ik)
    }

    const SUB: u64 = 9_000;

    /// `value` for variable `v`, staged in two chunks of generation `gen`.
    fn generation(ik: u64, generation: u64, value: &str) -> (Event, Event, Event) {
        let record = Event::VariablesUpdated {
            instance_key: ik,
            variables: BTreeMap::from([("v".to_owned(), Value::Str(value.to_owned()))]),
        };
        let tokens = nanobpmn_engine_core::staged_output::encode(&[record], 4).unwrap();
        let mid = tokens.len() / 2;
        assert!(mid > 0, "the output spans two chunks");
        let stage = |seq: u64, tokens: Vec<_>| Event::SignalOutputStaged {
            instance_key: ik,
            subscription_key: SUB,
            signal_key: generation,
            seq,
            now_ms: 0,
            rng_state: 0,
            tokens,
        };
        (
            stage(0, tokens[..mid].to_vec()),
            stage(1, tokens[mid..].to_vec()),
            Event::SignalOutputCommitted {
                instance_key: ik,
                subscription_key: SUB,
                signal_key: generation,
            },
        )
    }

    fn current(store: &TraceStore, ik: u64) -> Option<BTreeMap<String, Value>> {
        let inner = store.inner.lock().unwrap();
        inner.instances.get(&ik).unwrap().current_variables.clone()
    }

    fn cursor(store: &TraceStore) -> u64 {
        store
            .inner
            .lock()
            .unwrap()
            .cursors
            .get(&0)
            .copied()
            .unwrap_or(0)
    }

    fn buffered(store: &TraceStore) -> usize {
        let inner = store.inner.lock().unwrap();
        inner.staged_signal.values().map(|s| s.chunks.len()).sum()
    }

    /// A replay of generation A's stage and commit, overlapping B's buffered
    /// chunks, must neither discard B's suffix nor re-apply A's output.
    #[test]
    fn a_replayed_earlier_generation_never_touches_the_live_buffer() {
        let (store, ik) = live_instance(true);
        let (a0, a1, a_commit) = generation(ik, 10, "from-a");
        let (b0, b1, b_commit) = generation(ik, 20, "from-b");
        let base = cursor(&store);
        store.ingest(&[&a0, &a1, &a_commit, &b0, &b1], 1);
        // The overlapping replay: A's whole generation, then B's chunk 0.
        store.ingest_at(0, &[&a0, &a1, &a_commit, &b0], base, 1);
        assert_eq!(buffered(&store), 2, "B's chunks survive the replay");
        // B's commit follows the five originally folded records.
        store.ingest_at(0, &[&b_commit], base + 5, 1);
        let vars = current(&store, ik).expect("a complete output is published");
        assert_eq!(vars.get("v"), Some(&Value::Str("from-b".into())));
        // A replayed commit after B's commit does not roll the value back.
        store.ingest_at(0, &[&a0, &a1, &a_commit, &b0, &b1, &b_commit], base, 1);
        let vars = current(&store, ik).unwrap();
        assert_eq!(vars.get("v"), Some(&Value::Str("from-b".into())));
    }

    /// Journal positions are partition-local: partition A folding positions
    /// 1..n must not fence partition B's fresh positions 1..n as replays
    /// (instance creation and staged output commits alike).
    #[test]
    fn partitions_keep_separate_journal_cursors() {
        let def = ProcessBuilder::new("p")
            .start_event("s")
            .signal_intermediate_catch_event("await", "go")
            .end_event("e")
            .connect("s", "await")
            .connect("await", "e")
            .build()
            .unwrap();
        let store = TraceStore::with_capture(8, 4 << 20, 1024);
        let fold = |partition: u64| {
            let mut engine = Engine::with_partition(partition);
            let mut evs = engine
                .apply_command(Command::DeployProcess(def.clone()))
                .unwrap();
            evs.extend(
                engine
                    .apply_command(Command::create_instance_with("p", BTreeMap::new()))
                    .unwrap(),
            );
            let ik = evs
                .iter()
                .find_map(|e| match e {
                    Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
                    _ => None,
                })
                .unwrap();
            let refs: Vec<&Event> = evs.iter().collect();
            store.ingest_at(partition, &refs, 0, 1);
            (ik, evs.len() as u64)
        };
        let (ik1, n1) = fold(1);
        let (ik2, n2) = fold(2);
        assert_ne!(ik1, ik2);
        assert!(
            store.otel(ik1).is_some(),
            "partition 1's instance is traced"
        );
        assert!(
            store.otel(ik2).is_some(),
            "partition 2's instance is traced"
        );
        // Interleave staged outputs: partition 1 first, at higher positions.
        let (a0, a1, a_commit) = generation(ik1, 10, "from-1");
        store.ingest_at(1, &[&a0, &a1, &a_commit], n1, 1);
        // Subscription keys are global (partition-minted), so partition 2's
        // subscription is a different one.
        let resub = |mut e: Event| {
            match &mut e {
                Event::SignalOutputStaged {
                    subscription_key, ..
                }
                | Event::SignalOutputCommitted {
                    subscription_key, ..
                } => *subscription_key = SUB + 1,
                _ => {}
            }
            e
        };
        let (b0, b1, b_commit) = generation(ik2, 20, "from-2");
        let (b0, b1, b_commit) = (resub(b0), resub(b1), resub(b_commit));
        store.ingest_at(2, &[&b0, &b1, &b_commit], n2, 1);
        assert_eq!(
            current(&store, ik2).and_then(|v| v.get("v").cloned()),
            Some(Value::Str("from-2".into())),
            "partition 2's commit is not fenced by partition 1's cursor"
        );
        assert_eq!(
            current(&store, ik1).and_then(|v| v.get("v").cloned()),
            Some(Value::Str("from-1".into()))
        );
    }

    /// An overlapping `ingest_at` replay must not rewind the cursor a later
    /// `ingest` reads: the fresh commit keeps its own (new) position.
    #[test]
    fn an_overlapping_replay_never_rewinds_the_ingest_cursor() {
        let (store, ik) = live_instance(true);
        let (a0, a1, a_commit) = generation(ik, 10, "from-a");
        let base = cursor(&store);
        store.ingest(&[&a0, &a1], 1);
        store.ingest_at(0, &[&a0], base, 1);
        assert_eq!(
            cursor(&store),
            base + 2,
            "the cursor keeps its high-water mark"
        );
        store.ingest(&[&a_commit], 1);
        let vars = current(&store, ik).expect("the fresh commit is published");
        assert_eq!(vars.get("v"), Some(&Value::Str("from-a".into())));
    }

    /// Signal keys are monotonic only per partition, so a later broadcast
    /// can carry a smaller key: it must still be buffered and committed.
    #[test]
    fn a_later_broadcast_with_a_smaller_key_is_committed() {
        let (store, ik) = live_instance(true);
        let (a0, a1, a_commit) = generation(ik, 20, "from-a");
        let (b0, b1, b_commit) = generation(ik, 10, "from-b");
        let base = cursor(&store);
        store.ingest(&[&a0, &a1, &a_commit, &b0, &b1, &b_commit], 1);
        let vars = current(&store, ik).unwrap();
        assert_eq!(vars.get("v"), Some(&Value::Str("from-b".into())));
        // A replay of both committed generations changes nothing.
        store.ingest_at(0, &[&a0, &a1, &a_commit, &b0, &b1, &b_commit], base, 1);
        let vars = current(&store, ik).unwrap();
        assert_eq!(vars.get("v"), Some(&Value::Str("from-b".into())));
    }

    /// The engine may clear an inconsistent staged prefix and restart under
    /// the same signal key: the restarted chunks and their commit apply.
    #[test]
    fn a_cleared_attempt_restarts_under_the_same_key() {
        let (store, ik) = live_instance(true);
        let (stale0, ..) = generation(ik, 10, "stale");
        let (c0, c1, commit) = generation(ik, 10, "fresh");
        let clear = Event::SignalOutputStagingCleared {
            instance_key: ik,
            subscription_key: SUB,
            signal_key: 10,
        };
        store.ingest(&[&stale0, &clear, &c0, &c1, &commit], 1);
        let vars = current(&store, ik).expect("the restarted output is published");
        assert_eq!(vars.get("v"), Some(&Value::Str("fresh".into())));
    }

    /// An overlapping-prefix replay of `stale0, clear, fresh0` after
    /// `fresh1` was staged is rejected by position: the replayed clear never
    /// drops `fresh1`, and the commit publishes the complete output.
    #[test]
    fn a_replayed_clear_never_drops_a_newer_same_key_attempt() {
        let (store, ik) = live_instance(true);
        let (stale0, ..) = generation(ik, 10, "stale");
        let (fresh0, fresh1, commit) = generation(ik, 10, "fresh");
        let clear = Event::SignalOutputStagingCleared {
            instance_key: ik,
            subscription_key: SUB,
            signal_key: 10,
        };
        let base = cursor(&store);
        store.ingest(&[&stale0, &clear, &fresh0, &fresh1], 1);
        store.ingest_at(0, &[&stale0, &clear, &fresh0], base, 1);
        assert_eq!(buffered(&store), 2, "fresh0 and fresh1 survive the replay");
        // The commit follows the four originally folded records.
        store.ingest_at(0, &[&commit], base + 4, 1);
        let vars = current(&store, ik).expect("the complete output is published");
        assert_eq!(vars.get("v"), Some(&Value::Str("fresh".into())));
    }

    /// The fence is positional, not a bounded identity cache: after more
    /// than 64 committed broadcasts on one retained subscription, a replay
    /// of the first broadcast's stage and commit is still rejected.
    #[test]
    fn a_replayed_generation_is_rejected_after_many_commits() {
        let (store, ik) = live_instance(true);
        let (first0, first1, first_commit) = generation(ik, 1, "first");
        let base = cursor(&store);
        store.ingest(&[&first0, &first1, &first_commit], 1);
        for signal in 2..=65 {
            let (c0, c1, commit) = generation(ik, signal, &format!("gen-{signal}"));
            store.ingest(&[&c0, &c1, &commit], 1);
        }
        let latest = Some(&Value::Str("gen-65".into()));
        assert_eq!(current(&store, ik).unwrap().get("v"), latest);
        store.ingest_at(0, &[&first0, &first1, &first_commit], base, 1);
        assert_eq!(buffered(&store), 0, "the replayed stage is not buffered");
        assert_eq!(
            current(&store, ik).unwrap().get("v"),
            latest,
            "the replayed commit does not republish the first output"
        );
    }

    /// With capture off nothing is buffered, and enabling capture mid-staging
    /// publishes no partial snapshot.
    #[test]
    fn chunks_are_buffered_only_for_captured_retained_traces() {
        let (store, ik) = live_instance(false);
        let (c0, c1, commit) = generation(ik, 10, "x");
        store.ingest(&[&c0], 1);
        assert_eq!(buffered(&store), 0, "capture off buffers nothing");
        store.set_capture(Some(true), None);
        store.ingest(&[&c1, &commit], 1);
        assert_eq!(
            current(&store, ik),
            None,
            "the partial output is unavailable"
        );

        // Disabling capture mid-staging drops the buffer.
        let (store, ik) = live_instance(true);
        store.ingest(&[&c0], 1);
        assert_eq!(buffered(&store), 1);
        store.set_capture(Some(false), None);
        assert_eq!(buffered(&store), 0);
        store.set_capture(Some(true), None);
        store.ingest(&[&c1, &commit], 1);
        assert_eq!(current(&store, ik), None);

        // A stage for an untraced instance buffers nothing.
        let (store, ik) = live_instance(true);
        let (o0, ..) = generation(ik + 1_000, 10, "x");
        store.ingest(&[&o0], 1);
        assert!(store.inner.lock().unwrap().staged_signal.is_empty());
    }

    /// Evicting a trace drops its staging buffers.
    #[test]
    fn eviction_drops_the_staging_buffer() {
        let (store, mut engine, ik) = live_instance_in(true, 1);
        let (c0, ..) = generation(ik, 10, "x");
        store.ingest(&[&c0], 1);
        assert_eq!(buffered(&store), 1);
        let next = engine
            .apply_command(Command::create_instance_with("p", BTreeMap::new()))
            .unwrap();
        store.ingest(&next.iter().collect::<Vec<_>>(), 1);
        assert!(store.get(ik).is_none(), "the first trace was evicted");
        assert!(store.inner.lock().unwrap().staged_signal.is_empty());
    }
}
