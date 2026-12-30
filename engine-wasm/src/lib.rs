//! In-browser test-execution wrapper around `nanobpmn-engine-core`.
//!
//! This crate exists purely to give the web modeler a way to *run* a BPMN
//! process before deploying it. It compiles `engine-core` (zero-dependency,
//! deterministic, clock-injected) to `wasm32-unknown-unknown` and exposes a
//! tiny JSON-string API over [`wasm_bindgen`].
//!
//! Design constraints:
//!   * `engine-core` stays lean and untouched — all the binding glue lives here.
//!   * The engine never reads a wall clock; we drive a *virtual* clock so the
//!     simulation is fully deterministic and timers can be "fast-forwarded".
//!   * Execution mutators return a [`Snapshot`] for rendering; agent CREATE/UPDATE
//!     return their canonical REST result with `createdHistory`.

use std::collections::BTreeMap;

use nanobpmn_agent_command as agent_command;
/// Used only by the lean build's direct-`Command` positional methods; the
/// `read-model` build routes those through `handle()` (#2046).
#[cfg(not(feature = "read-model"))]
use nanobpmn_engine_core::{form_id_of, FormResource, GenericResource, JobActivationOptions};
use nanobpmn_engine_core::{
    ActivateElementInstruction, AdHocActivateElement, AdHocJobResult, BreakCondition, Command,
    DebugSession, Engine, Event, IncidentKind, IncidentState, JobState, MessageSubscriptionKind,
    MessageSubscriptionState, ProcessInstanceState, TimerState, UserTaskChangeset, UserTaskState,
    Value,
};
/// The shared read-model surface, compiled with its in-memory wasm SQLite
/// backend. Behind the off-by-default `read-model` feature so the baseline engine
/// links none of the read-model/SQLite deps and keeps its lean baseline size;
/// everything it touches is `#[cfg(feature = "read-model")]`.
#[cfg(feature = "read-model")]
use nanobpmn_read_model::ReadStore;
use serde::Serialize;
use wasm_bindgen::prelude::*;

/// `console.error` binding used to surface (never abort on) best-effort read-model
/// projection failures, so a broken projection is debuggable instead of silently
/// serving stale/empty read results. Zero new crate deps — a direct JS binding.
///
/// The JS import only exists on the `wasm32` target; the host build (used by
/// `cargo test --features read-model`) has no JS runtime, so calling the import
/// there would abort. A native `eprintln!` fallback keeps the same
/// never-abort contract off-wasm.
#[cfg(all(feature = "read-model", target_arch = "wasm32"))]
#[wasm_bindgen]
extern "C" {
    #[wasm_bindgen(js_namespace = console, js_name = error)]
    fn console_error(msg: &str);
}

/// Native fallback for the `console.error` binding on non-wasm targets (host
/// tests), where the JS import is absent. Logs to stderr so the never-abort
/// contract holds off-wasm too.
#[cfg(all(feature = "read-model", not(target_arch = "wasm32")))]
fn console_error(msg: &str) {
    eprintln!("{msg}");
}

/// Compile-time parity gate: an exhaustive match over `engine-core`'s `Command`
/// surface that fails the build when a new engine capability is added without a
/// conscious decision about whether to expose it here. See the module docs.
///
/// Its twin `classify_read` (same module) is the read-surface analogue: an
/// exhaustive match over `engine-core`'s `ReadQuery` enum — the single canonical
/// read surface — that fails the build when a newly served read is recorded
/// without a conscious `TestEngine` decision.
mod surface_parity;

/// The transport-free REST driver ABI, `handle(req) -> res` (#992). Behind the
/// `read-model` feature: reads are answered by the shared read layer, so the
/// lean baseline build does not carry it.
#[cfg(feature = "read-model")]
mod gateway;

/// The positional `TestEngine` methods as thin `handle()` wrappers, and the
/// export classification the facade guard enforces (#2046).
#[cfg(feature = "read-model")]
mod facade;
#[cfg(feature = "read-model")]
pub use facade::{POSITIONAL_JOB_ALIASES, POSITIONAL_JOB_HIDDEN};
#[cfg(all(test, feature = "read-model"))]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test-only module (feature-gated, so the clippy.toml test exemptions do not apply)"
)]
mod gateway_tests;

#[cfg(all(test, feature = "read-model", not(target_arch = "wasm32")))]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "test-only module (feature-gated, so the clippy.toml test exemptions do not apply)"
)]
mod sdk_conformance_tests;

#[cfg(all(test, feature = "read-model", not(target_arch = "wasm32")))]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test-only module (feature-gated, so the clippy.toml test exemptions do not apply)"
)]
mod search_parity_tests;

mod parsed;
pub use parsed::ParsedDefinitions;

/// A simulated engine instance bound to one modeler session.
#[wasm_bindgen]
pub struct TestEngine {
    engine: Engine,
    now: u64,
    seq: u64,
    log: Vec<LogEntry>,
    /// Cumulative history aggregates folded incrementally as events are applied,
    /// so `snapshot` stays O(live state) instead of re-scanning the whole event
    /// log on every (frequent) Play poll.
    history: HistoryAggregates,
    /// The in-flight debug run, if the host is stepping a command (see the
    /// `debug*` methods). `None` when no debug session is active. Held out of the
    /// engine so the engine's production path is untouched.
    debug: Option<DebugSession>,
    /// How many of the active [`DebugSession`]'s events have already been folded
    /// into `log`, so each `debugResume`/`debugStep` mirrors only the new tail.
    debug_folded: usize,
    /// The virtual clock captured when the active debug run was started. A single
    /// command is applied at a single `now` (see [`TestEngine::apply`]), so every
    /// event folded from the session is stamped with this value rather than the
    /// live `self.now` at fold time — keeping the mirrored log identical to a
    /// plain command even if the clock were to move between steps.
    debug_now: u64,
    /// The in-memory read model (CQRS query side), fed the same events as `log`
    /// after every applied command so the REST read methods answer from the SAME
    /// projection the gateway serves. Behind the `read-model` feature; absent
    /// (and unlinked) in the baseline engine.
    #[cfg(feature = "read-model")]
    read_model: ReadStore,
    /// The `/v2/documents` store `handle()` serves (#3200): the shared
    /// `in-memory` backend, per engine session.
    #[cfg(feature = "read-model")]
    documents: nanobpmn_document_store::MemoryDocuments,
    /// Ids handed to documents uploaded without a `documentId`.
    #[cfg(feature = "read-model")]
    document_seq: u64,
}

/// The log-derived, monotonically-growing parts of a snapshot, accumulated once
/// per emitted event rather than recomputed per poll: cumulative per-element
/// completion counts, the set of traversed sequence flows, and the evaluated
/// decision instances.
#[derive(Default)]
struct HistoryAggregates {
    completed_counts: BTreeMap<String, u64>,
    taken_flows: std::collections::BTreeSet<(String, String)>,
    decisions: Vec<DecisionInstanceDto>,
}

struct LogEntry {
    seq: u64,
    now: u64,
    event: Event,
}

/// The engine a [`TestEngine`] runs. An in-browser simulator has no Raft
/// command budget to protect and no leader tick to propose
/// `ContinueFanout` chunks, so it applies every fan-out (a signal broadcast,
/// an instance cancel) whole in one command, as the pre-#2578 engine did.
fn simulator_engine() -> Engine {
    Engine::new_unbounded_fanout()
}

#[wasm_bindgen]
impl TestEngine {
    /// Create a fresh, empty simulated engine. The virtual clock starts at 0.
    #[wasm_bindgen(constructor)]
    pub fn new() -> TestEngine {
        TestEngine {
            engine: simulator_engine(),
            now: 0,
            seq: 0,
            log: Vec::new(),
            history: HistoryAggregates::default(),
            debug: None,
            debug_folded: 0,
            debug_now: 0,
            #[cfg(feature = "read-model")]
            read_model: open_read_model(),
            #[cfg(feature = "read-model")]
            documents: nanobpmn_document_store::MemoryDocuments::default(),
            #[cfg(feature = "read-model")]
            document_seq: 0,
        }
    }

    /// Deploy definitions parsed once by `ParsedDefinitions.parse` (#3827), so
    /// many engines can share one parse. Returns
    /// the same JSON as `deploy` of the same document (BPMN:
    /// `{ "processIds": [...], "snapshot": {...} }`; DMN: the decision
    /// deployment object, #4069) — or throws a JS error carrying the deploy
    /// failure.
    #[wasm_bindgen(js_name = deployParsed)]
    pub fn deploy_parsed(&mut self, parsed: &ParsedDefinitions) -> Result<String, JsValue> {
        self.guard_paused()?;
        self.deploy_parsed_resource(parsed.defs.as_ref().clone())
    }

    /// The current virtual clock (milliseconds).
    #[wasm_bindgen(getter)]
    pub fn now(&self) -> f64 {
        self.now as f64
    }

    /// Discard all engine state (deployed definitions, instances, jobs, timers,
    /// the event log and the virtual clock), returning the engine to the same
    /// pristine state as a freshly constructed one. Callers redeploy afterwards
    /// to start a clean run — this is what makes a re-run start from zero
    /// completed instances rather than accumulating across runs.
    pub fn reset(&mut self) {
        self.engine = simulator_engine();
        self.now = 0;
        self.seq = 0;
        self.log.clear();
        self.history = HistoryAggregates::default();
        self.debug = None;
        self.debug_folded = 0;
        self.debug_now = 0;
        #[cfg(feature = "read-model")]
        {
            self.read_model = open_read_model();
            self.documents = nanobpmn_document_store::MemoryDocuments::default();
            self.document_seq = 0;
        }
    }

    /// Begin a **debug** run of a `CreateInstance` command: deploy first (as
    /// usual), then call this to start the instance under the stepping executor,
    /// pausing at the first breakpoint (or running to completion if none match).
    ///
    /// `breakpoints_json` is a JSON array of `{ kind, id? }`:
    /// ```json
    /// [{ "kind": "elementActivated", "id": "Task_Charge" },
    ///  { "kind": "elementCompleted", "id": "Gateway_1" },
    ///  { "kind": "processCompleted" },
    ///  { "kind": "everyStep" }]
    /// ```
    /// Returns the debug state JSON (see [`TestEngine::debug_state`]). Starting a
    /// new debug run replaces any previous *finished* session; it is rejected
    /// while a run is still paused (`debugIsPaused`) — resume or clear that run
    /// first, so its intermediate state isn't stranded live in the engine.
    #[wasm_bindgen(js_name = debugCreateInstance)]
    pub fn debug_create_instance(
        &mut self,
        process_id: &str,
        variables_json: &str,
        breakpoints_json: &str,
    ) -> Result<String, JsValue> {
        self.guard_paused()?;
        let variables = parse_vars(variables_json)?;
        let breakpoints = parse_breakpoints(breakpoints_json)?;
        // Start fresh: nothing of this session has been folded into `log` yet.
        self.debug = None;
        self.debug_folded = 0;
        // A command is applied at a single virtual clock; capture it now so every
        // folded event carries the command's `now`, not the clock at fold time.
        self.debug_now = self.now;
        let session = self
            .engine
            .debug_command_at(
                Command::CreateInstance {
                    process_id: process_id.to_string(),
                    variables,
                    tags: Vec::new(),
                    business_id: None,
                    process_definition_key: None,
                    version: None,
                },
                self.now,
                breakpoints,
            )
            .map_err(|e| engine_err("debug create error", &e))?;
        self.debug = Some(session);
        self.fold_debug_delta();
        to_json(&self.debug_state())
    }

    /// Resume a paused debug run until the next breakpoint or completion. No-op if
    /// no session is active or it has already finished. Returns the debug state.
    #[wasm_bindgen(js_name = debugResume)]
    pub fn debug_resume(&mut self) -> Result<String, JsValue> {
        if let Some(mut session) = self.debug.take() {
            self.engine.debug_resume(&mut session);
            self.debug = Some(session);
            self.fold_debug_delta();
        }
        to_json(&self.debug_state())
    }

    /// Advance a paused debug run by exactly one step, then pause again (unless
    /// that step drained the command). No-op if no session is active or it has
    /// already finished. Returns the debug state.
    #[wasm_bindgen(js_name = debugStep)]
    pub fn debug_step(&mut self) -> Result<String, JsValue> {
        if let Some(mut session) = self.debug.take() {
            self.engine.debug_step(&mut session);
            self.debug = Some(session);
            self.fold_debug_delta();
        }
        to_json(&self.debug_state())
    }

    /// Whether a debug run is currently paused at a breakpoint.
    #[wasm_bindgen(getter, js_name = debugIsPaused)]
    pub fn debug_is_paused(&self) -> bool {
        self.debug.as_ref().is_some_and(DebugSession::is_paused)
    }

    /// Stop debugging, keeping the state the run produced. If the run is paused
    /// mid-command, that in-flight command is first **finished normally** (its
    /// breakpoints are cleared and it is resumed once) so the engine lands on the
    /// same run-to-completion (RTC) quiescent state a plain command would produce
    /// — never a partial, non-RTC intermediate one that later mutators could
    /// build on (the hole [`TestEngine::guard_paused`] exists to prevent). To
    /// discard the run's state entirely instead, use [`TestEngine::reset`].
    #[wasm_bindgen(js_name = debugClear)]
    pub fn debug_clear(&mut self) {
        if let Some(mut session) = self.debug.take() {
            if session.is_paused() {
                // Drain the in-flight command to its natural RTC quiescence.
                session.set_breakpoints(Vec::new());
                self.engine.debug_resume(&mut session);
                self.debug = Some(session);
                self.fold_debug_delta();
            }
        }
        self.debug = None;
        self.debug_folded = 0;
        self.debug_now = 0;
    }

    /// Complete an ad-hoc sub-process **agent** job — the container's
    /// JOB_WORKER job (Camunda's agentic `aiagent-job-worker`) — carrying the
    /// agent's activate-element instructions so the engine runs the selected
    /// inner "tools" this turn (ADR 0023 seam 2/3; Camunda `JobResult` /
    /// `activateElements[]`). This is the browser seam that the plain
    /// `completeJob` deliberately omits (it always sends
    /// `adhoc_result: None`).
    ///
    /// `agent_result_json` shape (camelCase, mirroring Camunda's agentic
    /// `JobResult`):
    /// ```json
    /// { "activateElements": [{ "elementId": "toolA", "variables": { "q": 1 } }],
    ///   "completionConditionFulfilled": false,
    ///   "cancelRemainingInstances": false }
    /// ```
    /// Empty/whitespace ⇒ a no-op result, so the container completes this turn
    /// (no tool activated). `variables_json` merges instance variables exactly
    /// like `completeJob` — e.g. the agent's final
    /// decision when it signals `completionConditionFulfilled`.
    ///
    /// @deprecated Use `handle("POST", "/jobs/{jobKey}/completion", …)` — the REST
    /// route this duplicates. Kept because the in-browser route still rejects a
    /// job `result` (`activateElements`), which this method supports.
    #[wasm_bindgen(js_name = completeAgentJob)]
    pub fn complete_agent_job(
        &mut self,
        job_key: &str,
        variables_json: &str,
        agent_result_json: &str,
        lease_token: Option<String>,
    ) -> Result<String, JsValue> {
        self.guard_paused()?;
        let key = parse_key(job_key)?;
        let variables = parse_vars(variables_json)?;
        let adhoc_result = parse_adhoc_result(agent_result_json)?;
        if lease_token.is_none() {
            self.ensure_activated(key)?;
        }
        self.apply(Command::CompleteJob {
            job_key: key,
            attribution: None,
            lease_token,
            variables,
            adhoc_result: Some(adhoc_result),
            task_listener_result: None,
            business_id: None,
        })
        .map_err(|e| engine_err("complete agent job error", &e))?;
        to_json(&self.snapshot_value(None))
    }

    /// Correlate a message to any instance waiting on it: publishes `message_name`
    /// with the given `correlation_key` (the value the waiting subscription's
    /// `correlationKey` expression resolved to) and merges `variables_json` (a
    /// JSON object string) into each correlated instance. This unblocks a message
    /// intermediate catch / receive task without an external broker — the
    /// in-browser equivalent of an app publishing a message. Returns the snapshot.
    #[wasm_bindgen(js_name = correlateMessage)]
    pub fn correlate_message(
        &mut self,
        message_name: &str,
        correlation_key: &str,
        variables_json: &str,
    ) -> Result<String, JsValue> {
        self.publish(message_name, correlation_key, variables_json, None, None)
    }

    /// Publish a message with a Zeebe `timeToLive` (ms) and optional
    /// `messageId` (#1874, #1969): it correlates to any instance waiting on it
    /// now, and with a positive TTL is additionally BUFFERED until the virtual
    /// clock passes `now + ttl_ms`, so a subscription opened later still
    /// correlates it. A `ttl_ms` of `0` never buffers. A `message_id` still
    /// buffered for the same name and correlation key is rejected (an error,
    /// as Zeebe's `ALREADY_EXISTS`). Returns the snapshot.
    #[wasm_bindgen(js_name = publishMessage)]
    pub fn publish_message(
        &mut self,
        message_name: &str,
        correlation_key: &str,
        variables_json: &str,
        ttl_ms: f64,
        message_id: Option<String>,
    ) -> Result<String, JsValue> {
        let ttl = if ttl_ms.is_finite() && ttl_ms > 0.0 {
            ttl_ms as u64
        } else {
            0
        };
        self.publish(
            message_name,
            correlation_key,
            variables_json,
            Some(ttl),
            message_id,
        )
    }

    /// The single publish path behind `correlateMessage` / `publishMessage`.
    fn publish(
        &mut self,
        message_name: &str,
        correlation_key: &str,
        variables_json: &str,
        time_to_live: Option<u64>,
        message_id: Option<String>,
    ) -> Result<String, JsValue> {
        self.guard_paused()?;
        let variables = parse_vars(variables_json)?;
        self.apply(Command::CorrelateMessage {
            synchronous_correlation: false,
            message_name: message_name.to_string(),
            correlation_key: correlation_key.to_string(),
            variables,
            business_id: None,
            message_key: None,
            time_to_live,
            message_id,
            deadline: None,
        })
        .map_err(|e| engine_err("correlate error", &e))?;
        to_json(&self.snapshot_value(None))
    }

    /// Advance the virtual clock by `by_ms` milliseconds, firing any timers that
    /// become due and expiring any lapsed job locks.
    #[wasm_bindgen(js_name = advanceTime)]
    pub fn advance_time(&mut self, by_ms: f64) -> Result<String, JsValue> {
        self.guard_paused()?;
        let delta = if by_ms.is_finite() && by_ms > 0.0 {
            by_ms as u64
        } else {
            0
        };
        self.now = self.now.saturating_add(delta);
        let now = self.now;
        self.apply(Command::TriggerTimers { now })
            .map_err(|e| engine_err("timer error", &e))?;
        self.apply(Command::ExpireJobs { now })
            .map_err(|e| engine_err("expire error", &e))?;
        #[cfg(feature = "read-model")]
        self.sweep_documents();
        to_json(&self.snapshot_value(None))
    }

    /// Set the engine clock to a wall-clock instant (ms), then trigger due timers
    /// and expire lapsed job locks. The embedded host calls this with `Date.now()`
    /// so `engine-core` stays clock-free while running as a real runtime. The
    /// clock never moves backwards. Returns the snapshot.
    #[wasm_bindgen(js_name = tickNow)]
    pub fn tick_now(&mut self, now_ms: f64) -> Result<String, JsValue> {
        self.guard_paused()?;
        let now = if now_ms.is_finite() && now_ms > 0.0 {
            now_ms as u64
        } else {
            0
        };
        if now > self.now {
            self.now = now;
        }
        let now = self.now;
        self.apply(Command::TriggerTimers { now })
            .map_err(|e| engine_err("timer error", &e))?;
        self.apply(Command::ExpireJobs { now })
            .map_err(|e| engine_err("expire error", &e))?;
        #[cfg(feature = "read-model")]
        self.sweep_documents();
        to_json(&self.snapshot_value(None))
    }

    /// Set a job's remaining retries by key. Used to recover a job parked on a
    /// no-retries incident before resolving that incident; does not by itself
    /// unblock the job. Returns the snapshot.
    #[wasm_bindgen(js_name = updateRetries)]
    pub fn update_retries(
        &mut self,
        job_key: &str,
        retries: i32,
        lease_token: Option<String>,
    ) -> Result<String, JsValue> {
        self.guard_paused()?;
        let key = parse_key(job_key)?;
        self.apply(Command::UpdateJobRetries {
            job_key: key,
            retries,
            lease_token,
        })
        .map_err(|e| engine_err("update retries error", &e))?;
        to_json(&self.snapshot_value(None))
    }

    /// Update an activated job's timeout, optionally checking its opaque lease.
    #[wasm_bindgen(js_name = updateTimeout)]
    pub fn update_timeout(
        &mut self,
        job_key: &str,
        timeout_ms: f64,
        lease_token: Option<String>,
    ) -> Result<String, JsValue> {
        self.guard_paused()?;
        let timeout = update_timeout_value(timeout_ms).map_err(|e| js_err(&e))?;
        self.apply(Command::UpdateJobTimeout {
            job_key: parse_key(job_key)?,
            timeout,
            lease_token,
        })
        .map_err(|e| engine_err("update timeout error", &e))?;
        to_json(&self.snapshot_value(None))
    }

    /// Resolve an open incident by key, retrying the work that failed (a job
    /// incident returns the parked job — which must have retries left — to the
    /// activatable pool; a gateway incident re-evaluates; an uncaught-error
    /// incident re-creates the service-task job). Returns the snapshot.
    #[wasm_bindgen(js_name = resolveIncident)]
    pub fn resolve_incident(&mut self, incident_key: &str) -> Result<String, JsValue> {
        self.guard_paused()?;
        let key = parse_key(incident_key)?;
        self.apply(Command::ResolveIncident { incident_key: key })
            .map_err(|e| engine_err("resolve incident error", &e))?;
        to_json(&self.snapshot_value(None))
    }

    /// Modify a running process instance (Zeebe "modify process instance"): move
    /// tokens by terminating existing element instances and/or activating new
    /// ones. `activate_instructions_json` is a JSON array of
    /// `{ elementId: string, variables?: object }` (variables are merged into the
    /// instance's root scope before the token is placed);
    /// `terminate_instructions_json` is a JSON array of element-instance keys,
    /// each a decimal string or a `{ elementInstanceKey: string }` object.
    /// Activations run at the process root scope. Returns the snapshot.
    #[wasm_bindgen(js_name = modify)]
    pub fn modify(
        &mut self,
        instance_key: &str,
        activate_instructions_json: &str,
        terminate_instructions_json: &str,
    ) -> Result<String, JsValue> {
        self.guard_paused()?;
        let key = parse_key(instance_key)?;
        let activate_instructions = parse_activate_instructions(activate_instructions_json)?;
        let terminate_instructions = parse_terminate_instructions(terminate_instructions_json)?;
        self.apply(Command::ModifyInstance {
            instance_key: key,
            activate_instructions,
            terminate_instructions,
            terminate_element_ids: Vec::new(),
            move_instructions: Vec::new(),
        })
        .map_err(|e| engine_err("modify instance error", &e))?;
        to_json(&self.snapshot_value(None))
    }

    /// Migrate a running process instance to a target process definition (Zeebe
    /// "migrate process instance"): re-point every active element instance at the
    /// mapped element of `target_process_definition_key` and re-home the instance.
    /// `mapping_instructions_json` is a JSON array of
    /// `{ sourceElementId: string, targetElementId: string }`. Returns the
    /// snapshot.
    #[wasm_bindgen(js_name = migrate)]
    pub fn migrate(
        &mut self,
        instance_key: &str,
        target_process_definition_key: &str,
        mapping_instructions_json: &str,
    ) -> Result<String, JsValue> {
        self.guard_paused()?;
        let key = parse_key(instance_key)?;
        let target_key = parse_key(target_process_definition_key)?;
        let mapping_instructions = parse_mapping_instructions(mapping_instructions_json)?;
        self.apply(Command::MigrateInstance {
            instance_key: key,
            target_process_definition_key: target_key,
            mapping_instructions,
        })
        .map_err(|e| engine_err("migrate instance error", &e))?;
        to_json(&self.snapshot_value(None))
    }

    /// Update a user task's attributes from a JSON changeset object. Recognised
    /// keys (all optional): `candidateGroups` / `candidateUsers` (string arrays),
    /// `dueDate` / `followUpDate` (ISO-8601 string, or `null`/`""` to clear),
    /// `priority` (0..=100). Only present keys are changed. The task must be in
    /// the `Created` state. Returns the snapshot.
    ///
    /// @deprecated Use `handle("PATCH", "/user-tasks/{userTaskKey}", …)` — the REST
    /// route this duplicates. Kept because the route cannot clear a date (a REST
    /// `null` preserves it), which this changeset (`null`/`""`) supports.
    #[wasm_bindgen(js_name = updateUserTask)]
    pub fn update_user_task(
        &mut self,
        user_task_key: &str,
        changeset_json: &str,
    ) -> Result<String, JsValue> {
        self.guard_paused()?;
        let key = parse_key(user_task_key)?;
        let changeset = parse_user_task_changeset(changeset_json)?;
        self.apply(Command::UpdateUserTask {
            user_task_key: key,
            changeset,
        })
        .map_err(|e| engine_err("update user task error", &e))?;
        to_json(&self.snapshot_value(None))
    }

    /// The current simulation state as a JSON [`Snapshot`].
    pub fn snapshot(&self) -> Result<String, JsValue> {
        to_json(&self.snapshot_value(None))
    }

    /// The full ordered event log emitted so far, as a JSON array of
    /// `{ seq, now, type, ...payload }`. Useful for a step-through / trace view.
    pub fn events(&self) -> Result<String, JsValue> {
        let arr: Vec<serde_json::Value> = self
            .log
            .iter()
            .map(|e| {
                let v = nanobpmn_engine_core::event_api_json(&e.event)
                    .unwrap_or(serde_json::Value::Null);
                // Event serializes as an externally-tagged object `{ "Type": {..} }`;
                // flatten it to `{ "type": "Type", seq, now, ...fields }`.
                let (ty, body) = match v {
                    serde_json::Value::Object(m) if m.len() == 1 => match m.into_iter().next() {
                        Some((k, b)) => (k, b),
                        // `m.len() == 1` guarantees exactly one entry.
                        None => unreachable!("single-key object always yields one entry"),
                    },
                    serde_json::Value::String(s) => (s, serde_json::Value::Null),
                    other => ("Unknown".to_string(), other),
                };
                let mut out = serde_json::Map::new();
                out.insert("seq".into(), e.seq.into());
                out.insert("now".into(), e.now.into());
                out.insert("type".into(), serde_json::Value::String(ty));
                if let serde_json::Value::Object(fields) = body {
                    for (k, val) in fields {
                        out.insert(k, val);
                    }
                }
                serde_json::Value::Object(out)
            })
            .collect();
        to_json(&arr)
    }

    /// Restore a complete trace returned by `events()`, using the core journal
    /// decoder and replay engine. Replaces this simulation only after decoding succeeds.
    #[wasm_bindgen(js_name = replayEvents)]
    pub fn replay_events(&mut self, events_json: &str) -> Result<String, JsValue> {
        self.guard_paused()?;
        let records = decode_trace(events_json).map_err(|e| js_err(&e))?;
        let events: Vec<_> = records.iter().map(|record| record.event.clone()).collect();
        let mut restored = Self::new();
        restored.engine = Engine::replay(events);
        // Replay restores the default bounds; the simulator has no tick to
        // drive continuations, so lift every fan-out bound like `new`
        // (#2578, #2584 review).
        restored.engine.unbound_fanout();
        for record in records {
            restored.now = record.now;
            restored.seq = record.seq;
            restored.fold_history(&record.event);
            #[cfg(feature = "read-model")]
            restored.project_read_model(std::slice::from_ref(&record.event));
            restored.log.push(record);
        }
        *self = restored;
        to_json(&self.snapshot_value(None))
    }

    // --- Engine-native AgentInstance drivers (Camunda 8.10 parity, Stage 3) ---
    //
    // These expose the AgentInstance CREATE/UPDATE/COMPLETE lifecycle commands
    // through the wasm `TestEngine`. Each accepts a small camelCase JSON request
    // mirroring the Camunda v2 `/agent-instances` wire shape (status/role are the
    // REST spellings, e.g. `"THINKING"`, `"ASSISTANT"`), applies the command,
    // and returns its canonical result. The projected instance/history state is read
    // back through `searchAgentInstances` / `searchAgentInstanceHistory` (the
    // read-model surface), which serialise the same REST shapes.

    /// Create an agent: the request is the spec's `AgentInstanceCreationRequest`
    /// (`{ elementInstanceKey, jobKey, jobLeaseToken, history }`), decoded and
    /// converted to the engine command by the code the gateway runs (#1941).
    /// History must establish its CONFIGURATION. Returns the
    /// `AgentInstanceCreationResult` (`agentInstanceKey` and positionally
    /// correlated `createdHistory`).
    #[wasm_bindgen(js_name = createAgentInstance)]
    pub fn create_agent_instance(&mut self, request_json: &str) -> Result<String, JsValue> {
        self.guard_paused()?;
        const CONTEXT: &str = "create agent instance error";
        let body: agent_command::rest_models::AgentInstanceCreationRequest =
            agent_command::decode_request(request_json).map_err(|r| rejection_err(CONTEXT, &r))?;
        let lease = agent_lease_token(body.job_lease_token.clone(), body.job_lease.clone())
            .map_err(|r| rejection_err(CONTEXT, &r))?;
        let create = agent_command::create_agent_instance(&body, lease.as_deref())
            .map_err(|r| rejection_err(CONTEXT, &r))?;
        let submitted_ids = create.submitted_ids();
        let events = self
            .apply(create.into_command())
            .map_err(|e| engine_err(CONTEXT, &e))?;
        let key = agent_command::created_agent_instance_key(&events)
            .ok_or_else(|| js_err("create agent instance produced no record"))?;
        let created_history = agent_command::created_history_from_events(&events, submitted_ids)
            .ok_or_else(|| js_err("create agent instance produced too few history records"))?;
        to_json(
            &agent_command::rest_models::AgentInstanceCreationResult::new(
                agent_command::rest_models::AgentInstanceKey(key.to_string()),
                created_history,
            ),
        )
    }

    /// Update an agent: the request is the spec's `AgentInstanceUpdateRequest`
    /// (`{ elementInstanceKey, jobKey, jobLeaseToken, status?, history? }`),
    /// converted by the code the gateway runs (#1941). Configuration and metrics
    /// are submitted through history, never top-level fields. Returns the
    /// `AgentInstanceUpdateResult` (`createdHistory`); the engine owns
    /// pending/commit/discard semantics.
    #[wasm_bindgen(js_name = updateAgentInstance)]
    pub fn update_agent_instance(
        &mut self,
        agent_instance_key: &str,
        request_json: &str,
    ) -> Result<String, JsValue> {
        self.guard_paused()?;
        const CONTEXT: &str = "update agent instance error";
        let body: agent_command::rest_models::AgentInstanceUpdateRequest =
            agent_command::decode_request(request_json).map_err(|r| rejection_err(CONTEXT, &r))?;
        let lease = agent_lease_token(body.job_lease_token.clone(), body.job_lease.clone())
            .map_err(|r| rejection_err(CONTEXT, &r))?;
        let update =
            agent_command::update_agent_instance(agent_instance_key, &body, lease.as_deref())
                .map_err(|r| rejection_err(CONTEXT, &r))?;
        let key = update.agent_instance_key;
        let (element_id, process_instance_key) =
            self.engine.agent_instance_ownership(key).ok_or_else(|| {
                engine_err(
                    CONTEXT,
                    &nanobpmn_engine_core::EngineError::AgentInstanceNotFound {
                        agent_instance_key: key,
                    },
                )
            })?;
        let submitted_ids = update.submitted_ids();
        let events = self
            .apply(update.into_command(element_id, process_instance_key))
            .map_err(|e| engine_err(CONTEXT, &e))?;
        let created_history = agent_command::created_history_from_events(&events, submitted_ids)
            .ok_or_else(|| js_err("update agent instance produced too few history records"))?;
        to_json(&agent_command::rest_models::AgentInstanceUpdateResult::new(
            created_history,
        ))
    }

    /// Legacy embedded-only completion extension. It neither commits history nor
    /// advances BPMN; canonical workers complete their owning job instead.
    /// Returns the snapshot.
    #[wasm_bindgen(js_name = completeAgentInstance)]
    pub fn complete_agent_instance(&mut self, agent_instance_key: &str) -> Result<String, JsValue> {
        self.guard_paused()?;
        let key = parse_key(agent_instance_key)?;
        self.apply(Command::CompleteAgentInstance {
            agent_instance_key: key,
        })
        .map_err(|e| engine_err("complete agent instance error", &e))?;
        to_json(&self.snapshot_value(None))
    }
}

/// The lean (default, no `read-model`) build's positional methods that have a
/// `handle()` route (#2046). The lean build does not link the REST driver, so
/// they keep their direct-`Command` implementations here, each `@deprecated`
/// in favour of the route it names. The `read-model` build replaces this whole
/// block with thin `handle()` wrappers (`facade.rs`).
#[cfg(not(feature = "read-model"))]
#[wasm_bindgen]
impl TestEngine {
    /// Evaluate a deployed decision by id against the given variables — the
    /// standalone counterpart to a business rule task's in-line evaluation (the
    /// engine's `EvaluateDecision` command, exactly as the gateway runs it). The
    /// decision must already be deployed (via `deploy`/`deployDecision`). The
    /// evaluation is recorded as a decision instance with its own minted
    /// `decisionEvaluationKey` and no process instance — a failed one too
    /// (Zeebe parity, #1292). `variables_json` is a JSON object string (`"{}"` /
    /// `""` for none). Returns
    /// `{ "decisionId": ..., "decisionKey": ..., "decisionEvaluationKey": ..., "output": <value> }`
    /// on success, or throws a JS error carrying an "unknown decision" or
    /// evaluation-failure message.
    ///
    /// @deprecated Use `handle("POST", "/decision-definitions/evaluation", …)` — the
    /// REST route this method duplicates (served by the `readmodel` build's
    /// `handle()`, which routes this method through it and returns the REST
    /// `EvaluateDecisionResult` — #2163).
    #[wasm_bindgen(js_name = evaluateDecision)]
    pub fn evaluate_decision(
        &mut self,
        decision_id: &str,
        variables_json: &str,
    ) -> Result<String, JsValue> {
        self.guard_paused()?;
        let variables = parse_vars(variables_json)?;
        let result = self
            .evaluate_decision_json(decision_id, variables)
            .map_err(|e| match e {
                DecisionEvalError::Engine(e) => engine_err("evaluate error", &e),
                DecisionEvalError::Evaluation(msg) => js_err(&msg),
            })?;
        to_json(&result)
    }

    /// Parse and deploy a BPMN **or** DMN resource — the one entry point accepts
    /// both (issue #1158). A BPMN process resource deploys as before and returns
    /// `{ "processIds": [...], "snapshot": {...} }`. A DMN decision resource (no
    /// `<process>` element) is routed to decision deployment and returns the same
    /// shape as the `deployDecision` method
    /// (`{ "decisionRequirementsId": ..., "decisionRequirementsKey": ..., "version": N, "decisions": [{ "decisionId", "decisionName", "decisionKey", "version" }], "snapshot": {...} }`),
    /// so a `zeebe:calledDecision` on a business rule task can finally resolve.
    /// On failure it throws a JS error carrying the parse/deploy message for the
    /// format the document most resembles.
    ///
    /// @deprecated Use `handle("POST", "/deployments", …)` — the REST route this
    /// method duplicates (served by the `readmodel` build's `handle()`, which
    /// already routes this method through it — #2046).
    pub fn deploy(&mut self, xml: &str) -> Result<String, JsValue> {
        self.guard_paused()?;
        // Try BPMN first (the common case). A DMN document carries no BPMN
        // `<process>`, so it fails the BPMN parse and falls back to the DMN
        // parser — no fragile up-front content sniffing on the happy path.
        // (see `parsed::parse_resource`, shared with `ParsedDefinitions.parse`).
        let resource = parsed::parse_resource(xml).map_err(|e| js_err(&e))?;
        self.deploy_parsed_resource(resource)
    }

    /// Parse and deploy a DMN decision-requirements resource explicitly. Registers
    /// every `<decision>` it contains (by id) so a business rule task's
    /// `zeebe:calledDecision` resolves and `evaluateDecision` can run it. Returns a
    /// JSON object
    /// `{ "decisionRequirementsId": ..., "decisionRequirementsKey": ..., "version": N, "decisions": [{ "decisionId", "decisionName", "decisionKey", "version" }], "snapshot": {...} }`
    /// on success, or throws a JS error carrying the parse/deploy failure message.
    ///
    /// @deprecated Use `handle("POST", "/deployments", …)` — the REST route this
    /// method duplicates (served by the `readmodel` build's `handle()`, which
    /// already routes this method through it — #2046).
    #[wasm_bindgen(js_name = deployDecision)]
    pub fn deploy_decision(&mut self, xml: &str) -> Result<String, JsValue> {
        self.guard_paused()?;
        let drg = nanobpmn_engine_core::dmn::parse_dmn(xml)
            .map_err(|e| js_err(&format!("parse error: {e}")))?;
        to_json(&self.deploy_decision_drg(drg)?)
    }

    /// Deploy a single `form-js` `.form` resource (the verbatim form-js JSON
    /// document). Mirrors the native deploy decomposition, which registers a
    /// `.form` resource as a [`Command::DeployForms`] (stored, not executed) so
    /// `getFormByKey` can serve its schema. The form-js document's `id` is the
    /// form identifier used for versioning/lookup — a body without a non-empty
    /// string `id` is a client error (native parity). The deploy resource name is
    /// derived as `<id>.form`.
    ///
    /// Returns a JSON object
    /// `{ "formKey": "...", "formId": "...", "version": N, "resourceName": "...", "snapshot": {...} }`
    /// on success, or throws a JS error carrying the parse/deploy failure message.
    ///
    /// @deprecated Use `handle("POST", "/deployments", …)` — the REST route this
    /// method duplicates (served by the `readmodel` build's `handle()`, which
    /// already routes this method through it — #2046).
    #[wasm_bindgen(js_name = deployForm)]
    pub fn deploy_form(&mut self, schema: &str) -> Result<String, JsValue> {
        self.guard_paused()?;
        let id = form_id_of(schema).ok_or_else(|| {
            js_err(
                "invalid form: not a valid form-js document (expected a JSON object \
                 with a non-empty string \"id\")",
            )
        })?;
        let resource_name = format!("{id}.form");
        self.apply(Command::DeployForms(vec![FormResource {
            id: id.clone(),
            resource_name: resource_name.clone(),
            schema: schema.to_string(),
            // The form-js document's optional `versionTag` is matched by a
            // `versionTag`-bound user-task form (#1193).
            version_tag: nanobpmn_engine_core::form_version_tag_of(schema),
        }]))
        .map_err(|e| engine_err("deploy error", &e))?;
        // Resolve from post-apply state rather than the emitted events: an
        // idempotent redeploy of the identical latest form emits no
        // `FormDeployed` event, but the deploy still succeeds and must return
        // the existing identity (native parity — the server builds responses
        // from resolved state, not events).
        let (form_key, version) = self
            .engine
            .state()
            .forms
            .get(&id)
            .map(|f| (f.key, f.version))
            .ok_or_else(|| js_err("deploy error: form not found after deploy"))?;
        let snapshot = self.snapshot_value(None);
        to_json(&serde_json::json!({
            "formKey": form_key.to_string(),
            "formId": id,
            "version": version,
            "resourceName": resource_name,
            "snapshot": snapshot,
        }))
    }

    /// Deploy a single generic resource (any deployed file that is not a
    /// BPMN/DMN/form — e.g. a Markdown agent prompt) under `resource_name` with
    /// the given verbatim `content`. Mirrors the native deploy decomposition,
    /// which registers such a file as a [`Command::DeployGenericResources`]
    /// (stored, not executed) so `getResourceByKey` can serve its content. The
    /// `resource_id` is the filename (`resource_name`), matching Zeebe's default
    /// resource transformer.
    ///
    /// Returns a JSON object
    /// `{ "resourceKey": "...", "resourceId": "...", "version": N, "resourceName": "...", "snapshot": {...} }`
    /// on success, or throws a JS error carrying the deploy failure message.
    ///
    /// @deprecated Use `handle("POST", "/deployments", …)` — the REST route this
    /// method duplicates (served by the `readmodel` build's `handle()`, which
    /// already routes this method through it — #2046).
    #[wasm_bindgen(js_name = deployResource)]
    pub fn deploy_resource(
        &mut self,
        resource_name: &str,
        content: &str,
    ) -> Result<String, JsValue> {
        self.guard_paused()?;
        self.apply(Command::DeployGenericResources(vec![GenericResource {
            resource_id: resource_name.to_string(),
            resource_name: resource_name.to_string(),
            content: content.to_string(),
            // The wasm deploy entry point carries no `versionTag` metadata
            // yet, so a generic resource deploys untagged (#1193 wires the
            // engine-side tag storage a future parameter populates).
            version_tag: None,
        }]))
        .map_err(|e| engine_err("deploy error", &e))?;
        // Resolve from post-apply state rather than the emitted events: an
        // idempotent redeploy of the identical latest resource emits no
        // `GenericResourceDeployed` event, but the deploy still succeeds as a
        // no-op and must return the existing identity (native parity — the
        // server builds responses from resolved state, not events).
        let (resource_key, version) = self
            .engine
            .state()
            .resources
            .get(resource_name)
            .map(|r| (r.key, r.version))
            .ok_or_else(|| js_err("deploy error: resource not found after deploy"))?;
        let snapshot = self.snapshot_value(None);
        to_json(&serde_json::json!({
            "resourceKey": resource_key.to_string(),
            "resourceId": resource_name,
            "version": version,
            "resourceName": resource_name,
            "snapshot": snapshot,
        }))
    }

    /// Start a new instance of `process_id`, seeding it with the given variables
    /// (a JSON object string; pass `"{}"` or `""` for none). `version` selects a
    /// specific process **version** number (Zeebe by-id semantics); pass
    /// `undefined`/`null` (or a non-positive value) for the latest version.
    /// `tags_json` (a JSON array of strings) and `business_id` are optional.
    /// Returns the post-run [`Snapshot`] with a top-level `created` field holding
    /// the new instance key.
    ///
    /// @deprecated Use `handle("POST", "/process-instances", …)` — the REST route this
    /// method duplicates (served by the `readmodel` build's `handle()`, which
    /// already routes this method through it — #2046).
    #[wasm_bindgen(js_name = createInstance)]
    pub fn create_instance(
        &mut self,
        process_id: &str,
        variables_json: &str,
        version: Option<i32>,
        tags_json: Option<String>,
        business_id: Option<String>,
    ) -> Result<String, JsValue> {
        self.guard_paused()?;
        let variables = parse_vars(variables_json)?;
        let tags = match tags_json
            .as_deref()
            .map(str::trim)
            .filter(|t| !t.is_empty())
        {
            None => Vec::new(),
            Some(t) => serde_json::from_str::<Vec<String>>(t)
                .map_err(|e| js_err(&format!("invalid tags JSON: {e}")))?,
        };
        let events = self
            .apply(Command::CreateInstance {
                process_id: process_id.to_string(),
                variables,
                tags,
                business_id,
                process_definition_key: None,
                version,
            })
            .map_err(|e| engine_err("create error", &e))?;
        let created = events.iter().find_map(|e| match e {
            Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
            _ => None,
        });
        to_json(&self.snapshot_value(created))
    }

    /// Complete a waiting job by key, merging `variables_json` (a JSON object
    /// string) into the instance. The job is activated first if it has not been
    /// already, so the UI can complete a freshly-created job directly.
    ///
    /// @deprecated Use `handle("POST", "/jobs/{jobKey}/completion", …)` — the REST route this
    /// method duplicates (served by the `readmodel` build's `handle()`, which
    /// already routes this method through it — #2046).
    #[wasm_bindgen(js_name = completeJob)]
    pub fn complete_job(
        &mut self,
        job_key: &str,
        variables_json: &str,
        lease_token: Option<String>,
    ) -> Result<String, JsValue> {
        self.guard_paused()?;
        let key = parse_key(job_key)?;
        let variables = parse_vars(variables_json)?;
        if lease_token.is_none() {
            self.ensure_activated(key)?;
        }
        self.apply(Command::CompleteJob {
            job_key: key,
            attribution: None,
            lease_token,
            variables,
            adhoc_result: None,
            task_listener_result: None,
            business_id: None,
        })
        .map_err(|e| engine_err("complete error", &e))?;
        to_json(&self.snapshot_value(None))
    }

    /// Fail a waiting job by key with the given remaining `retries` and message.
    /// With no retries left this raises an incident (visible in the snapshot).
    /// `retry_back_off_ms` (optional) delays re-activation like REST `retryBackOff`.
    ///
    /// @deprecated Use `handle("POST", "/jobs/{jobKey}/failure", …)` — the REST route this
    /// method duplicates (served by the `readmodel` build's `handle()`, which
    /// already routes this method through it — #2046).
    #[wasm_bindgen(js_name = failJob)]
    pub fn fail_job(
        &mut self,
        job_key: &str,
        retries: i32,
        message: &str,
        lease_token: Option<String>,
        retry_back_off_ms: Option<f64>,
    ) -> Result<String, JsValue> {
        self.guard_paused()?;
        let key = parse_key(job_key)?;
        if lease_token.is_none() {
            self.ensure_activated(key)?;
        }
        self.apply(Command::FailJob {
            job_key: key,
            attribution: None,
            lease_token,
            retries,
            error_message: message.to_string(),
            retry_back_off: back_off_ms(retry_back_off_ms),
            variables: Default::default(),
        })
        .map_err(|e| engine_err("fail error", &e))?;
        to_json(&self.snapshot_value(None))
    }

    /// Activate up to `max_jobs` `Created` jobs of `job_type`, locking them to
    /// `worker` until `now + timeout_ms`. Returns a JSON array of activated jobs
    /// (key, type, instance/element, retries, variables) for the dispatch loop to
    /// hand to worker handlers. The host owns the wall clock via `tickNow`.
    ///
    /// @deprecated Use `handle("POST", "/jobs/activation", …)` — the REST route this
    /// method duplicates (served by the `readmodel` build's `handle()`, which
    /// already routes this method through it — #2046).
    #[wasm_bindgen(js_name = activateJobs)]
    pub fn activate_jobs(
        &mut self,
        job_type: &str,
        max_jobs: u32,
        timeout_ms: f64,
        worker: &str,
        with_lease: Option<bool>,
    ) -> Result<String, JsValue> {
        self.guard_paused()?;
        let now = self.now;
        let timeout = if timeout_ms.is_finite() && timeout_ms > 0.0 {
            timeout_ms as u64
        } else {
            30_000
        };
        let events = self
            .apply(Command::activate_jobs_with_options(
                job_type,
                worker,
                (max_jobs.max(1)) as usize,
                timeout,
                now,
                JobActivationOptions {
                    with_lease: with_lease.unwrap_or(false),
                    ..Default::default()
                },
            ))
            .map_err(|e| engine_err("activate error", &e))?;
        // Derive the returned job keys from the `JobActivated` events *this*
        // call emitted — not by scanning all `Activated` jobs, which would also
        // surface jobs locked by earlier `activateJobs` calls and could exceed
        // `max_jobs`. Each is then projected through the engine's canonical
        // `ActivatedJob` snapshot so the console TestEngine surfaces the same
        // Zeebe field set as the server/FFI paths (custom headers,
        // process-definition identity, tags, priority).
        let keys: Vec<_> = events
            .iter()
            .filter_map(|ev| match ev {
                Event::JobActivated { job_key, .. } => Some(*job_key),
                _ => None,
            })
            .collect();
        let out: Vec<serde_json::Value> = keys
            .iter()
            .filter_map(|k| self.engine.activated_job(*k))
            .map(|j| {
                serde_json::json!({
                    "key": j.key.to_string(),
                    "type": j.job_type,
                    "instanceKey": j.instance_key.to_string(),
                    "elementInstanceKey": j.element_instance_key.to_string(),
                    "elementId": j.element_id,
                    "bpmnProcessId": j.bpmn_process_id,
                    "processDefinitionKey": j.process_definition_key.to_string(),
                    "processDefinitionVersion": j.process_definition_version,
                    "worker": j.worker,
                    "retries": j.retries,
                    "deadline": j.deadline,
                    "priority": j.priority,
                    "customHeaders": j.custom_headers,
                    "tags": j.tags,
                    "businessId": j.business_id,
                    "variables": vars_to_json(&j.variables),
                    "jobLeaseToken": j.lease_token,
                })
            })
            .collect();
        to_json(&serde_json::Value::Array(out))
    }

    /// Throw a BPMN business error from a waiting job by key. If the job's
    /// activity has a matching error boundary/event-subprocess catch it is
    /// interrupted and the error-handling path runs; otherwise an incident is
    /// raised. The job is activated first if needed, so the UI can throw an
    /// error directly from a freshly-created job. `variables_json` (optional
    /// JSON object) is the error's `variables`. Returns the snapshot.
    ///
    /// @deprecated Use `handle("POST", "/jobs/{jobKey}/error", …)` — the REST route this
    /// method duplicates (served by the `readmodel` build's `handle()`, which
    /// already routes this method through it — #2046).
    #[wasm_bindgen(js_name = throwError)]
    pub fn throw_error(
        &mut self,
        job_key: &str,
        error_code: &str,
        error_message: &str,
        lease_token: Option<String>,
        variables_json: Option<String>,
    ) -> Result<String, JsValue> {
        self.guard_paused()?;
        let key = parse_key(job_key)?;
        let variables = parse_vars(variables_json.as_deref().unwrap_or_default())?;
        if lease_token.is_none() {
            self.ensure_activated(key)?;
        }
        self.apply(Command::ThrowJobError {
            job_key: key,
            attribution: None,
            error_code: error_code.to_string(),
            error_message: error_message.to_string(),
            variables,
            lease_token,
        })
        .map_err(|e| engine_err("throw error", &e))?;
        to_json(&self.snapshot_value(None))
    }

    /// Merge variables into a scope (a process-instance key or an element-instance
    /// key). When `local` is true the values are written strictly into the target
    /// scope; otherwise they propagate upward to the nearest ancestor scope that
    /// defines each name (Zeebe `SetVariables` semantics). Returns the snapshot.
    ///
    /// @deprecated Use `handle("PUT", "/element-instances/{elementInstanceKey}/variables", …)` — the REST route this
    /// method duplicates (served by the `readmodel` build's `handle()`, which
    /// already routes this method through it — #2046).
    #[wasm_bindgen(js_name = setVariables)]
    pub fn set_variables(
        &mut self,
        scope_key: &str,
        variables_json: &str,
        local: bool,
    ) -> Result<String, JsValue> {
        self.guard_paused()?;
        let key = parse_key(scope_key)?;
        let variables = parse_vars(variables_json)?;
        self.apply(Command::SetVariables {
            scope_key: key,
            variables,
            local,
        })
        .map_err(|e| engine_err("set variables error", &e))?;
        to_json(&self.snapshot_value(None))
    }

    /// Broadcast a signal by name to **every** open subscription that matches,
    /// across all instances, merging `variables_json` into each correlated
    /// instance. Signals correlate by name only and are not buffered. Returns
    /// the snapshot.
    ///
    /// @deprecated Use `handle("POST", "/signals/broadcast", …)` — the REST route this
    /// method duplicates (served by the `readmodel` build's `handle()`, which
    /// already routes this method through it — #2046).
    #[wasm_bindgen(js_name = broadcastSignal)]
    pub fn broadcast_signal(
        &mut self,
        signal_name: &str,
        variables_json: &str,
    ) -> Result<String, JsValue> {
        self.guard_paused()?;
        let variables = parse_vars(variables_json)?;
        self.apply(Command::BroadcastSignal {
            signal_key: None,
            signal_name: signal_name.to_string(),
            variables,
        })
        .map_err(|e| engine_err("broadcast signal error", &e))?;
        to_json(&self.snapshot_value(None))
    }

    /// Cancel (terminate) a running process instance by key. Every token is
    /// discarded, pending jobs are canceled, and the instance transitions to
    /// `Terminated`. Returns the snapshot.
    ///
    /// @deprecated Use `handle("POST", "/process-instances/{processInstanceKey}/cancellation", …)` — the REST route this
    /// method duplicates (served by the `readmodel` build's `handle()`, which
    /// already routes this method through it — #2046).
    #[wasm_bindgen(js_name = cancelInstance)]
    pub fn cancel_instance(&mut self, instance_key: &str) -> Result<String, JsValue> {
        self.guard_paused()?;
        let key = parse_key(instance_key)?;
        self.apply(Command::cancel_instance_including_suspended(key))
            .map_err(|e| engine_err("cancel instance error", &e))?;
        to_json(&self.snapshot_value(None))
    }

    /// Complete a waiting user task by key, merging `variables_json` into the
    /// instance before the parked token resumes. The task must be in the
    /// `Created` state. Returns the snapshot.
    ///
    /// @deprecated Use `handle("POST", "/user-tasks/{userTaskKey}/completion", …)` — the REST route this
    /// method duplicates (served by the `readmodel` build's `handle()`, which
    /// already routes this method through it — #2046).
    #[wasm_bindgen(js_name = completeUserTask)]
    pub fn complete_user_task(
        &mut self,
        user_task_key: &str,
        variables_json: &str,
    ) -> Result<String, JsValue> {
        self.guard_paused()?;
        let key = parse_key(user_task_key)?;
        let variables = parse_vars(variables_json)?;
        self.apply(Command::CompleteUserTask {
            user_task_key: key,
            variables,
        })
        .map_err(|e| engine_err("complete user task error", &e))?;
        to_json(&self.snapshot_value(None))
    }

    /// Assign a user task to `assignee`. When `allow_override` is false and the
    /// task already has an assignee the command is rejected (it must be
    /// unassigned first). Returns the snapshot.
    ///
    /// @deprecated Use `handle("POST", "/user-tasks/{userTaskKey}/assignment", …)` — the REST route this
    /// method duplicates (served by the `readmodel` build's `handle()`, which
    /// already routes this method through it — #2046).
    #[wasm_bindgen(js_name = assignUserTask)]
    pub fn assign_user_task(
        &mut self,
        user_task_key: &str,
        assignee: &str,
        allow_override: bool,
    ) -> Result<String, JsValue> {
        self.guard_paused()?;
        let key = parse_key(user_task_key)?;
        self.apply(Command::AssignUserTask {
            user_task_key: key,
            assignee: assignee.to_string(),
            allow_override,
        })
        .map_err(|e| engine_err("assign user task error", &e))?;
        to_json(&self.snapshot_value(None))
    }

    /// Clear a user task's assignee. The task must be in the `Created` state.
    /// Returns the snapshot.
    ///
    /// @deprecated Use `handle("DELETE", "/user-tasks/{userTaskKey}/assignee", …)` — the REST route this
    /// method duplicates (served by the `readmodel` build's `handle()`, which
    /// already routes this method through it — #2046).
    #[wasm_bindgen(js_name = unassignUserTask)]
    pub fn unassign_user_task(&mut self, user_task_key: &str) -> Result<String, JsValue> {
        self.guard_paused()?;
        let key = parse_key(user_task_key)?;
        self.apply(Command::UnassignUserTask { user_task_key: key })
            .map_err(|e| engine_err("unassign user task error", &e))?;
        to_json(&self.snapshot_value(None))
    }
}

#[cfg(feature = "read-model")]
impl TestEngine {
    /// Fold the newly-emitted `events` into the in-memory read model so the REST
    /// read methods stay consistent with `self.log`. Best-effort: a projection
    /// error must never abort a simulation step (the read channel is auxiliary),
    /// so it is surfaced to `console.error` for debuggability rather than
    /// propagated.
    fn project_read_model(&self, events: &[Event]) {
        if events.is_empty() {
            return;
        }
        let refs: Vec<&Event> = events.iter().collect();
        if let Err(e) = self.read_model.export(&refs) {
            console_error(&format!("nano read-model projection failed: {e}"));
        }
    }
}

/// Open a fresh in-memory read model for the test engine. `ReadStore::open(None)`
/// opens an ephemeral `:memory:` SQLite on every target — backed by the wasm
/// MemoryVFS on `wasm32` and by the native (bundled) C SQLite on host builds (the
/// backend is selected per target in `Cargo.toml`). Opening a pristine in-RAM
/// database cannot fail in practice, so a failure here is an unrecoverable
/// environment bug and is surfaced as a panic.
#[cfg(feature = "read-model")]
fn open_read_model() -> ReadStore {
    #[allow(
        clippy::expect_used,
        reason = "opening a pristine ephemeral in-memory SQLite cannot fail in \
                  practice; a failure is an unrecoverable environment bug"
    )]
    ReadStore::open(None).expect("open in-memory read model")
}

impl Default for TestEngine {
    fn default() -> Self {
        Self::new()
    }
}

fn decode_trace(json: &str) -> Result<Vec<LogEntry>, String> {
    let records: Vec<serde_json::Map<String, serde_json::Value>> =
        serde_json::from_str(json).map_err(|e| format!("invalid event trace: {e}"))?;
    records
        .into_iter()
        .enumerate()
        .map(|(index, mut record)| {
            let seq = record
                .remove("seq")
                .and_then(|v| v.as_u64())
                .filter(|seq| *seq == index as u64 + 1)
                .ok_or_else(|| "event trace must be complete and sequential".to_string())?;
            let now = record
                .remove("now")
                .and_then(|v| v.as_u64())
                .ok_or_else(|| "event trace requires an unsigned clock".to_string())?;
            let kind = record
                .remove("type")
                .and_then(|v| v.as_str().map(str::to_owned))
                .ok_or_else(|| "event trace requires an event type".to_string())?;
            let event = nanobpmn_engine_core::decode_event_json(
                &serde_json::json!({kind: record}).to_string(),
            )
            .map_err(|e| format!("invalid replay event: {e}"))?;
            Ok(LogEntry { seq, now, event })
        })
        .collect()
}

impl TestEngine {
    /// Reject a state-mutating call while a debug run is paused mid-command. The
    /// paused engine holds an *intermediate* state — a partially-applied command
    /// that a normal run-to-completion (RTC) engine can never observe. Letting
    /// another command (`completeJob`, `advanceTime`, `tickNow`, …) build on it
    /// would produce states the production engine cannot represent, so the
    /// contract is: while `debugIsPaused`, the only permitted mutations are
    /// `debugResume`, `debugStep`, `debugClear`, and `reset`. Everything else
    /// must first finish or discard the run.
    fn guard_paused(&self) -> Result<(), JsValue> {
        self.check_not_paused().map_err(js_err)
    }

    /// Native-testable core of [`TestEngine::guard_paused`]: `Err(msg)` while a
    /// debug run is paused, `Ok` otherwise. Kept `&str`-typed (not `JsValue`) so
    /// unit tests can assert the rejection without constructing a `JsValue`,
    /// which aborts off the wasm target.
    fn check_not_paused(&self) -> Result<(), &'static str> {
        if self.debug_is_paused() {
            return Err(
                "cannot mutate the engine while a debug run is paused; call debugResume, debugStep, debugClear, or reset first",
            );
        }
        Ok(())
    }

    #[cfg(not(feature = "read-model"))]
    /// [`evaluateDecision`](Self::evaluate_decision) without the JS boundary
    /// (host-testable): applies `EvaluateDecision` and shapes the result, or
    /// the error message the JS caller sees.
    fn evaluate_decision_json(
        &mut self,
        decision_id: &str,
        variables: BTreeMap<String, Value>,
    ) -> Result<serde_json::Value, DecisionEvalError> {
        let events = self
            .apply(Command::EvaluateDecision {
                decision: nanobpmn_engine_core::DecisionReference::Id(decision_id.to_string()),
                variables,
            })
            .map_err(DecisionEvalError::Engine)?;
        let evaluated = events
            .iter()
            .find(|e| matches!(e, Event::DecisionEvaluated { .. }))
            .ok_or_else(|| {
                DecisionEvalError::Evaluation("evaluate error: no evaluation was recorded".into())
            })?;
        let Event::DecisionEvaluated {
            decision_key,
            decision_output,
            failure,
            ..
        } = evaluated
        else {
            unreachable!()
        };
        if let Some(failure) = failure {
            return Err(DecisionEvalError::Evaluation(format!(
                "evaluate error: failed to evaluate decision '{}': {}",
                failure.failed_decision_id, failure.message
            )));
        }
        #[allow(
            clippy::expect_used,
            reason = "a DecisionEvaluated event without a failure always carries \
                      its evaluation key by construction"
        )]
        let evaluation_key = evaluated
            .decision_evaluation_key()
            .expect("DecisionEvaluated identifies its evaluation");
        Ok(serde_json::json!({
            "decisionId": decision_id,
            "decisionKey": decision_key.to_string(),
            "decisionEvaluationKey": evaluation_key.to_string(),
            "output": value_to_json(decision_output),
        }))
    }

    /// Deploy an already-parsed resource; the single deploy path behind both
    /// [`Self::deploy`] and [`Self::deploy_parsed`].
    fn deploy_parsed_resource(
        &mut self,
        resource: parsed::ParsedResource,
    ) -> Result<String, JsValue> {
        match resource {
            parsed::ParsedResource::Bpmn(defs) => self.deploy_definitions(defs),
            parsed::ParsedResource::Dmn(drg) => to_json(&self.deploy_decision_drg(drg)?),
        }
    }

    /// Register a parsed DRG as a decision deployment and build the response
    /// object. Shared by [`Self::deploy`] (DMN auto-route) and
    /// [`Self::deploy_decision`]. Resolves the assigned identities from post-apply
    /// state rather than the emitted events, so an idempotent redeploy of the
    /// identical latest DRG (which emits no `DecisionDeployed` event) still returns
    /// the existing identity (native parity — the server builds responses from
    /// resolved state, not events).
    fn deploy_decision_drg(
        &mut self,
        drg: nanobpmn_engine_core::dmn::DecisionRequirementsGraph,
    ) -> Result<serde_json::Value, JsValue> {
        let drg_id = drg.id.clone();
        self.apply(Command::DeployDecisionRequirements(vec![drg]))
            .map_err(|e| engine_err("deploy error", &e))?;
        let (drg_key, version, decisions) = {
            let state = self.engine.state();
            let deployed = state.decision_requirements.get(&drg_id).ok_or_else(|| {
                js_err("deploy error: decision requirements not found after deploy")
            })?;
            let decisions: Vec<serde_json::Value> = deployed
                .drg
                .decisions
                .iter()
                .map(|d| {
                    // Every <decision> in a successfully-deployed DRG must be
                    // registered; a missing identity is a deploy bug, so fail
                    // loudly rather than silently emitting null key/version.
                    let identity = state.decisions.get(&d.id).ok_or_else(|| {
                        js_err(&format!(
                            "deploy error: decision '{}' was not registered after deploy",
                            d.id
                        ))
                    })?;
                    Ok(serde_json::json!({
                        "decisionId": d.id,
                        "decisionName": d.name,
                        "decisionKey": identity.key.to_string(),
                        "version": identity.version,
                    }))
                })
                .collect::<Result<Vec<_>, JsValue>>()?;
            (deployed.key, deployed.version, decisions)
        };
        let snapshot = self.snapshot_value(None);
        Ok(serde_json::json!({
            "decisionRequirementsId": drg_id,
            "decisionRequirementsKey": drg_key.to_string(),
            "version": version,
            "decisions": decisions,
            "snapshot": snapshot,
        }))
    }

    /// Deploy already-parsed BPMN definitions: the shared tail of `deploy` and
    /// `deployParsed`.
    fn deploy_definitions(
        &mut self,
        defs: Vec<nanobpmn_engine_core::ProcessDefinition>,
    ) -> Result<String, JsValue> {
        let ids: Vec<String> = defs.iter().map(|d| d.id.clone()).collect();
        self.apply(Command::DeployResources(defs))
            .map_err(|e| engine_err("deploy error", &e))?;
        let snapshot = self.snapshot_value(None);
        to_json(&serde_json::json!({
            "processIds": ids,
            "snapshot": snapshot,
        }))
    }

    /// Apply a command at the current virtual clock, recording the emitted
    /// events in the log.
    fn apply(&mut self, command: Command) -> Result<Vec<Event>, nanobpmn_engine_core::EngineError> {
        let now = self.now;
        let events = self.engine.apply_command_at(command, now)?;
        for ev in &events {
            self.seq += 1;
            self.fold_history(ev);
            self.log.push(LogEntry {
                seq: self.seq,
                now,
                event: ev.clone(),
            });
        }
        #[cfg(feature = "read-model")]
        self.project_read_model(&events);
        Ok(events)
    }

    /// Mirror the newly-emitted tail of the active [`DebugSession`]'s event log
    /// into `self.log` (with seq/now stamps + history folding), so `events()` and
    /// `snapshot()` reflect the paused partial run exactly as a normal command
    /// would. Idempotent per call: only events past `debug_folded` are appended.
    fn fold_debug_delta(&mut self) {
        let Some(session) = self.debug.as_ref() else {
            return;
        };
        let full = session.log();
        if self.debug_folded >= full.len() {
            return;
        }
        // Copy the new tail out of the session so the immutable `&self.debug`
        // borrow ends before we mutate `self.seq`/`self.log`/`self.history`
        // below; the events are then *moved* (not re-cloned) into `self.log`.
        let now = self.debug_now;
        let new_events: Vec<Event> = full[self.debug_folded..].to_vec();
        self.debug_folded = full.len();
        #[cfg(feature = "read-model")]
        self.project_read_model(&new_events);
        for ev in new_events {
            self.seq += 1;
            self.fold_history(&ev);
            self.log.push(LogEntry {
                seq: self.seq,
                now,
                event: ev,
            });
        }
    }

    /// The debug state DTO returned by every `debug*` method: whether the run is
    /// paused, the current event count, and the elements currently active (an
    /// `ElementActivated` with no matching `ElementCompleted`/`ElementTerminated`) — the set a diagram
    /// view highlights while paused.
    fn debug_state(&self) -> serde_json::Value {
        serde_json::json!({
            "paused": self.debug_is_paused(),
            "seq": self.seq,
            "activeElements": self.active_elements(),
        })
    }

    /// Elements with a live token, read straight from the engine's authoritative
    /// per-instance active-token map (the same source [`TestEngine::snapshot_value`]
    /// uses) rather than re-scanning the event log. Deduplicated, ordered by
    /// element-instance key (creation order) — the set a diagram view highlights
    /// while paused.
    fn active_elements(&self) -> Vec<String> {
        let mut tokens: Vec<(String, String)> = self
            .engine
            .state()
            .instances
            .values()
            .flat_map(|inst| {
                inst.active
                    .iter()
                    .map(|(k, eid)| (k.to_string(), eid.clone()))
            })
            .collect();
        tokens.sort_by(|a, b| cmp_key(&a.0, &b.0));
        let mut seen = std::collections::BTreeSet::new();
        tokens
            .into_iter()
            .filter_map(|(_, id)| seen.insert(id.clone()).then_some(id))
            .collect()
    }

    /// Fold one emitted event into the cumulative history aggregates that back
    /// the snapshot's `elementStats.completed`, `takenSequenceFlows` and
    /// `decisionInstances` fields, so `snapshot` never re-scans the full log.
    fn fold_history(&mut self, ev: &Event) {
        match ev {
            Event::ElementCompleted { element_id, .. } => {
                *self
                    .history
                    .completed_counts
                    .entry(element_id.clone())
                    .or_default() += 1;
            }
            Event::SequenceFlowTaken { from, to, .. } => {
                self.history.taken_flows.insert((from.clone(), to.clone()));
            }
            Event::DecisionEvaluated {
                instance_key,
                element_id,
                decision_key,
                decision_id,
                decision_output,
                evaluated_at,
                failure,
                ..
            } => {
                #[allow(
                    clippy::expect_used,
                    reason = "a DecisionEvaluated event always carries its evaluation \
                              key by construction"
                )]
                let decision_evaluation_key = ev
                    .decision_evaluation_key()
                    .expect("DecisionEvaluated identifies its evaluation")
                    .to_string();
                self.history.decisions.push(DecisionInstanceDto {
                    decision_evaluation_key,
                    instance_key: instance_key.to_string(),
                    element_id: element_id.clone(),
                    decision_key: decision_key.to_string(),
                    decision_id: decision_id.clone(),
                    output: value_to_json(decision_output),
                    evaluated_at: *evaluated_at,
                    state: if failure.is_some() {
                        "FAILED"
                    } else {
                        "EVALUATED"
                    },
                    evaluation_failure: failure.as_ref().map(|f| f.message.clone()),
                });
            }
            _ => {}
        }
    }

    /// Activate the job's type so a `Created` job can be completed/failed. A job
    /// that has already been activated is left as-is.
    ///
    /// A missing job is left for the caller's command to reject, so it surfaces
    /// as the typed `JobNotFound` (ProblemDetail 404 via [`engine_err`]) with the
    /// caller's own context — never a bare string (#1937).
    fn ensure_activated(&mut self, job_key: u64) -> Result<(), JsValue> {
        let Some((state, leased)) = self
            .engine
            .state()
            .jobs
            .get(&job_key)
            .map(|j| (j.state, j.lease_token.is_some()))
        else {
            return Ok(());
        };
        // Already activated (or terminal) — nothing to do; completion is by key.
        if state != JobState::Created || leased {
            return Ok(());
        }
        let now = self.now;
        self.apply(Command::ActivateJobsByKey {
            job_keys: vec![job_key],
            worker: "modeler".to_string(),
            timeout: u64::MAX / 4,
            now,
            fetch_variables: Vec::new(),
            with_lease: false,
        })
        .map_err(|e| engine_err("activate error", &e))?;
        Ok(())
    }

    fn snapshot_value(&self, created: Option<u64>) -> serde_json::Value {
        let state = self.engine.state();

        let mut instances: Vec<InstanceDto> = state
            .instances
            .values()
            .map(|inst| {
                let mut active: Vec<ActiveEl> = inst
                    .active
                    .iter()
                    .map(|(k, eid)| ActiveEl {
                        key: k.to_string(),
                        element_id: eid.clone(),
                    })
                    .collect();
                active.sort_by(|a, b| cmp_key(&a.key, &b.key));
                InstanceDto {
                    key: inst.key.to_string(),
                    process_id: inst.process_id.clone(),
                    state: instance_state(&inst.state),
                    completed: !matches!(
                        inst.state,
                        ProcessInstanceState::Active | ProcessInstanceState::Suspended
                    ),
                    active_elements: active,
                    variables: vars_to_json(&inst.variables),
                }
            })
            .collect();
        instances.sort_by(|a, b| cmp_key(&a.key, &b.key));

        let mut jobs: Vec<JobDto> = state
            .jobs
            .values()
            .filter(|j| matches!(j.state, JobState::Created | JobState::Activated))
            .map(|j| JobDto {
                key: j.key.to_string(),
                instance_key: j.instance_key.to_string(),
                element_instance_key: j.element_instance_key.to_string(),
                element_id: j.element_id.clone(),
                job_type: j.job_type.clone(),
                state: job_state(&j.state),
                retries: j.retries,
            })
            .collect();
        jobs.sort_by(|a, b| cmp_key(&a.key, &b.key));

        let mut incidents: Vec<IncidentDto> = state
            .incidents
            .values()
            .filter(|i| i.state == IncidentState::Active)
            .map(|i| IncidentDto {
                key: i.key.to_string(),
                instance_key: i.instance_key.to_string(),
                element_id: i.element_id.clone(),
                kind: incident_kind_tag(&i.kind).to_string(),
                reason: i.reason.clone(),
            })
            .collect();
        incidents.sort_by(|a, b| cmp_key(&a.key, &b.key));

        let mut timers: Vec<TimerDto> = state
            .timers
            .values()
            .filter(|t| t.state == TimerState::Created)
            .map(|t| TimerDto {
                key: t.key.to_string(),
                instance_key: t.instance_key.to_string(),
                element_instance_key: t.element_instance_key.to_string(),
                element_id: t.element_id.clone(),
                due_at: t.due_at,
                due_in_ms: t.due_at.saturating_sub(self.now),
            })
            .collect();
        timers.sort_by_key(|a| a.due_at);

        // User tasks parked on `userTask` elements (Created = waiting for a human;
        // Completed/Canceled retained for audit). Play renders Created tasks in
        // its task panel and lets the user complete/assign them.
        let mut user_tasks: Vec<UserTaskDto> = state
            .user_tasks
            .values()
            .map(|t| UserTaskDto {
                key: t.key.to_string(),
                instance_key: t.instance_key.to_string(),
                element_instance_key: t.element_instance_key.to_string(),
                element_id: t.element_id.clone(),
                state: user_task_state(&t.state),
                assignee: t.assignee.clone(),
                candidate_groups: t.candidate_groups.clone(),
                candidate_users: t.candidate_users.clone(),
                due_date: t.due_date.clone(),
                follow_up_date: t.follow_up_date.clone(),
                priority: t.priority,
            })
            .collect();
        user_tasks.sort_by(|a, b| cmp_key(&a.key, &b.key));

        // Open message subscriptions (waiting catch/boundary events). Play's
        // message-correlation panel needs the name + resolved correlation key.
        let mut message_subscriptions: Vec<MessageSubscriptionDto> = state
            .message_subscriptions
            .values()
            .filter(|s| {
                matches!(
                    s.state,
                    MessageSubscriptionState::Open | MessageSubscriptionState::Opening
                )
            })
            .map(|s| MessageSubscriptionDto {
                key: s.key.to_string(),
                instance_key: s.instance_key.to_string(),
                element_instance_key: s.element_instance_key.to_string(),
                element_id: s.element_id.clone(),
                message_name: s.message_name.clone(),
                correlation_key: s.correlation_key.clone(),
                kind: subscription_kind_tag(&s.kind).to_string(),
            })
            .collect();
        message_subscriptions.sort_by(|a, b| cmp_key(&a.key, &b.key));

        // Open signal subscriptions (waiting signal catch/boundary events). Play's
        // signal-broadcast panel lists the signal names currently awaited.
        let mut signal_subscriptions: Vec<SignalSubscriptionDto> = state
            .signal_subscriptions
            .values()
            .filter(|s| {
                matches!(
                    s.state,
                    MessageSubscriptionState::Open | MessageSubscriptionState::Opening
                )
            })
            .map(|s| SignalSubscriptionDto {
                key: s.key.to_string(),
                instance_key: s.instance_key.to_string(),
                element_instance_key: s.element_instance_key.to_string(),
                element_id: s.element_id.clone(),
                signal_name: s.signal_name.clone(),
                kind: subscription_kind_tag(&s.kind).to_string(),
            })
            .collect();
        signal_subscriptions.sort_by(|a, b| cmp_key(&a.key, &b.key));

        // Per-element token statistics for diagram overlays. `active` is the
        // current live token count (from instance active elements); `completed`
        // and `incidents` are cumulative counts. `completed` comes from the
        // incrementally-maintained history aggregate (no per-poll log scan).
        let mut stats: BTreeMap<String, ElementStat> = BTreeMap::new();
        for inst in &instances {
            for el in &inst.active_elements {
                stats.entry(el.element_id.clone()).or_default().active += 1;
            }
        }
        for (element_id, count) in &self.history.completed_counts {
            stats.entry(element_id.clone()).or_default().completed += *count;
        }
        // Cumulative sequence flows taken, as (from, to) element-id pairs, for
        // highlighting traversed connections (Play's `fetchSequenceFlows`). The
        // set is maintained incrementally and already deduplicated + sorted.
        let taken_sequence_flows: Vec<SequenceFlowDto> = self
            .history
            .taken_flows
            .iter()
            .map(|(from, to)| SequenceFlowDto {
                from: from.clone(),
                to: to.clone(),
            })
            .collect();
        for inc in &incidents {
            stats.entry(inc.element_id.clone()).or_default().incidents += 1;
        }
        let mut element_stats: Vec<ElementStatDto> = stats
            .into_iter()
            .map(|(element_id, s)| ElementStatDto {
                element_id,
                active: s.active,
                completed: s.completed,
                incidents: s.incidents,
            })
            .collect();
        element_stats.sort_by(|a, b| a.element_id.cmp(&b.element_id));

        // Evaluated decision instances (from `businessRuleTask`/DMN), collected
        // incrementally from the `DecisionEvaluated` audit events (Play's
        // `fetchDecisionInstances`). Not part of live engine state.
        let mut decision_instances: Vec<DecisionInstanceDto> = self.history.decisions.clone();
        decision_instances
            .sort_by(|a, b| cmp_key(&a.decision_evaluation_key, &b.decision_evaluation_key));

        // Unions for one-shot diagram highlighting.
        let mut active_element_ids: Vec<String> = instances
            .iter()
            .flat_map(|i| i.active_elements.iter().map(|e| e.element_id.clone()))
            .collect();
        active_element_ids.sort();
        active_element_ids.dedup();
        let mut incident_element_ids: Vec<String> =
            incidents.iter().map(|i| i.element_id.clone()).collect();
        incident_element_ids.sort();
        incident_element_ids.dedup();

        let total_instances = instances.len();
        let completed_instances = instances.iter().filter(|i| i.completed).count();

        let snap = Snapshot {
            now: self.now,
            event_count: self.seq,
            created: created.map(|k| k.to_string()),
            total_instances,
            completed_instances,
            instances,
            jobs,
            incidents,
            timers,
            user_tasks,
            message_subscriptions,
            signal_subscriptions,
            element_stats,
            taken_sequence_flows,
            decision_instances,
            active_element_ids,
            incident_element_ids,
        };
        serde_json::to_value(&snap).unwrap_or(serde_json::Value::Null)
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Snapshot {
    now: u64,
    event_count: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    created: Option<String>,
    total_instances: usize,
    completed_instances: usize,
    instances: Vec<InstanceDto>,
    jobs: Vec<JobDto>,
    incidents: Vec<IncidentDto>,
    timers: Vec<TimerDto>,
    user_tasks: Vec<UserTaskDto>,
    message_subscriptions: Vec<MessageSubscriptionDto>,
    signal_subscriptions: Vec<SignalSubscriptionDto>,
    element_stats: Vec<ElementStatDto>,
    taken_sequence_flows: Vec<SequenceFlowDto>,
    decision_instances: Vec<DecisionInstanceDto>,
    active_element_ids: Vec<String>,
    incident_element_ids: Vec<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct InstanceDto {
    key: String,
    process_id: String,
    state: String,
    completed: bool,
    active_elements: Vec<ActiveEl>,
    variables: serde_json::Value,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ActiveEl {
    key: String,
    element_id: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct JobDto {
    key: String,
    instance_key: String,
    /// The element instance that owns this wait (#3107). For a wait an
    /// event-based gateway opened it is the GATEWAY's element instance
    /// (Zeebe parity), not the target catch named by `element_id`.
    element_instance_key: String,
    element_id: String,
    job_type: String,
    state: String,
    retries: i32,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct IncidentDto {
    key: String,
    instance_key: String,
    element_id: String,
    kind: String,
    reason: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct TimerDto {
    key: String,
    instance_key: String,
    /// The element instance that owns this wait (#3107). For a wait an
    /// event-based gateway opened it is the GATEWAY's element instance
    /// (Zeebe parity), not the target catch named by `element_id`.
    element_instance_key: String,
    element_id: String,
    due_at: u64,
    due_in_ms: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct UserTaskDto {
    key: String,
    instance_key: String,
    element_instance_key: String,
    element_id: String,
    state: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    assignee: Option<String>,
    candidate_groups: Vec<String>,
    candidate_users: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    due_date: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    follow_up_date: Option<String>,
    priority: i32,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct MessageSubscriptionDto {
    key: String,
    instance_key: String,
    /// The element instance that owns this wait (#3107). For a wait an
    /// event-based gateway opened it is the GATEWAY's element instance
    /// (Zeebe parity), not the target catch named by `element_id`.
    element_instance_key: String,
    element_id: String,
    message_name: String,
    correlation_key: String,
    kind: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SignalSubscriptionDto {
    key: String,
    instance_key: String,
    /// The element instance that owns this wait (#3107). For a wait an
    /// event-based gateway opened it is the GATEWAY's element instance
    /// (Zeebe parity), not the target catch named by `element_id`.
    element_instance_key: String,
    element_id: String,
    signal_name: String,
    kind: String,
}

/// Cumulative per-element counters accumulated while building a snapshot.
#[derive(Default)]
struct ElementStat {
    active: u64,
    completed: u64,
    incidents: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ElementStatDto {
    element_id: String,
    active: u64,
    completed: u64,
    incidents: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SequenceFlowDto {
    from: String,
    to: String,
}

#[derive(Serialize, Clone)]
#[serde(rename_all = "camelCase")]
struct DecisionInstanceDto {
    /// The evaluation's own key (#1292): distinct per evaluation, so repeat
    /// evaluations of one decision are distinct decision instances.
    decision_evaluation_key: String,
    /// `"0"` for a standalone `evaluateDecision` (no process instance).
    instance_key: String,
    element_id: String,
    decision_key: String,
    decision_id: String,
    output: serde_json::Value,
    evaluated_at: u64,
    /// `EVALUATED` or `FAILED` (a failed evaluation is recorded too).
    state: &'static str,
    /// Why the evaluation failed (`null` when it did not).
    evaluation_failure: Option<String>,
}

/// A stable camelCase discriminant for an incident kind, exposed to the UI
/// instead of Rust `Debug` output so variant renames or formatting changes
/// don't become breaking JSON-API changes.
fn incident_kind_tag(kind: &IncidentKind) -> &'static str {
    match kind {
        IncidentKind::JobNoRetries => "jobNoRetries",
        IncidentKind::NoMatchingSequenceFlow => "noMatchingSequenceFlow",
        IncidentKind::ExpressionEvaluation => "expressionEvaluation",
        IncidentKind::UnhandledError => "unhandledError",
        IncidentKind::DecisionEvaluation => "decisionEvaluation",
        IncidentKind::CalledElementError => "calledElementError",
        // Every `zeebe:ioMapping` failure (input or output, any element type)
        // shares the one external `ioMapping` taxonomy (REST `IO_MAPPING_ERROR`);
        // the internal resolution re-drive is phase-driven off the incident's
        // `redrive`, not a distinct kind (#946).
        IncidentKind::IoMapping => "ioMapping",
        // A failed value-extraction expression (job type, #1390) — REST
        // `EXTRACT_VALUE_ERROR`.
        IncidentKind::ExtractValueError => "extractValueError",
        // An off-heap orphan's spilled variables were definitively lost (#1384) —
        // a storage-layer durability incident, not a BPMN element failure.
        IncidentKind::VariablesLost => "variablesLost",
        // A wait-free cycle hit the per-command activation budget (#2301).
        IncidentKind::StepBudgetExceeded => "stepBudgetExceeded",
    }
}

/// A stable, camelCase discriminant string for a message/signal subscription
/// kind, exposed to the UI instead of Rust `Debug` output (which is brittle and
/// leaks struct fields). Play only distinguishes intermediate-catch from
/// boundary subscriptions, so the boundary element id is intentionally omitted.
fn subscription_kind_tag(kind: &MessageSubscriptionKind) -> &'static str {
    match kind {
        MessageSubscriptionKind::IntermediateCatch => "intermediateCatch",
        MessageSubscriptionKind::InterruptingBoundary { .. } => "interruptingBoundary",
        MessageSubscriptionKind::NonInterruptingBoundary { .. } => "nonInterruptingBoundary",
        MessageSubscriptionKind::EventSubProcess { .. } => "eventSubProcess",
    }
}

/// Compare two decimal-string entity keys numerically (they are `u64` rendered
/// as decimal), falling back to lexicographic order for any non-numeric key so
/// snapshot ordering stays stable once keys grow past a single digit.
fn cmp_key(a: &str, b: &str) -> std::cmp::Ordering {
    match (a.parse::<u64>(), b.parse::<u64>()) {
        (Ok(x), Ok(y)) => x.cmp(&y),
        _ => a.cmp(b),
    }
}

fn instance_state(s: &ProcessInstanceState) -> String {
    match s {
        ProcessInstanceState::Active => "Active",
        ProcessInstanceState::Suspended => "Suspended",
        ProcessInstanceState::Terminating => "Terminating",
        ProcessInstanceState::Completed => "Completed",
        ProcessInstanceState::Terminated => "Terminated",
    }
    .to_string()
}

fn job_state(s: &JobState) -> String {
    match s {
        JobState::Created => "Created",
        JobState::Activated => "Activated",
        JobState::Completed => "Completed",
        JobState::Failed => "Failed",
        JobState::Errored => "Errored",
        JobState::Canceled => "Canceled",
    }
    .to_string()
}

fn user_task_state(s: &UserTaskState) -> String {
    match s {
        UserTaskState::Created => "Created",
        UserTaskState::Completed => "Completed",
        UserTaskState::Canceled => "Canceled",
    }
    .to_string()
}

/// An engine rejection as a ProblemDetail-shaped JS `Error` (#1937): its
/// `message` is `"<context>: <detail>"` and it carries `status`, `title`,
/// `detail` and `nonRetryable`, all from the ONE mapping the server shares,
/// [`nanobpmn_engine_core::EngineError::problem`] — so the wasm surface and the
/// REST gateway cannot drift.
#[cfg(target_arch = "wasm32")]
fn problem_err(context: &str, status: u16, title: &str, detail: &str, retryable: bool) -> JsValue {
    let err = js_sys::Error::new(&format!("{context}: {detail}"));
    let obj: &JsValue = err.as_ref();
    // `Reflect::set` on a fresh, extensible `Error` object cannot fail.
    let _ = js_sys::Reflect::set(obj, &"status".into(), &JsValue::from(status));
    let _ = js_sys::Reflect::set(obj, &"title".into(), &JsValue::from_str(title));
    let _ = js_sys::Reflect::set(obj, &"detail".into(), &JsValue::from_str(detail));
    let _ = js_sys::Reflect::set(obj, &"nonRetryable".into(), &JsValue::from(!retryable));
    err.into()
}

/// Off wasm32 (host tests): the same catchable panic as [`js_err`], with the
/// shared ProblemDetail fields appended so host callers can assert on them.
#[cfg(not(target_arch = "wasm32"))]
fn problem_err(context: &str, status: u16, title: &str, detail: &str, retryable: bool) -> JsValue {
    js_err(&format!(
        "{context}: {detail} [status={status} title={title} nonRetryable={}]",
        !retryable
    ))
}

/// An engine rejection as a ProblemDetail-shaped error ([`problem_err`]), its
/// fields taken from the shared [`EngineError::problem`](nanobpmn_engine_core::EngineError::problem) mapping.
fn engine_err(context: &str, e: &nanobpmn_engine_core::EngineError) -> JsValue {
    let p = e.problem();
    problem_err(context, p.status, p.title, &p.detail, p.retryable)
}

/// Why `evaluate_decision_json` failed: a typed engine rejection (thrown with
/// the shared ProblemDetail fields via [`engine_err`]) kept apart from a DMN
/// evaluation failure, which is recorded state, not a command rejection.
#[cfg(not(feature = "read-model"))]
#[derive(Debug)]
enum DecisionEvalError {
    Engine(nanobpmn_engine_core::EngineError),
    Evaluation(String),
}

#[cfg(target_arch = "wasm32")]
fn js_err(msg: &str) -> JsValue {
    JsValue::from_str(msg)
}

/// Off wasm32 a `JsValue` cannot be materialised: `JsValue::from_str` calls a
/// wasm-bindgen import that panics inside a non-unwinding function and aborts
/// the whole host test process. Host callers (the server/wasm conformance
/// suite, #1936) therefore see a rejection as an ordinary, catchable panic
/// carrying the same message the browser would receive.
#[cfg(not(target_arch = "wasm32"))]
fn js_err(msg: &str) -> JsValue {
    panic!("{HOST_REJECTION_PREFIX}{msg}")
}

/// Prefix of the panic payload `js_err` raises off wasm32. Host callers use
/// it to tell a genuine `TestEngine` rejection apart from any other panic
/// (a harness bug or an engine crash), which must not be swallowed.
pub const HOST_REJECTION_PREFIX: &str = "TestEngine rejected: ";

fn to_json<T: Serialize>(v: &T) -> Result<String, JsValue> {
    serde_json::to_string(v).map_err(|e| js_err(&format!("serialize error: {e}")))
}

/// A positional back-off in ms as the request's `retryBackOff` (absent,
/// non-finite or non-positive ⇒ 0, no back-off).
fn back_off_ms(ms: Option<f64>) -> u64 {
    ms.filter(|m| m.is_finite() && *m > 0.0)
        .map_or(0, |m| m as u64)
}

/// Parse a decimal key string into a `u64`.
fn parse_key(s: &str) -> Result<u64, JsValue> {
    s.trim()
        .parse::<u64>()
        .map_err(|_| js_err(&format!("invalid key: {s}")))
}

/// Whether an XML resource that failed *both* the BPMN and DMN parsers most
/// resembles DMN, used only to attribute the error message in [`TestEngine::deploy`]
/// (the happy path routes by successful parse, never by this heuristic). A DMN
/// document declares the DMN MODEL namespace; a BPMN document declares the BPMN
/// one — so the namespace substring cleanly distinguishes the two even when the
/// body is too malformed for either parser to accept.
fn resource_looks_like_dmn(xml: &str) -> bool {
    xml.contains("/spec/DMN/")
}

fn update_timeout_value(timeout_ms: f64) -> Result<i64, String> {
    if !timeout_ms.is_finite()
        || timeout_ms < i64::MIN as f64
        || timeout_ms.fract() != 0.0
        || timeout_ms >= i64::MAX as f64
    {
        return Err("update timeout must be an int64 number".into());
    }
    Ok(timeout_ms as i64)
}

// --- AgentInstance driver request shapes (Camunda 8.10 REST-parity JSON) ------
//
// The wasm agent drivers accept camelCase JSON mirroring the Camunda v2
// `/agent-instances` wire shape, with status/role/commit-status carried as their
// canonical REST spellings (e.g. `"INITIALIZING"`, `"ASSISTANT"`, `"COMMITTED"`).
// These request structs deserialize that JSON and convert into the engine-core
// agent types the lifecycle commands take.

/// Resolve the canonical `jobLeaseToken` / deprecated legacy `jobLease` pair
/// with the gateway's rule ([`agent_command::resolve_lease_token`]). The WASM
/// engine has no legacy-name metric, so the "legacy used" flag is dropped.
fn agent_lease_token(
    canonical: Option<String>,
    legacy: Option<String>,
) -> Result<Option<String>, agent_command::Rejection> {
    agent_command::resolve_lease_token(canonical, legacy)
        .map(|(token, _legacy_used)| token)
        .map_err(Into::into)
}

/// A request the shared conversion rejected: thrown as a ProblemDetail-shaped
/// `400` with the gateway's own `title`/`detail` ([`problem_err`]).
fn rejection_err(context: &str, r: &agent_command::Rejection) -> JsValue {
    problem_err(context, 400, r.title, &r.detail, false)
}

/// Parse the `activate_instructions_json` argument of [`TestEngine::modify`]: a
/// JSON array of `{ elementId: string, variables?: object }`. Empty/whitespace
/// ⇒ no activations.
fn parse_activate_instructions(s: &str) -> Result<Vec<ActivateElementInstruction>, JsValue> {
    let t = s.trim();
    if t.is_empty() {
        return Ok(Vec::new());
    }
    let json: serde_json::Value = serde_json::from_str(t)
        .map_err(|e| js_err(&format!("invalid activate instructions JSON: {e}")))?;
    let serde_json::Value::Array(items) = json else {
        return Err(js_err("activate instructions must be a JSON array"));
    };
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let serde_json::Value::Object(map) = item else {
            return Err(js_err("each activate instruction must be a JSON object"));
        };
        let element_id = match map.get("elementId") {
            Some(serde_json::Value::String(id)) if !id.is_empty() => id.clone(),
            _ => {
                return Err(js_err(
                    "activate instruction requires a non-empty elementId",
                ));
            }
        };
        let variables = match map.get("variables") {
            None | Some(serde_json::Value::Null) => BTreeMap::new(),
            Some(serde_json::Value::Object(vars)) => vars
                .iter()
                .map(|(k, v)| (k.clone(), json_to_value(v)))
                .collect(),
            Some(_) => {
                return Err(js_err(
                    "activate instruction variables must be a JSON object",
                ));
            }
        };
        out.push(ActivateElementInstruction {
            element_id,
            variables,
            ..ActivateElementInstruction::default()
        });
    }
    Ok(out)
}

/// Parse the `agent_result_json` of [`TestEngine::complete_agent_job`] into an
/// [`AdHocJobResult`]. Shape (camelCase, mirroring Camunda's agentic
/// `JobResult`):
/// `{ "activateElements": [{ "elementId": string, "variables"?: object }],
///    "completionConditionFulfilled"?: bool, "cancelRemainingInstances"?: bool }`.
/// Empty/whitespace ⇒ an empty (no-op) result, so it degrades to a plain
/// completion (the container ends its turn with nothing activated).
fn parse_adhoc_result(s: &str) -> Result<AdHocJobResult, JsValue> {
    let t = s.trim();
    if t.is_empty() {
        return Ok(AdHocJobResult::default());
    }
    let json: serde_json::Value =
        serde_json::from_str(t).map_err(|e| js_err(&format!("invalid agent result JSON: {e}")))?;
    let serde_json::Value::Object(map) = json else {
        return Err(js_err("agent result must be a JSON object"));
    };
    let activate_elements = match map.get("activateElements") {
        None | Some(serde_json::Value::Null) => Vec::new(),
        Some(serde_json::Value::Array(items)) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                let serde_json::Value::Object(obj) = item else {
                    return Err(js_err("each activateElements entry must be a JSON object"));
                };
                let element_id = match obj.get("elementId") {
                    Some(serde_json::Value::String(id)) if !id.is_empty() => id.clone(),
                    _ => {
                        return Err(js_err(
                            "activateElements entry requires a non-empty elementId",
                        ));
                    }
                };
                let variables = match obj.get("variables") {
                    None | Some(serde_json::Value::Null) => BTreeMap::new(),
                    Some(serde_json::Value::Object(vars)) => vars
                        .iter()
                        .map(|(k, v)| (k.clone(), json_to_value(v)))
                        .collect(),
                    Some(_) => {
                        return Err(js_err(
                            "activateElements entry variables must be a JSON object",
                        ));
                    }
                };
                out.push(AdHocActivateElement {
                    element_id,
                    variables,
                });
            }
            out
        }
        Some(_) => return Err(js_err("activateElements must be a JSON array")),
    };
    let flag = |k: &str| -> Result<bool, JsValue> {
        match map.get(k) {
            None | Some(serde_json::Value::Null) => Ok(false),
            Some(serde_json::Value::Bool(b)) => Ok(*b),
            Some(_) => Err(js_err(&format!("agent result `{k}` must be a boolean"))),
        }
    };
    Ok(AdHocJobResult {
        activate_elements,
        completion_condition_fulfilled: flag("completionConditionFulfilled")?,
        cancel_remaining_instances: flag("cancelRemainingInstances")?,
    })
}

/// Parse the `terminate_instructions_json` argument of [`TestEngine::modify`]: a
/// JSON array of element-instance keys, each a decimal string, a number, or a
/// `{ elementInstanceKey: string|number }` object. Empty/whitespace ⇒ none.
fn parse_terminate_instructions(s: &str) -> Result<Vec<u64>, JsValue> {
    let t = s.trim();
    if t.is_empty() {
        return Ok(Vec::new());
    }
    let json: serde_json::Value = serde_json::from_str(t)
        .map_err(|e| js_err(&format!("invalid terminate instructions JSON: {e}")))?;
    let serde_json::Value::Array(items) = json else {
        return Err(js_err("terminate instructions must be a JSON array"));
    };
    items.iter().map(json_to_element_instance_key).collect()
}

/// Coerce one terminate-instruction entry (string, number, or
/// `{ elementInstanceKey }` object) into an element-instance key.
fn json_to_element_instance_key(v: &serde_json::Value) -> Result<u64, JsValue> {
    match v {
        serde_json::Value::String(s) => parse_key(s),
        serde_json::Value::Number(n) => n
            .as_u64()
            .ok_or_else(|| js_err(&format!("invalid element instance key: {n}"))),
        serde_json::Value::Object(map) => match map.get("elementInstanceKey") {
            Some(inner) => json_to_element_instance_key(inner),
            None => Err(js_err(
                "terminate instruction requires an elementInstanceKey",
            )),
        },
        _ => Err(js_err(
            "terminate instruction must be a key string, number or object",
        )),
    }
}

/// Parse a JSON array of `{ sourceElementId, targetElementId }` objects into the
/// `(source, target)` element-id pairs a `MigrateInstance` command carries.
/// Empty/whitespace ⇒ no mappings.
fn parse_mapping_instructions(s: &str) -> Result<Vec<(String, String)>, JsValue> {
    let t = s.trim();
    if t.is_empty() {
        return Ok(Vec::new());
    }
    let json: serde_json::Value = serde_json::from_str(t)
        .map_err(|e| js_err(&format!("invalid mapping instructions JSON: {e}")))?;
    let serde_json::Value::Array(items) = json else {
        return Err(js_err("mapping instructions must be a JSON array"));
    };
    items
        .iter()
        .map(|v| {
            let serde_json::Value::Object(map) = v else {
                return Err(js_err(
                    "mapping instruction must be a { sourceElementId, targetElementId } object",
                ));
            };
            let source = map.get("sourceElementId").and_then(|x| x.as_str());
            let target = map.get("targetElementId").and_then(|x| x.as_str());
            match (source, target) {
                (Some(source), Some(target)) => Ok((source.to_string(), target.to_string())),
                _ => Err(js_err(
                    "mapping instruction requires string sourceElementId and targetElementId",
                )),
            }
        })
        .collect()
}

/// Parse a JSON object string into engine variables. Empty/whitespace ⇒ none.
fn parse_vars(s: &str) -> Result<BTreeMap<String, Value>, JsValue> {
    let t = s.trim();
    if t.is_empty() {
        return Ok(BTreeMap::new());
    }
    let json: serde_json::Value =
        serde_json::from_str(t).map_err(|e| js_err(&format!("invalid variables JSON: {e}")))?;
    match json {
        serde_json::Value::Object(map) => Ok(map
            .into_iter()
            .map(|(k, v)| (k, json_to_value(&v)))
            .collect()),
        _ => Err(js_err("variables must be a JSON object")),
    }
}

/// Parse the `breakpoints_json` argument of the `debug*` methods: a JSON array of
/// `{ kind, id? }` objects into [`BreakCondition`]s. Empty/whitespace ⇒ no
/// breakpoints (the run drains to completion). `kind` is one of
/// `elementActivated`, `elementCompleted`, `processCompleted`, `everyStep`; the
/// first two require an `id`.
fn parse_breakpoints(s: &str) -> Result<Vec<BreakCondition>, JsValue> {
    let t = s.trim();
    if t.is_empty() {
        return Ok(Vec::new());
    }
    let json: serde_json::Value =
        serde_json::from_str(t).map_err(|e| js_err(&format!("invalid breakpoints JSON: {e}")))?;
    let serde_json::Value::Array(items) = json else {
        return Err(js_err("breakpoints must be a JSON array"));
    };
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let serde_json::Value::Object(obj) = item else {
            return Err(js_err("each breakpoint must be a JSON object"));
        };
        let kind = match obj.get("kind") {
            Some(serde_json::Value::String(k)) => k.as_str(),
            _ => return Err(js_err("breakpoint `kind` must be a string")),
        };
        let id = || match obj.get("id") {
            Some(serde_json::Value::String(id)) => Ok(id.clone()),
            _ => Err(js_err(&format!(
                "breakpoint kind `{kind}` requires a string `id`"
            ))),
        };
        out.push(match kind {
            "elementActivated" => BreakCondition::ElementActivated(id()?),
            "elementCompleted" => BreakCondition::ElementCompleted(id()?),
            "processCompleted" => BreakCondition::ProcessCompleted,
            "everyStep" => BreakCondition::EveryStep,
            other => return Err(js_err(&format!("unknown breakpoint kind: {other}"))),
        });
    }
    Ok(out)
}

/// Parse a JSON changeset object for `updateUserTask` into a [`UserTaskChangeset`].
/// Only keys present in the object become `Some`; absent keys leave that
/// attribute unchanged. `dueDate`/`followUpDate` accept a string, or `null`/`""`
/// to clear the attribute.
fn parse_user_task_changeset(s: &str) -> Result<UserTaskChangeset, JsValue> {
    let t = s.trim();
    if t.is_empty() {
        return Ok(UserTaskChangeset::default());
    }
    let json: serde_json::Value =
        serde_json::from_str(t).map_err(|e| js_err(&format!("invalid changeset JSON: {e}")))?;
    let obj = match json {
        serde_json::Value::Object(map) => map,
        _ => return Err(js_err("changeset must be a JSON object")),
    };

    let string_list = |v: &serde_json::Value| -> Result<Vec<String>, JsValue> {
        match v {
            serde_json::Value::Array(items) => items
                .iter()
                .map(|i| {
                    i.as_str()
                        .map(|s| s.to_string())
                        .ok_or_else(|| js_err("candidate list entries must be strings"))
                })
                .collect(),
            _ => Err(js_err("candidate groups/users must be a JSON array")),
        }
    };
    // A nullable date field: `Some(None)` clears, `Some(Some(s))` sets, absent leaves alone.
    let opt_date = |v: &serde_json::Value| -> Result<Option<String>, JsValue> {
        match v {
            serde_json::Value::Null => Ok(None),
            serde_json::Value::String(s) if s.is_empty() => Ok(None),
            serde_json::Value::String(s) => Ok(Some(s.clone())),
            _ => Err(js_err("date fields must be a string or null")),
        }
    };

    let mut changeset = UserTaskChangeset::default();
    if let Some(v) = obj.get("candidateGroups") {
        changeset.candidate_groups = Some(string_list(v)?);
    }
    if let Some(v) = obj.get("candidateUsers") {
        changeset.candidate_users = Some(string_list(v)?);
    }
    if let Some(v) = obj.get("dueDate") {
        changeset.due_date = Some(opt_date(v)?);
    }
    if let Some(v) = obj.get("followUpDate") {
        changeset.follow_up_date = Some(opt_date(v)?);
    }
    if let Some(v) = obj.get("priority") {
        let p = v
            .as_i64()
            .ok_or_else(|| js_err("priority must be an integer"))?;
        if !(0..=100).contains(&p) {
            return Err(js_err("priority must be in the range 0..=100"));
        }
        changeset.priority = Some(p as i32);
    }
    Ok(changeset)
}

/// Convert engine variables to a natural JSON object (not the tagged enum form).
fn vars_to_json(vars: &BTreeMap<String, Value>) -> serde_json::Value {
    let mut map = serde_json::Map::new();
    let mut keys: Vec<&String> = vars.keys().collect();
    keys.sort();
    for k in keys {
        map.insert(k.clone(), value_to_json(&vars[k]));
    }
    serde_json::Value::Object(map)
}

fn value_to_json(v: &Value) -> serde_json::Value {
    match v {
        Value::Null => serde_json::Value::Null,
        Value::Bool(b) => serde_json::Value::Bool(*b),
        Value::Int(i) => serde_json::Value::Number((*i).into()),
        Value::Double(d) => serde_json::Number::from_f64(*d)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        Value::Str(s) => serde_json::Value::String(s.clone()),
        Value::List(items) => serde_json::Value::Array(items.iter().map(value_to_json).collect()),
        Value::Map(entries) => {
            let mut m = serde_json::Map::new();
            for (k, val) in entries {
                m.insert(k.clone(), value_to_json(val));
            }
            serde_json::Value::Object(m)
        }
    }
}

fn json_to_value(v: &serde_json::Value) -> Value {
    nanobpmn_engine_core::value_from_json(v)
}

#[cfg(test)]
mod tests {
    use nanobpmn_engine_core::AgentHistoryTurn;
    #[cfg(feature = "read-model")]
    use nanobpmn_engine_core::{AgentHistoryContent, AgentHistoryContentType};
    use serde_json::Value as J;

    use super::*;

    /// #2584 review: `replayEvents` must leave the simulator with exactly
    /// the fan-out bounds a fresh `TestEngine` has (every bound lifted, the
    /// recipient cap AND the emitted-bytes budget), since it has no tick to
    /// drain continuations.
    #[test]
    fn replay_events_restores_the_unbounded_fanout_of_new() {
        let fresh = TestEngine::new();
        assert_eq!(
            fresh.engine.fanout_bounds(),
            (
                usize::MAX,
                nanobpmn_engine_core::UNBOUNDED_FANOUT_BYTE_BUDGET
            )
        );
        let mut replayed = TestEngine::new();
        replayed.replay_events(&fresh.events().unwrap()).unwrap();
        assert_eq!(
            replayed.engine.fanout_bounds(),
            fresh.engine.fanout_bounds()
        );
    }

    /// #3827: one parse deploys into many engines, matching a plain BPMN
    /// deploy, and identical XML hits the content-hash cache.
    #[test]
    fn deploy_parsed_shares_one_parse_across_engines() {
        let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" id="d" targetNamespace="t">
  <bpmn:process id="p3827" isExecutable="true">
    <bpmn:startEvent id="s"/><bpmn:sequenceFlow id="f" sourceRef="s" targetRef="e"/><bpmn:endEvent id="e"/>
  </bpmn:process>
</bpmn:definitions>"#;
        let a = ParsedDefinitions::parse_inner(xml).unwrap();
        let before = parsed::cache_len();
        let b = ParsedDefinitions::parse_inner(xml).unwrap();
        assert_eq!(
            parsed::cache_len(),
            before,
            "identical XML must hit the cache"
        );
        assert!(std::rc::Rc::ptr_eq(&a.defs, &b.defs));
        assert_eq!(a.process_ids(), r#"["p3827"]"#);
        let mut plain = TestEngine::new();
        let expected = parse(&plain.deploy(xml).unwrap());
        let expected_events = parse(&plain.events().unwrap());
        assert_eq!(expected["processIds"], serde_json::json!(["p3827"]));
        for _ in 0..3 {
            let mut engine = TestEngine::new();
            let out = parse(&engine.deploy_parsed(&a).unwrap());
            assert_eq!(out, expected, "response must match a plain deploy");
            assert_eq!(
                parse(&engine.events().unwrap()),
                expected_events,
                "emitted events must match a plain deploy"
            );
            // The definition is registered: an instance can start from it.
            assert!(engine
                .create_instance("p3827", "{}", None, None, None)
                .is_ok());
        }
        assert!(ParsedDefinitions::parse_inner("<nope/>").is_err());
    }

    fn parse(s: &str) -> J {
        serde_json::from_str(s).expect("valid JSON")
    }

    const USER_TASK_XML: &str = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:userTask id="review">
            <bpmn:extensionElements><zeebe:userTask /></bpmn:extensionElements>
          </bpmn:userTask>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="a" sourceRef="s" targetRef="review" />
          <bpmn:sequenceFlow id="b" sourceRef="review" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;

    const SERVICE_TASK_XML: &str = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:serviceTask id="work">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="do-work" />
            </bpmn:extensionElements>
          </bpmn:serviceTask>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="a" sourceRef="s" targetRef="work" />
          <bpmn:sequenceFlow id="b" sourceRef="work" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;

    /// A service task whose error `E` is caught into a waiting user task, so
    /// the error's variables stay visible on the live instance.
    const CAUGHT_ERROR_XML: &str = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:error id="err" errorCode="E" />
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:serviceTask id="work">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="do-work" />
            </bpmn:extensionElements>
          </bpmn:serviceTask>
          <bpmn:boundaryEvent id="caught" attachedToRef="work">
            <bpmn:errorEventDefinition errorRef="err" />
          </bpmn:boundaryEvent>
          <bpmn:userTask id="handle">
            <bpmn:extensionElements><zeebe:userTask /></bpmn:extensionElements>
          </bpmn:userTask>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="a" sourceRef="s" targetRef="work" />
          <bpmn:sequenceFlow id="b" sourceRef="work" targetRef="e" />
          <bpmn:sequenceFlow id="c" sourceRef="caught" targetRef="handle" />
        </bpmn:process>
      </bpmn:definitions>"#;

    fn only_user_task_key(snap: &J) -> String {
        let tasks = snap["userTasks"].as_array().expect("userTasks array");
        assert_eq!(tasks.len(), 1, "expected one user task: {snap}");
        tasks[0]["key"].as_str().unwrap().to_string()
    }

    /// The optional REST request fields the positional job/instance methods
    /// take (#1957) reach the engine in BOTH builds: `createInstance` tags and
    /// businessId, `throwError` variables, `failJob` retryBackOff.
    #[test]
    fn positional_methods_forward_optional_rest_fields() {
        let mut eng = TestEngine::new();
        eng.deploy(CAUGHT_ERROR_XML).unwrap();
        eng.create_instance(
            "p",
            "{}",
            None,
            Some(r#"["t1"]"#.to_string()),
            Some("biz".to_string()),
        )
        .unwrap();
        let events = parse(&eng.events().unwrap()).to_string();
        assert!(events.contains(r#""tags":["t1"]"#), "{events}");
        assert!(events.contains(r#""business_id":"biz""#), "{events}");

        let job = parse(&eng.activate_jobs("do-work", 1, 1000.0, "w", None).unwrap())[0]["key"]
            .as_str()
            .unwrap()
            .to_string();
        eng.fail_job(&job, 2, "boom", None, Some(60_000.0)).unwrap();
        let during = parse(&eng.activate_jobs("do-work", 1, 1000.0, "w", None).unwrap());
        assert_eq!(during, J::Array(vec![]), "job re-activated during back-off");
        eng.advance_time(60_001.0).unwrap();
        let job = parse(&eng.activate_jobs("do-work", 1, 1000.0, "w", None).unwrap())[0]["key"]
            .as_str()
            .unwrap()
            .to_string();
        eng.throw_error(&job, "E", "m", None, Some(r#"{"why":"x"}"#.to_string()))
            .unwrap();
        let snap = parse(&eng.snapshot().unwrap());
        assert_eq!(snap["instances"][0]["variables"]["why"], "x", "{snap}");
    }

    #[test]
    fn update_timeout_accepts_signed_int64_values() {
        for value in [-5, 0, 5] {
            assert_eq!(update_timeout_value(value as f64).unwrap(), value);
        }
        assert_eq!(update_timeout_value(i64::MIN as f64).unwrap(), i64::MIN);
        for invalid in [
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            1.5,
            i64::MAX as f64,
            (i64::MIN as f64) * 2.0,
        ] {
            assert!(update_timeout_value(invalid).is_err());
        }
    }

    #[test]
    fn signed_update_timeout_preserves_the_current_lease() {
        for timeout in [-5, 0, 5] {
            let mut eng = TestEngine::new();
            eng.deploy(include_str!(
                "../../engine-core/tests/fixtures/external-agent-job-type.bpmn"
            ))
            .unwrap();
            eng.create_instance("external-agent-routing", "{}", None, None, None)
                .unwrap();
            eng.advance_time(10.0).unwrap();
            let jobs = parse(
                &eng.activate_jobs("senior:rebase", 1, 100.0, "W", Some(true))
                    .unwrap(),
            );
            let key = jobs[0]["key"].as_str().unwrap();
            let lease = jobs[0]["jobLeaseToken"].as_str().unwrap();
            eng.update_timeout(key, timeout as f64, Some(lease.into()))
                .unwrap();
            assert_eq!(
                eng.engine.state().jobs[&key.parse::<u64>().unwrap()].deadline,
                Some((10 + timeout) as u64)
            );
            eng.advance_time(0.0).unwrap();
            let job = &eng.engine.state().jobs[&key.parse::<u64>().unwrap()];
            assert_eq!(
                job.state,
                if timeout <= 0 {
                    JobState::Created
                } else {
                    JobState::Activated
                }
            );
            assert_eq!(job.lease_token.as_deref(), Some(lease));
            eng.complete_job(key, "{}", Some(lease.into())).unwrap();
        }
    }

    #[test]
    fn implicit_activation_does_not_lock_other_jobs_of_the_same_type() {
        let mut eng = TestEngine::new();
        eng.deploy(include_str!(
            "../../engine-core/tests/fixtures/external-agent-job-type.bpmn"
        ))
        .unwrap();
        for _ in 0..2 {
            eng.create_instance("external-agent-routing", "{}", None, None, None)
                .unwrap();
        }
        let keys: Vec<_> = eng.engine.state().jobs.keys().copied().collect();
        assert_eq!(keys.len(), 2);
        eng.complete_job(&keys[1].to_string(), "{}", None).unwrap();
        assert_eq!(eng.engine.state().jobs[&keys[0]].state, JobState::Created);
    }

    #[test]
    fn user_task_lifecycle_and_snapshot() {
        let mut eng = TestEngine::new();
        eng.deploy(USER_TASK_XML).unwrap();
        let snap = parse(&eng.create_instance("p", "{}", None, None, None).unwrap());

        // A Created user task is surfaced, parked on the `review` element.
        let task = &snap["userTasks"][0];
        assert_eq!(task["state"], "Created");
        assert_eq!(task["elementId"], "review");
        assert_eq!(task["priority"], 50);
        // Its element is highlighted as active and the entry flow is recorded.
        assert!(snap["activeElementIds"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v == "review"));
        assert!(snap["takenSequenceFlows"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f["from"] == "s" && f["to"] == "review"));

        let key = only_user_task_key(&snap);

        // Assign / unassign flow.
        let snap = parse(&eng.assign_user_task(&key, "alice", false).unwrap());
        assert_eq!(snap["userTasks"][0]["assignee"], "alice");
        let snap = parse(&eng.unassign_user_task(&key).unwrap());
        assert!(snap["userTasks"][0].get("assignee").is_none());

        // Update attributes from a JSON changeset.
        let snap = parse(
            &eng.update_user_task(
                &key,
                r#"{"candidateGroups":["ops"],"priority":80,"dueDate":"2026-01-01"}"#,
            )
            .unwrap(),
        );
        assert_eq!(snap["userTasks"][0]["candidateGroups"][0], "ops");
        assert_eq!(snap["userTasks"][0]["priority"], 80);
        assert_eq!(snap["userTasks"][0]["dueDate"], "2026-01-01");

        // Completing resumes the token, completes the instance, and records the
        // exit sequence flow + element-completed statistic.
        let snap = parse(
            &eng.complete_user_task(&key, r#"{"approved":true}"#)
                .unwrap(),
        );
        assert_eq!(snap["userTasks"][0]["state"], "Completed");
        assert_eq!(snap["completedInstances"], 1);
        assert!(snap["takenSequenceFlows"]
            .as_array()
            .unwrap()
            .iter()
            .any(|f| f["from"] == "review" && f["to"] == "e"));
        let review_stat = snap["elementStats"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["elementId"] == "review")
            .expect("review stat");
        assert_eq!(review_stat["completed"], 1);
    }

    /// #4663: the downgrade fence on a stored listener job is not in the public
    /// trace, which still replays.
    #[test]
    fn the_trace_shows_a_listener_job_without_its_storage_fence() {
        let source = include_str!("../../engine-core/tests/fixtures/external-agent-job-type.bpmn");
        let xml = source.replace(
            "<zeebe:taskDefinition type=\"senior:rebase\"/>",
            "<zeebe:taskDefinition type=\"senior:rebase\"/><zeebe:executionListeners><zeebe:executionListener eventType=\"start\" type=\"before\"/></zeebe:executionListeners>",
        );
        let mut engine = TestEngine::new();
        engine.deploy(&xml).unwrap();
        engine
            .create_instance("external-agent-routing", "{}", None, None, None)
            .unwrap();
        let trace = engine.events().unwrap();
        let events = parse(&trace);
        let job = events
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["type"] == "ExecutionListenerJobCreated")
            .expect("a listener job");
        assert_eq!(job["event_type"], "Start");
        assert_eq!(job["priority"], 0);
        let mut replayed = TestEngine::new();
        replayed.replay_events(&trace).unwrap();
        assert_eq!(parse(&replayed.events().unwrap()), events);
    }

    #[test]
    fn generic_lease_options_are_sticky_and_survive_trace_replay() {
        let source = include_str!("../../engine-core/tests/fixtures/external-agent-job-type.bpmn");
        for marker in [
            None,
            Some("external"),
            Some("aiAgentTask"),
            Some("listener"),
        ] {
            let mut xml = source.replace(
                "<zeebe:agentDefinition agentType=\"external\"/>",
                &marker
                    .filter(|m| *m != "listener")
                    .map(|m| format!("<zeebe:agentDefinition agentType=\"{m}\"/>"))
                    .unwrap_or_default(),
            );
            let job_type = if marker == Some("listener") {
                xml = xml.replace("<zeebe:taskDefinition type=\"senior:rebase\"/>",
                    "<zeebe:taskDefinition type=\"senior:rebase\"/><zeebe:executionListeners><zeebe:executionListener eventType=\"start\" type=\"before\"/></zeebe:executionListeners>");
                "before"
            } else {
                "senior:rebase"
            };
            let mut engine = TestEngine::new();
            engine.deploy(&xml).unwrap();
            engine
                .create_instance("external-agent-routing", "{}", None, None, None)
                .unwrap();
            let jobs = parse(&engine.activate_jobs(job_type, 1, 100.0, "W", None).unwrap());
            assert!(jobs[0].get("jobLeaseToken").unwrap().is_null());
            assert!(jobs[0].get("jobLease").is_none());
            assert!(jobs[0].get("leaseToken").is_none());
            let key = jobs[0]["key"].as_str().unwrap();
            engine.fail_job(key, 2, "retry", None, None).unwrap();
            let jobs = parse(
                &engine
                    .activate_jobs(job_type, 1, 100.0, "W", Some(true))
                    .unwrap(),
            );
            let first = jobs[0]["jobLeaseToken"].as_str().unwrap();
            engine
                .fail_job(key, 2, "retry", Some(first.into()), None)
                .unwrap();
            let mut replayed = TestEngine::new();
            replayed.replay_events(&engine.events().unwrap()).unwrap();
            assert_eq!(
                parse(
                    &engine
                        .activate_jobs(job_type, 1, 100.0, "W", Some(false))
                        .unwrap()
                ),
                serde_json::json!([])
            );
            assert_eq!(
                parse(
                    &replayed
                        .activate_jobs(job_type, 1, 100.0, "W", None)
                        .unwrap()
                ),
                serde_json::json!([])
            );
            let jobs = parse(
                &engine
                    .activate_jobs(job_type, 1, 100.0, "W", Some(true))
                    .unwrap(),
            );
            let replayed_jobs = parse(
                &replayed
                    .activate_jobs(job_type, 1, 100.0, "W", Some(true))
                    .unwrap(),
            );
            assert_eq!(jobs[0]["jobLeaseToken"], replayed_jobs[0]["jobLeaseToken"]);
            assert!(
                jobs[0]["jobLeaseToken"].is_string(),
                "{marker:?}: sticky activation lost lease: {jobs}"
            );
            let second = jobs[0]["jobLeaseToken"].as_str().unwrap();
            assert_ne!(first, second);
            engine.complete_job(key, "{}", Some(second.into())).unwrap();
            replayed
                .complete_job(key, "{}", Some(second.into()))
                .unwrap();
        }
    }

    #[test]
    fn trace_replay_rejects_unknown_events_and_missing_prefix() {
        assert!(decode_trace(r#"[{"seq":1,"now":0,"type":"UnknownFutureEvent"}]"#).is_err());
        assert!(decode_trace(r#"[{"seq":2,"now":0,"type":"UnknownFutureEvent"}]"#).is_err());
    }

    #[test]
    fn throw_error_without_boundary_raises_incident() {
        let mut eng = TestEngine::new();
        eng.deploy(SERVICE_TASK_XML).unwrap();
        let snap = parse(&eng.create_instance("p", "{}", None, None, None).unwrap());
        let job_key = snap["jobs"][0]["key"].as_str().unwrap().to_string();

        // Throwing an uncaught business error consumes the job and raises an
        // incident visible on the `work` element.
        let snap = parse(
            &eng.throw_error(&job_key, "BOOM", "kaboom", None, None)
                .unwrap(),
        );
        let incidents = snap["incidents"].as_array().unwrap();
        assert_eq!(incidents.len(), 1, "expected one incident: {snap}");
        assert_eq!(incidents[0]["elementId"], "work");
        assert!(snap["incidentElementIds"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v == "work"));
    }

    #[test]
    fn fail_update_retries_resolve_incident_recovers_job() {
        let mut eng = TestEngine::new();
        eng.deploy(SERVICE_TASK_XML).unwrap();
        let snap = parse(&eng.create_instance("p", "{}", None, None, None).unwrap());
        let job_key = snap["jobs"][0]["key"].as_str().unwrap().to_string();

        // Fail with no retries left → incident.
        let snap = parse(&eng.fail_job(&job_key, 0, "nope", None, None).unwrap());
        let incident_key = snap["incidents"][0]["key"].as_str().unwrap().to_string();

        // Give the job a retry, then resolve the incident to re-create the job.
        eng.update_retries(&job_key, 1, None).unwrap();
        let snap = parse(&eng.resolve_incident(&incident_key).unwrap());
        assert!(
            snap["incidents"].as_array().unwrap().is_empty(),
            "incident should be resolved: {snap}"
        );
        assert!(
            !snap["jobs"].as_array().unwrap().is_empty(),
            "job should be activatable again: {snap}"
        );
    }

    #[test]
    fn activate_jobs_returns_only_this_calls_jobs_bounded_by_max() {
        let mut eng = TestEngine::new();
        eng.deploy(SERVICE_TASK_XML).unwrap();
        // Two instances → two `do-work` jobs waiting to be activated.
        eng.create_instance("p", "{}", None, None, None).unwrap();
        eng.create_instance("p", "{}", None, None, None).unwrap();

        // First activation with the same worker locks exactly one job.
        let first: Vec<J> = serde_json::from_str(
            &eng.activate_jobs("do-work", 1, 30_000.0, "w1", None)
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            first.len(),
            1,
            "first call must respect max_jobs=1: {first:?}"
        );
        let first_key = first[0]["key"].as_str().unwrap().to_string();

        // Second activation with the *same* worker must return only the job it
        // newly locks — not the one already locked by the first call. Scanning
        // all `Activated` jobs for the worker would leak `first_key` back and
        // exceed `max_jobs`.
        let second: Vec<J> = serde_json::from_str(
            &eng.activate_jobs("do-work", 1, 30_000.0, "w1", None)
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            second.len(),
            1,
            "second call must respect max_jobs=1 and not re-return earlier jobs: {second:?}"
        );
        let second_key = second[0]["key"].as_str().unwrap().to_string();
        assert_ne!(
            first_key, second_key,
            "each activation call must return distinct, freshly-locked jobs"
        );
    }

    #[test]
    fn set_variables_merges_into_instance() {
        let mut eng = TestEngine::new();
        eng.deploy(SERVICE_TASK_XML).unwrap();
        let snap = parse(
            &eng.create_instance("p", r#"{"a":1}"#, None, None, None)
                .unwrap(),
        );
        let instance_key = snap["instances"][0]["key"].as_str().unwrap().to_string();

        let snap = parse(
            &eng.set_variables(&instance_key, r#"{"b":2}"#, false)
                .unwrap(),
        );
        let vars = &snap["instances"][0]["variables"];
        assert_eq!(vars["a"], 1);
        assert_eq!(vars["b"], 2);
    }

    #[test]
    fn cancel_instance_terminates() {
        let mut eng = TestEngine::new();
        eng.deploy(USER_TASK_XML).unwrap();
        let snap = parse(&eng.create_instance("p", "{}", None, None, None).unwrap());
        let instance_key = snap["instances"][0]["key"].as_str().unwrap().to_string();

        let snap = parse(&eng.cancel_instance(&instance_key).unwrap());
        assert_eq!(snap["instances"][0]["state"], "Terminated");
        assert!(snap["userTasks"]
            .as_array()
            .unwrap()
            .iter()
            .all(|t| t["state"] != "Created"));
    }

    const TWO_TASK_XML: &str = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:serviceTask id="a">
            <bpmn:extensionElements><zeebe:taskDefinition type="ja" /></bpmn:extensionElements>
          </bpmn:serviceTask>
          <bpmn:serviceTask id="b">
            <bpmn:extensionElements><zeebe:taskDefinition type="jb" /></bpmn:extensionElements>
          </bpmn:serviceTask>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="a" />
          <bpmn:sequenceFlow id="f2" sourceRef="a" targetRef="b" />
          <bpmn:sequenceFlow id="f3" sourceRef="b" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;

    fn active_eik(snap: &J, element_id: &str) -> String {
        snap["instances"][0]["activeElements"]
            .as_array()
            .expect("activeElements array")
            .iter()
            .find(|el| el["elementId"] == element_id)
            .unwrap_or_else(|| panic!("no active element {element_id}: {snap}"))["key"]
            .as_str()
            .unwrap()
            .to_string()
    }

    #[test]
    fn modify_moves_a_token_between_elements() {
        let mut eng = TestEngine::new();
        eng.deploy(TWO_TASK_XML).unwrap();
        let snap = parse(&eng.create_instance("p", "{}", None, None, None).unwrap());
        let instance_key = snap["instances"][0]["key"].as_str().unwrap().to_string();
        let a_eik = active_eik(&snap, "a");

        // Terminate the token on `a` and activate one on `b`, merging a variable.
        let snap = parse(
            &eng.modify(
                &instance_key,
                r#"[{"elementId":"b","variables":{"approved":true}}]"#,
                &format!("[\"{a_eik}\"]"),
            )
            .unwrap(),
        );

        assert_eq!(snap["instances"][0]["state"], "Active");
        // Token now rests on `b` (a fresh `jb` job), not `a`.
        assert!(snap["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .any(|j| j["elementId"] == "b" && j["jobType"] == "jb"));
        assert!(snap["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .all(|j| j["elementId"] != "a"));
        assert_eq!(snap["instances"][0]["variables"]["approved"], true);
    }

    #[test]
    fn modify_terminating_last_token_terminates_instance() {
        let mut eng = TestEngine::new();
        eng.deploy(SERVICE_TASK_XML).unwrap();
        let snap = parse(&eng.create_instance("p", "{}", None, None, None).unwrap());
        let instance_key = snap["instances"][0]["key"].as_str().unwrap().to_string();
        let work_eik = active_eik(&snap, "work");

        let snap = parse(
            &eng.modify(&instance_key, "[]", &format!("[\"{work_eik}\"]"))
                .unwrap(),
        );
        assert_eq!(snap["instances"][0]["state"], "Terminated");
        assert!(snap["jobs"].as_array().unwrap().is_empty());
    }

    const ADHOC_AGENT_XML: &str = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:adHocSubProcess id="agent">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="agent-worker" />
              <zeebe:adHoc outputCollection="results" outputElement="=result" />
            </bpmn:extensionElements>
            <bpmn:serviceTask id="toolA">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="tool" />
              </bpmn:extensionElements>
            </bpmn:serviceTask>
            <bpmn:serviceTask id="toolB">
              <bpmn:extensionElements>
                <zeebe:taskDefinition type="tool" />
              </bpmn:extensionElements>
            </bpmn:serviceTask>
          </bpmn:adHocSubProcess>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
          <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;

    fn job_key(snap: &J, element_id: &str, job_type: &str) -> String {
        snap["jobs"]
            .as_array()
            .expect("jobs array")
            .iter()
            .find(|j| j["elementId"] == element_id && j["jobType"] == job_type)
            .unwrap_or_else(|| panic!("no {job_type} job for {element_id}: {snap}"))["key"]
            .as_str()
            .unwrap()
            .to_string()
    }

    // The browser seam for Camunda agentic ad-hoc sub-processes: `completeAgentJob`
    // carries the agent's `activateElements[]` so the engine runs the chosen inner
    // tools, loops, and completes the container — behaviour the plain `completeJob`
    // (which always sends `adhoc_result: None`) cannot drive. Mirrors the engine-core
    // test `adhoc_agent_activates_tools_loops_and_completes_with_output_collection`.
    #[test]
    fn complete_agent_job_activates_tools_loops_and_completes() {
        let mut eng = TestEngine::new();
        eng.deploy(ADHOC_AGENT_XML).unwrap();
        let snap = parse(&eng.create_instance("p", "{}", None, None, None).unwrap());

        // The container emitted its agent job; no tools are active yet.
        let agent = job_key(&snap, "agent", "agent-worker");
        assert!(
            !snap["jobs"]
                .as_array()
                .unwrap()
                .iter()
                .any(|j| j["jobType"] == "tool"),
            "no tool jobs before the first agent turn: {snap}"
        );

        // Turn 1: the agent activates both tools → each becomes a real `tool` job.
        let snap = parse(
            &eng.complete_agent_job(
                &agent,
                "{}",
                r#"{"activateElements":[{"elementId":"toolA"},{"elementId":"toolB"}]}"#,
                None,
            )
            .unwrap(),
        );
        assert_eq!(snap["instances"][0]["state"], "Active", "container parks");
        let tool_a = job_key(&snap, "toolA", "tool");
        let tool_b = job_key(&snap, "toolB", "tool");

        // Drain both tool jobs, each producing a `result` captured via outputElement.
        eng.complete_job(&tool_a, r#"{"result":"A"}"#, None)
            .unwrap();
        let snap = parse(
            &eng.complete_job(&tool_b, r#"{"result":"B"}"#, None)
                .unwrap(),
        );
        assert!(
            !snap["jobs"]
                .as_array()
                .unwrap()
                .iter()
                .any(|j| j["jobType"] == "tool"),
            "all tools drained: {snap}"
        );

        // The agent job re-emitted for the next turn.
        let agent2 = job_key(&snap, "agent", "agent-worker");

        // Turn 2: the agent signals completion → the container completes, writing
        // its `outputCollection`, and the instance finishes.
        let snap = parse(
            &eng.complete_agent_job(
                &agent2,
                "{}",
                r#"{"completionConditionFulfilled":true}"#,
                None,
            )
            .unwrap(),
        );
        assert!(
            !snap["instances"]
                .as_array()
                .unwrap()
                .iter()
                .any(|i| i["state"] == "Active"),
            "no active instance remains after the agent completes: {snap}"
        );
        assert!(
            snap["jobs"].as_array().unwrap().is_empty(),
            "no jobs remain: {snap}"
        );
    }

    // A whitespace/empty agent result degrades to a plain completion: the container
    // ends its turn with nothing activated and finishes.
    #[test]
    fn complete_agent_job_empty_result_completes_container() {
        let mut eng = TestEngine::new();
        eng.deploy(ADHOC_AGENT_XML).unwrap();
        let snap = parse(&eng.create_instance("p", "{}", None, None, None).unwrap());
        let agent = job_key(&snap, "agent", "agent-worker");

        let snap = parse(&eng.complete_agent_job(&agent, "{}", "", None).unwrap());
        assert!(
            !snap["instances"]
                .as_array()
                .unwrap()
                .iter()
                .any(|i| i["state"] == "Active"),
            "empty result completes the container: {snap}"
        );
    }

    const DEBUG_TWO_TASK_XML: &str = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:serviceTask id="first">
            <bpmn:extensionElements><zeebe:taskDefinition type="t1" /></bpmn:extensionElements>
          </bpmn:serviceTask>
          <bpmn:serviceTask id="second">
            <bpmn:extensionElements><zeebe:taskDefinition type="t2" /></bpmn:extensionElements>
          </bpmn:serviceTask>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="a" sourceRef="s" targetRef="first" />
          <bpmn:sequenceFlow id="b" sourceRef="first" targetRef="second" />
          <bpmn:sequenceFlow id="c" sourceRef="second" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;

    /// A breakpoint on the start event pauses the debug run before the first job
    /// is parked, and the reported `activeElements` names the paused element.
    #[test]
    fn debug_breakpoint_pauses_and_reports_active_element() {
        let mut eng = TestEngine::new();
        eng.deploy(DEBUG_TWO_TASK_XML).unwrap();

        let state = parse(
            &eng.debug_create_instance("p", "{}", r#"[{"kind":"elementActivated","id":"s"}]"#)
                .unwrap(),
        );
        assert_eq!(
            state["paused"], true,
            "paused at the start-event breakpoint"
        );
        assert!(eng.debug_is_paused());
        let active = state["activeElements"].as_array().unwrap();
        assert!(
            active.iter().any(|e| e == "s"),
            "start event is highlighted while paused: {state}"
        );
        // No job has been parked yet (we stopped before the service task).
        let snap = parse(&eng.snapshot().unwrap());
        assert!(
            snap["jobs"]
                .as_array()
                .map(|j| j.is_empty())
                .unwrap_or(true),
            "no job parked at the start-event breakpoint: {snap}"
        );
    }

    /// Resuming with no further breakpoints drains to quiescence; the mirrored
    /// event log then matches a plain (non-debug) `createInstance` run — RTC parity
    /// across the wasm boundary.
    #[test]
    fn debug_resume_matches_plain_create_instance() {
        let plain = {
            let mut eng = TestEngine::new();
            eng.deploy(DEBUG_TWO_TASK_XML).unwrap();
            eng.create_instance("p", "{}", None, None, None).unwrap();
            parse(&eng.events().unwrap())
        };

        let mut eng = TestEngine::new();
        eng.deploy(DEBUG_TWO_TASK_XML).unwrap();
        eng.debug_create_instance("p", "{}", r#"[{"kind":"elementActivated","id":"s"}]"#)
            .unwrap();
        assert!(eng.debug_is_paused());
        let state = parse(&eng.debug_resume().unwrap());
        assert_eq!(state["paused"], false, "resumed to quiescence");
        assert!(!eng.debug_is_paused());

        let debugged = parse(&eng.events().unwrap());
        assert_eq!(
            plain, debugged,
            "RTC parity across wasm: debug run == plain createInstance"
        );
        // Parked on the first job, exactly as the plain run leaves it.
        let snap = parse(&eng.snapshot().unwrap());
        let jobs = snap["jobs"].as_array().unwrap();
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0]["jobType"], "t1");
    }

    /// Single-stepping from the first step to quiescence yields the same event log
    /// as the atomic run — the wasm surface drives the real steps, one at a time.
    #[test]
    fn debug_single_step_to_completion() {
        let plain = {
            let mut eng = TestEngine::new();
            eng.deploy(DEBUG_TWO_TASK_XML).unwrap();
            eng.create_instance("p", "{}", None, None, None).unwrap();
            parse(&eng.events().unwrap())
        };

        let mut eng = TestEngine::new();
        eng.deploy(DEBUG_TWO_TASK_XML).unwrap();
        eng.debug_create_instance("p", "{}", r#"[{"kind":"everyStep"}]"#)
            .unwrap();
        assert!(eng.debug_is_paused(), "pauses after the first step");

        let mut guard = 0;
        while eng.debug_is_paused() {
            eng.debug_step().unwrap();
            guard += 1;
            assert!(guard < 1000, "single-stepping must terminate");
        }
        let debugged = parse(&eng.events().unwrap());
        assert_eq!(
            plain, debugged,
            "RTC parity across wasm: single-stepped run == plain createInstance"
        );
    }

    /// While a debug run is paused mid-command the engine holds an intermediate
    /// state; other mutating calls must be rejected so they can't build on a
    /// state a normal RTC engine can't represent. `debugClear` lifts the block by
    /// *finishing* the in-flight command (RTC parity), not by stranding the
    /// partial state. (Asserted against `check_not_paused`, the `&str`-typed core
    /// every mutator funnels through via `guard_paused` — the `JsValue` wrapper
    /// aborts off the wasm target, so the mutators' own reject paths aren't
    /// native-testable.)
    #[test]
    fn paused_debug_run_rejects_other_mutators() {
        // Reference: the RTC state a plain createInstance leaves (parked on t1).
        let plain = {
            let mut eng = TestEngine::new();
            eng.deploy(DEBUG_TWO_TASK_XML).unwrap();
            eng.create_instance("p", "{}", None, None, None).unwrap();
            parse(&eng.events().unwrap())
        };

        let mut eng = TestEngine::new();
        eng.deploy(DEBUG_TWO_TASK_XML).unwrap();
        eng.debug_create_instance("p", "{}", r#"[{"kind":"elementActivated","id":"s"}]"#)
            .unwrap();
        assert!(
            eng.debug_is_paused(),
            "paused at the start-event breakpoint"
        );
        assert!(
            eng.check_not_paused().is_err(),
            "mutators are rejected while a debug run is paused"
        );

        // Clearing while paused finishes the command (RTC parity) and lifts the block.
        eng.debug_clear();
        assert!(!eng.debug_is_paused());
        assert_eq!(
            plain,
            parse(&eng.events().unwrap()),
            "debugClear drains the in-flight command to the plain-createInstance RTC state, \
             not a stranded partial one"
        );
        assert!(
            eng.check_not_paused().is_ok(),
            "mutators allowed again once the debug run is cleared"
        );
        assert!(
            eng.advance_time(1000.0).is_ok(),
            "a real mutator succeeds once unblocked"
        );
    }

    /// A create-request body wrapping `turns` (the generated
    /// `AgentInstanceCreationRequest` shape).
    fn agent_create_request(turns: serde_json::Value) -> String {
        serde_json::json!({
            "elementInstanceKey": "7", "jobKey": "42", "jobLeaseToken": "opaque",
            "history": turns,
        })
        .to_string()
    }

    /// Decode one history item through the shared conversion (#1941) — the
    /// exact path `createAgentInstance` takes.
    fn agent_turn(item: serde_json::Value) -> Result<AgentHistoryTurn, agent_command::Rejection> {
        let body: agent_command::rest_models::AgentInstanceCreationRequest =
            agent_command::decode_request(&agent_create_request(serde_json::json!([item])))?;
        let create = agent_command::create_agent_instance(&body, Some("opaque"))?;
        Ok(create.history.into_iter().next().unwrap())
    }

    #[test]
    fn agent_update_status_is_limited_to_canonical_enum() {
        let update = |status: &str| {
            agent_command::decode_request::<agent_command::rest_models::AgentInstanceUpdateRequest>(
                &serde_json::json!({
                    "elementInstanceKey": "7", "jobKey": "42", "jobLeaseToken": "opaque",
                    "status": status,
                })
                .to_string(),
            )
        };
        // COMPLETED is reached by completing the owning job, never via UPDATE.
        for status in ["UNKNOWN", "INITIALIZING", "COMPLETED", "not-a-status"] {
            assert!(update(status).is_err(), "{status}");
        }
        for status in ["IDLE", "THINKING", "TOOL_CALLING", "TOOL_DISCOVERY"] {
            assert!(update(status).is_ok(), "{status}");
        }
    }

    #[test]
    fn agent_configuration_attributes_name_individual_limits() {
        let turn = agent_turn(serde_json::json!({
            "historyItemId":"limits", "loopIteration":1, "producedAt":"2026-01-02T03:04:05Z",
            "role":"CONFIGURATION", "content":[], "tools":[],
            "limits":{"maxTokens":20,"maxModelCalls":2,"maxToolCalls":3},
        }))
        .unwrap();
        assert_eq!(
            turn.changed_attributes,
            ["tools", "maxTokens", "maxModelCalls", "maxToolCalls"]
        );
    }

    // `producedAt` accepts the REST RFC-3339 `date-time` spelling. `object`
    // content accepts arbitrary JSON (the REST wire shape), stored as the engine's
    // opaque JSON string.
    #[test]
    fn agent_turn_parses_rest_produced_at_and_json_object() {
        let iso = agent_turn(serde_json::json!({
            "historyItemId":"object-test","loopIteration":1,
            "producedAt":"2026-01-02T03:04:05.250Z","role":"USER",
            "content":[{"contentType":"OBJECT","object":{"a":1,"b":[2,3]}}],
        }))
        .unwrap();
        assert_eq!(
            iso.produced_at, 1_767_323_045_250,
            "RFC-3339 producedAt parses to epoch millis (incl. fractional seconds)"
        );
        assert_eq!(
            iso.content[0].object.as_deref(),
            Some(r#"{"a":1,"b":[2,3]}"#),
            "a JSON object is stored as the engine's opaque JSON string"
        );
        assert_eq!(
            (iso.job_key, iso.job_lease),
            (42, "opaque".into()),
            "the request job attribution is stamped onto the turn"
        );
    }

    #[test]
    fn agent_prompt_request_serializes_as_content_array() {
        let turn = agent_turn(serde_json::json!({
            "historyItemId":"configuration", "loopIteration":1,
            "producedAt":"2026-01-02T03:04:05Z", "role":"CONFIGURATION", "content":[],
            "systemPrompt":[{"contentType":"TEXT","text":"[not JSON]"},
                {"contentType":"OBJECT","object":{"nested":true}}],
        }))
        .unwrap();
        let encoded = serde_json::to_value(turn).unwrap();
        assert!(
            encoded["system_prompt"].is_array(),
            "new prompts must not be double encoded"
        );
        assert_eq!(encoded["system_prompt"][0]["text"], "[not JSON]");
    }

    #[test]
    #[cfg(feature = "read-model")]
    fn agent_content_corruption_does_not_panic() {
        for content_type in [
            AgentHistoryContentType::Document,
            AgentHistoryContentType::Object,
        ] {
            let content = AgentHistoryContent {
                content_type,
                text: None,
                document_reference: Some("broken JSON".into()),
                object: Some("broken JSON".into()),
            };
            assert!(nanobpmn_search::agent::agent_message_content(&content).is_err());
        }
    }

    /// Every `AgentInstanceHistoryItemMetrics` counter round-trips (value, zero,
    /// negative, explicit null), and — per the request schema, where every
    /// counter is optional — an omitted counter surfaces as `null`, the
    /// response schema requiring all six keys.
    #[test]
    #[cfg(feature = "read-model")]
    fn agent_history_metrics_preserve_nullable_values() {
        // The REST projection is the shared `nanobpmn_search` one (#1883).
        let agent_metrics_result = |m: &Option<nanobpmn_engine_core::AgentHistoryMetrics>| {
            serde_json::to_value(
                m.as_ref()
                    .map(nanobpmn_search::agent::agent_history_metrics_result),
            )
            .unwrap()
        };
        const COUNTERS: [&str; 6] = [
            "inputTokens",
            "outputTokens",
            "reasoningTokenCount",
            "cacheCreationTokenCount",
            "cacheReadTokenCount",
            "durationMs",
        ];
        let request = serde_json::json!({
            "historyItemId":"metrics", "loopIteration":1, "producedAt":"2026-01-02T03:04:05Z",
            "role":"ASSISTANT", "content":[],
            "metrics":{"inputTokens":2,"outputTokens":null,"reasoningTokenCount":3,
                       "cacheCreationTokenCount":4,"cacheReadTokenCount":5,"durationMs":7},
        });
        let round_trip = |metrics: &J| {
            let mut req = request.clone();
            req["metrics"] = metrics.clone();
            let turn = agent_turn(req).unwrap();
            agent_metrics_result(&turn.metrics)
        };
        let uniform = |v: J| {
            J::Object(
                COUNTERS
                    .iter()
                    .map(|c| (c.to_string(), v.clone()))
                    .collect(),
            )
        };
        for metrics in [
            request["metrics"].clone(),
            uniform(serde_json::json!(0)),
            uniform(J::Null),
            uniform(serde_json::json!(-1)),
        ] {
            assert_eq!(round_trip(&metrics), metrics);
        }
        let mut omitted = request.clone();
        omitted.as_object_mut().unwrap().remove("metrics");
        let turn = agent_turn(omitted).unwrap();
        assert_eq!(agent_metrics_result(&turn.metrics), J::Null);
        for missing in COUNTERS {
            let mut partial = request["metrics"].clone();
            partial.as_object_mut().unwrap().remove(missing);
            let mut expected = request["metrics"].clone();
            expected[missing] = J::Null;
            assert_eq!(
                round_trip(&partial),
                expected,
                "{missing} omitted surfaces as null"
            );
        }
    }

    #[test]
    fn agent_history_requests_enforce_required_fields_and_content_union() {
        let valid = serde_json::json!({
            "historyItemId":"id", "loopIteration":1, "producedAt":"2026-01-02T03:04:05Z",
            "role":"USER", "content":[{"contentType":"TEXT","text":"hello"}],
        });
        assert!(agent_turn(valid.clone()).is_ok());
        for field in [
            "historyItemId",
            "loopIteration",
            "producedAt",
            "role",
            "content",
        ] {
            let mut request = valid.clone();
            request.as_object_mut().unwrap().remove(field);
            assert!(agent_turn(request).is_err(), "{field}");
        }
        for bad in [
            serde_json::json!({"contentType":"TEXT","text":"hello","object":{}}),
            serde_json::json!({"contentType":"OBJECT"}),
            serde_json::json!({"contentType":"DOCUMENT","documentReference":"not-an-object"}),
        ] {
            let mut request = valid.clone();
            request["content"] = serde_json::json!([bad]);
            assert!(agent_turn(request).is_err(), "{bad}");
        }
        for (field, bad) in [
            ("loopIteration", serde_json::json!(0)),
            ("loopIteration", serde_json::json!(u32::MAX)),
            ("producedAt", serde_json::json!(100)),
            ("historyItemId", serde_json::json!("   ")),
        ] {
            let mut request = valid.clone();
            request[field] = bad;
            assert!(agent_turn(request).is_err(), "{field}");
        }
    }

    #[test]
    fn agent_produced_at_handles_offsets_fractions_and_rejects_garbage() {
        let produced_at = |at: &str| {
            agent_turn(serde_json::json!({
                "historyItemId":"id", "loopIteration":1, "producedAt": at,
                "role":"USER", "content":[],
            }))
            .map(|t| t.produced_at)
        };
        assert_eq!(produced_at("1970-01-01T00:00:00Z").unwrap(), 0);
        assert_eq!(
            produced_at("2026-01-02T03:04:05Z").unwrap(),
            1_767_323_045_000
        );
        // A +02:00 offset is subtracted to reach UTC.
        assert_eq!(
            produced_at("2026-01-02T05:04:05+02:00").unwrap(),
            1_767_323_045_000
        );
        // Fractional seconds are truncated to millisecond precision.
        assert_eq!(
            produced_at("2026-01-02T03:04:05.2509Z").unwrap(),
            1_767_323_045_250
        );
        for bad in [
            "not-a-date",
            "2026-13-01T00:00:00Z",
            "2026-02-30T00:00:00Z",
            "2026-01-02T03:04:05",
        ] {
            assert!(
                produced_at(bad).is_err(),
                "an invalid RFC-3339 string is rejected: {bad}"
            );
        }
    }

    // --- DMN deploy / evaluate surface (issue #1158) -------------------------

    const GREETING_DMN: &str = r##"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="drg" name="drg">
      <decision id="greeting" name="Greeting">
        <decisionTable hitPolicy="UNIQUE">
          <input id="i1"><inputExpression id="e1" typeRef="string"><text>lang</text></inputExpression></input>
          <output id="o1" name="result" typeRef="string" />
          <rule id="r1"><inputEntry id="ie1"><text>"en"</text></inputEntry>
            <outputEntry id="oe1"><text>"hello"</text></outputEntry></rule>
          <rule id="r2"><inputEntry id="ie2"><text>"de"</text></inputEntry>
            <outputEntry id="oe2"><text>"hallo"</text></outputEntry></rule>
        </decisionTable>
      </decision>
    </definitions>"##;

    const BUSINESS_RULE_TASK_XML: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                  xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
  <bpmn:process id="rules" isExecutable="true">
    <bpmn:startEvent id="start" />
    <bpmn:businessRuleTask id="decide">
      <bpmn:extensionElements>
        <zeebe:calledDecision decisionId="greeting" resultVariable="score" />
      </bpmn:extensionElements>
    </bpmn:businessRuleTask>
    <bpmn:endEvent id="done" />
    <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="decide" />
    <bpmn:sequenceFlow id="f2" sourceRef="decide" targetRef="done" />
  </bpmn:process>
</bpmn:definitions>"#;

    #[test]
    fn deploy_decision_registers_the_drg_and_its_decisions() {
        let mut eng = TestEngine::new();
        let out = parse(&eng.deploy_decision(GREETING_DMN).unwrap());
        assert_eq!(out["decisionRequirementsId"], "drg");
        assert_eq!(out["version"], 1);
        let decisions = out["decisions"].as_array().unwrap();
        assert_eq!(decisions.len(), 1);
        assert_eq!(decisions[0]["decisionId"], "greeting");
        assert_eq!(decisions[0]["decisionName"], "Greeting");
        assert_eq!(decisions[0]["version"], 1);
        assert!(decisions[0]["decisionKey"].as_str().is_some());
        // The decision is now resolvable in engine state.
        assert!(eng.engine.state().decisions.contains_key("greeting"));
    }

    #[test]
    fn deploy_auto_detects_dmn_and_routes_to_decision_deployment() {
        // The one deploy() entry point accepts DMN — the exact repro from #1158,
        // where `deploy(<dmn>)` used to fail with "no <process> element found".
        let mut eng = TestEngine::new();
        let out = parse(&eng.deploy(GREETING_DMN).unwrap());
        assert_eq!(out["decisionRequirementsId"], "drg");
        assert!(out.get("processIds").is_none());
        assert!(eng.engine.state().decisions.contains_key("greeting"));
    }

    #[test]
    fn deploy_still_returns_process_ids_for_bpmn() {
        let mut eng = TestEngine::new();
        let out = parse(&eng.deploy(SERVICE_TASK_XML).unwrap());
        assert_eq!(out["processIds"], serde_json::json!(["p"]));
        assert!(out.get("decisionRequirementsId").is_none());
    }

    #[test]
    fn business_rule_task_resolves_called_decision_end_to_end() {
        // Deploy the DMN and a process whose businessRuleTask calls it, run an
        // instance, and confirm the decision output is bound and a decision
        // instance is recorded in the snapshot — the whole point of #1158.
        let mut eng = TestEngine::new();
        eng.deploy_decision(GREETING_DMN).unwrap();
        eng.deploy(BUSINESS_RULE_TASK_XML).unwrap();
        let snap = parse(
            &eng.create_instance("rules", r#"{"lang":"de"}"#, None, None, None)
                .unwrap(),
        );

        // The instance ran straight through to completion (no incident).
        assert!(
            snap["incidents"]
                .as_array()
                .map(|a| a.is_empty())
                .unwrap_or(true),
            "unexpected incident: {snap}"
        );
        // A decision instance was recorded with the evaluated output.
        let decisions = snap["decisionInstances"].as_array().unwrap();
        assert_eq!(decisions.len(), 1);
        assert_eq!(decisions[0]["decisionId"], "greeting");
        assert_eq!(decisions[0]["output"], "hallo");
    }

    // The lean build's legacy shape; the `read-model` build serves the REST
    // `EvaluateDecisionResult` through `handle()` (gateway_tests, #2163).
    #[cfg(not(feature = "read-model"))]
    #[test]
    fn evaluate_decision_runs_a_deployed_decision() {
        let mut eng = TestEngine::new();
        eng.deploy_decision(GREETING_DMN).unwrap();
        let out = parse(
            &eng.evaluate_decision("greeting", r#"{"lang":"en"}"#)
                .unwrap(),
        );
        assert_eq!(out["decisionId"], "greeting");
        assert_eq!(out["output"], "hello");
        assert!(out["decisionKey"].as_str().is_some());
    }

    /// #1292: a standalone evaluation runs the engine's `EvaluateDecision`
    /// command, so it is recorded as a decision instance with its own minted
    /// key (no process instance) — and repeats are distinct instances.
    // The lean build's legacy shape; the `read-model` build serves the REST
    // `EvaluateDecisionResult` through `handle()` (gateway_tests, #2163).
    #[cfg(not(feature = "read-model"))]
    #[test]
    fn evaluate_decision_records_each_evaluation_as_a_decision_instance() {
        let mut eng = TestEngine::new();
        eng.deploy_decision(GREETING_DMN).unwrap();
        let one = parse(
            &eng.evaluate_decision("greeting", r#"{"lang":"en"}"#)
                .unwrap(),
        );
        let two = parse(
            &eng.evaluate_decision("greeting", r#"{"lang":"de"}"#)
                .unwrap(),
        );
        let (k1, k2) = (
            one["decisionEvaluationKey"].as_str().unwrap().to_string(),
            two["decisionEvaluationKey"].as_str().unwrap().to_string(),
        );
        assert_ne!(k1, k2, "every evaluation mints its own key");
        assert_ne!(k1, one["decisionKey"].as_str().unwrap());

        let snap = parse(&eng.snapshot().unwrap());
        let decisions = snap["decisionInstances"].as_array().unwrap();
        let got: Vec<_> = decisions
            .iter()
            .map(|d| {
                (
                    d["decisionEvaluationKey"].as_str().unwrap(),
                    d["instanceKey"].as_str().unwrap(),
                    d["output"].as_str().unwrap(),
                    d["state"].as_str().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            got,
            [
                (k1.as_str(), "0", "hello", "EVALUATED"),
                (k2.as_str(), "0", "hallo", "EVALUATED")
            ]
        );
    }

    /// A failed standalone evaluation still throws, but is recorded as a FAILED
    /// decision instance (Zeebe `DecisionEvaluation:FAILED`); an unknown
    /// decision throws and records nothing.
    // The lean build's legacy shape; the `read-model` build serves the REST
    // `EvaluateDecisionResult` through `handle()` (gateway_tests, #2163).
    #[cfg(not(feature = "read-model"))]
    #[test]
    fn evaluate_decision_failure_throws_and_is_recorded() {
        let mut eng = TestEngine::new();
        // UNIQUE with two matching rules for "xx" fails the hit policy.
        eng.deploy_decision(
            r##"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="drg" name="drg">
              <decision id="pick" name="Pick">
                <decisionTable hitPolicy="UNIQUE">
                  <input id="i"><inputExpression id="e" typeRef="string"><text>lang</text></inputExpression></input>
                  <output id="o" name="result" typeRef="string" />
                  <rule id="r1"><inputEntry id="a"><text>"xx"</text></inputEntry><outputEntry id="b"><text>"a"</text></outputEntry></rule>
                  <rule id="r2"><inputEntry id="c"><text>"xx"</text></inputEntry><outputEntry id="d"><text>"b"</text></outputEntry></rule>
                </decisionTable>
              </decision>
            </definitions>"##,
        )
        .unwrap();
        let vars = |v: &str| parse_vars(v).unwrap();
        let err = eng
            .evaluate_decision_json("pick", vars(r#"{"lang":"xx"}"#))
            .unwrap_err();
        let DecisionEvalError::Evaluation(err) = err else {
            panic!("expected an evaluation failure, got {err:?}")
        };
        assert!(
            err.starts_with("evaluate error: failed to evaluate decision 'pick'"),
            "{err}"
        );
        let err = eng.evaluate_decision_json("nope", vars("{}")).unwrap_err();
        let DecisionEvalError::Engine(err) = err else {
            panic!("expected a typed engine rejection, got {err:?}")
        };
        assert_eq!(err.problem().status, 404);
        assert_eq!(err.to_string(), "no deployed decision with id 'nope'");
        let snap = parse(&eng.snapshot().unwrap());
        let decisions = snap["decisionInstances"].as_array().unwrap();
        assert_eq!(decisions.len(), 1, "{decisions:?}");
        assert_eq!(decisions[0]["state"], "FAILED");
        assert!(decisions[0]["evaluationFailure"].as_str().is_some());
    }

    /// Missing-resource lookups are typed 404 rejections on every entry point,
    /// not only on the paths that reach `apply` (#1937): a no-lease job call and
    /// an unknown-agent update used to throw a bare string.
    #[test]
    fn missing_resource_lookups_throw_problem_detail() {
        fn rejection(f: impl FnOnce(&mut TestEngine)) -> String {
            let mut eng = TestEngine::new();
            let payload = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| f(&mut eng)))
                .expect_err("call must reject");
            payload
                .downcast_ref::<String>()
                .cloned()
                .unwrap_or_default()
        }
        let cases: Vec<(&str, String)> = vec![
            (
                "complete error",
                rejection(|e| {
                    let _ = e.complete_job("424242", "{}", None);
                }),
            ),
            (
                "complete agent job error",
                rejection(|e| {
                    let _ = e.complete_agent_job("424242", "{}", "{}", None);
                }),
            ),
            (
                "fail error",
                rejection(|e| {
                    let _ = e.fail_job("424242", 0, "x", None, None);
                }),
            ),
            (
                "throw error",
                rejection(|e| {
                    let _ = e.throw_error("424242", "E", "x", None, None);
                }),
            ),
            (
                "update agent instance error",
                rejection(|e| {
                    let _ = e.update_agent_instance(
                        "424242",
                        r#"{"elementInstanceKey":"1","jobKey":"2","jobLeaseToken":"t"}"#,
                    );
                }),
            ),
        ];
        for (context, msg) in cases {
            assert!(
                msg.starts_with(&format!("{HOST_REJECTION_PREFIX}{context}: "))
                    && msg.contains("[status=404 title=NOT_FOUND nonRetryable=true]"),
                "{context}: {msg}"
            );
        }
    }

    /// #4069: a DMN document parses once (memoised by content, like BPMN) and
    /// deploys into many engines without re-parsing, matching a plain deploy.
    #[test]
    fn deploy_parsed_shares_one_dmn_parse_across_engines() {
        let a = ParsedDefinitions::parse_inner(GREETING_DMN).unwrap();
        let before = parsed::cache_len();
        let b = ParsedDefinitions::parse_inner(GREETING_DMN).unwrap();
        assert_eq!(
            parsed::cache_len(),
            before,
            "identical DMN must hit the cache"
        );
        assert!(std::rc::Rc::ptr_eq(&a.defs, &b.defs));
        assert_eq!(a.process_ids(), "[]");
        assert_eq!(a.decision_ids(), r#"["greeting"]"#);
        let mut plain = TestEngine::new();
        let expected = parse(&plain.deploy(GREETING_DMN).unwrap());
        let expected_events = parse(&plain.events().unwrap());
        for _ in 0..3 {
            let mut engine = TestEngine::new();
            let out = parse(&engine.deploy_parsed(&a).unwrap());
            assert_eq!(out, expected, "response must match a plain deploy");
            assert_eq!(parse(&engine.events().unwrap()), expected_events);
            assert!(engine
                .evaluate_decision("greeting", r#"{"lang":"en"}"#)
                .is_ok());
        }
        // A DMN-namespaced document neither parser accepts reports the DMN error.
        let err = ParsedDefinitions::parse_inner(
            r#"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="e" />"#,
        )
        .unwrap_err();
        assert!(!err.contains("<process>"), "{err}");
    }

    #[test]
    fn resource_dmn_detection_distinguishes_dmn_from_bpmn() {
        // Error attribution in deploy() relies on this: a DMN-namespaced document
        // is DMN, a BPMN-namespaced one is not. (Only reached when both parsers
        // reject; the happy path routes by successful parse.)
        assert!(resource_looks_like_dmn(GREETING_DMN));
        assert!(resource_looks_like_dmn(
            r#"<definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" id="e" />"#
        ));
        assert!(!resource_looks_like_dmn(SERVICE_TASK_XML));
        assert!(!resource_looks_like_dmn(BUSINESS_RULE_TASK_XML));
    }

    /// #3107: an event-based gateway owns its subscriptions (Zeebe parity,
    /// #2006): the token rests on the GATEWAY, not on its catch events. Every
    /// wait row in the snapshot (jobs, timers, message and signal
    /// subscriptions) must therefore carry the element instance that owns it,
    /// so a consumer (the urban-testkit `searchElementInstanceWaitStates`
    /// emulation) can key the wait to the gateway instead of joining the
    /// catch element id to an active element that does not exist.
    #[test]
    fn snapshot_wait_rows_carry_their_owning_element_instance_key() {
        const EBG_XML: &str = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:message id="m1" name="reply">
          <bpmn:extensionElements>
            <zeebe:subscription correlationKey="=key" />
          </bpmn:extensionElements>
        </bpmn:message>
        <bpmn:signal id="s1" name="sig" />
        <bpmn:process id="ebg" isExecutable="true">
          <bpmn:startEvent id="start" />
          <bpmn:sequenceFlow id="f0" sourceRef="start" targetRef="gw" />
          <bpmn:eventBasedGateway id="gw" />
          <bpmn:sequenceFlow id="f1" sourceRef="gw" targetRef="onMsg" />
          <bpmn:sequenceFlow id="f2" sourceRef="gw" targetRef="onTimer" />
          <bpmn:sequenceFlow id="f3" sourceRef="gw" targetRef="onSig" />
          <bpmn:intermediateCatchEvent id="onMsg">
            <bpmn:messageEventDefinition messageRef="m1" />
          </bpmn:intermediateCatchEvent>
          <bpmn:intermediateCatchEvent id="onTimer">
            <bpmn:timerEventDefinition>
              <bpmn:timeDuration>PT1H</bpmn:timeDuration>
            </bpmn:timerEventDefinition>
          </bpmn:intermediateCatchEvent>
          <bpmn:intermediateCatchEvent id="onSig">
            <bpmn:signalEventDefinition signalRef="s1" />
          </bpmn:intermediateCatchEvent>
          <bpmn:sequenceFlow id="f4" sourceRef="onMsg" targetRef="work" />
          <bpmn:sequenceFlow id="f5" sourceRef="onTimer" targetRef="work" />
          <bpmn:sequenceFlow id="f6" sourceRef="onSig" targetRef="work" />
          <bpmn:serviceTask id="work">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="w" />
            </bpmn:extensionElements>
          </bpmn:serviceTask>
          <bpmn:sequenceFlow id="f7" sourceRef="work" targetRef="end" />
          <bpmn:endEvent id="end" />
        </bpmn:process>
      </bpmn:definitions>"#;
        let mut eng = TestEngine::new();
        eng.deploy(EBG_XML).unwrap();
        let snap = parse(
            &eng.create_instance("ebg", r#"{"key":"k1"}"#, None, None, None)
                .unwrap(),
        );
        let active = snap["instances"][0]["activeElements"].as_array().unwrap();
        assert_eq!(active.len(), 1, "token rests on the gateway: {snap}");
        assert_eq!(active[0]["elementId"], "gw");
        let gw_key = active[0]["key"].as_str().unwrap().to_string();

        let msgs = snap["messageSubscriptions"].as_array().unwrap();
        assert_eq!(msgs.len(), 1, "{snap}");
        assert_eq!(msgs[0]["elementId"], "onMsg");
        assert_eq!(msgs[0]["elementInstanceKey"], gw_key.as_str(), "{snap}");
        let sigs = snap["signalSubscriptions"].as_array().unwrap();
        assert_eq!(sigs.len(), 1, "{snap}");
        assert_eq!(sigs[0]["elementInstanceKey"], gw_key.as_str(), "{snap}");
        let timers = snap["timers"].as_array().unwrap();
        assert_eq!(timers.len(), 1, "{snap}");
        assert_eq!(timers[0]["elementInstanceKey"], gw_key.as_str(), "{snap}");

        // Correlating the message fires the gateway: every gateway-owned wait
        // clears, and the job parked on `work` names its own element instance.
        let snap = parse(&eng.correlate_message("reply", "k1", "{}").unwrap());
        assert!(snap["messageSubscriptions"].as_array().unwrap().is_empty());
        assert!(snap["signalSubscriptions"].as_array().unwrap().is_empty());
        assert!(snap["timers"].as_array().unwrap().is_empty());
        let active = snap["instances"][0]["activeElements"].as_array().unwrap();
        assert_eq!(active.len(), 1, "{snap}");
        assert_eq!(active[0]["elementId"], "work");
        let jobs = snap["jobs"].as_array().unwrap();
        assert_eq!(jobs.len(), 1, "{snap}");
        assert_eq!(jobs[0]["elementInstanceKey"], active[0]["key"], "{snap}");
    }
}

/// Acceptance tests for the feature-gated REST read channel: proves the shared
/// `nanobpmn-read-model` projection, fed the same events as `self.log`, answers
/// the gateway's readstore-shaped queries from inside the in-browser test engine.
///
/// Runs on the host (`cargo test -p nanobpmn-engine-wasm --features read-model`)
/// where the read model links the platform SQLite; the same code path is the one
/// compiled to `wasm32` with the in-memory MemoryVFS backend.
#[cfg(all(test, feature = "read-model"))]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "test-only module: the allow-unwrap-in-tests/allow-expect-in-tests \
              clippy.toml exemptions key on a plain #[cfg(test)] and do not \
              recognise this module's #[cfg(all(test, feature = read-model))] \
              gate, so the test-only unwraps below carry an explicit \
              module-level allow (the whole module compiles only under \
              cargo test --features read-model)"
)]
mod read_channel_tests {
    use nanobpmn_engine_core::{Command, Event, FormResource};
    use serde_json::Value as J;

    use super::*;

    fn parse(s: &str) -> J {
        serde_json::from_str(s).expect("valid JSON")
    }

    const USER_TASK_XML: &str = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:userTask id="review">
            <bpmn:extensionElements><zeebe:userTask /></bpmn:extensionElements>
          </bpmn:userTask>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="a" sourceRef="s" targetRef="review" />
          <bpmn:sequenceFlow id="b" sourceRef="review" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;

    fn form_key_of(events: &[Event]) -> u64 {
        events
            .iter()
            .find_map(|e| match e {
                Event::FormDeployed { form_key, .. } => Some(*form_key),
                _ => None,
            })
            .expect("a FormDeployed event")
    }

    #[test]
    fn get_form_by_key_returns_the_latest_schema() {
        let mut eng = TestEngine::new();

        // Deploy two versions of the same form id; each version gets its own key.
        let v1 = eng
            .apply(Command::DeployForms(vec![FormResource {
                id: "greeting".into(),
                resource_name: "greeting.form".into(),
                schema: r#"{"components":[],"v":1}"#.into(),
                version_tag: None,
            }]))
            .expect("deploy form v1");
        let v1_key = form_key_of(&v1);
        let v2 = eng
            .apply(Command::DeployForms(vec![FormResource {
                id: "greeting".into(),
                resource_name: "greeting.form".into(),
                schema: r#"{"components":[],"v":2}"#.into(),
                version_tag: None,
            }]))
            .expect("deploy form v2");
        let v2_key = form_key_of(&v2);
        assert_ne!(v1_key, v2_key, "each form version gets a distinct key");

        // The latest version's key resolves to the latest schema, in the gateway's
        // FormResult JSON shape.
        let latest = parse(&eng.get_form_by_key(&v2_key.to_string()).unwrap());
        assert_eq!(latest["formId"], "greeting");
        assert_eq!(latest["version"], 2);
        assert_eq!(latest["schema"], r#"{"components":[],"v":2}"#);
        assert_eq!(latest["formKey"], v2_key.to_string());
        assert_eq!(latest["tenantId"], "<default>");

        // The older key still resolves to its own (v1) schema.
        let old = parse(&eng.get_form_by_key(&v1_key.to_string()).unwrap());
        assert_eq!(old["version"], 1);
        assert_eq!(old["schema"], r#"{"components":[],"v":1}"#);

        // An unknown key is JSON null (the gateway 404 has no body to mirror).
        assert_eq!(eng.get_form_by_key("999999").unwrap(), "null");
    }

    // Round-trip the JS deploy entry points added in #815: deploying a form /
    // generic resource through the #[wasm_bindgen] `deployForm` / `deployResource`
    // methods must populate the in-browser read model so `getFormByKey` /
    // `getResourceByKey` resolve — the whole point of closing the write-side gap.
    #[test]
    fn deploy_form_js_entry_round_trips_through_get_form_by_key() {
        let mut eng = TestEngine::new();

        let schema = r#"{"id":"greeting","components":[],"v":1}"#;
        let deployed = parse(&eng.deploy_form(schema).expect("deployForm succeeds"));
        assert_eq!(deployed["formId"], "greeting");
        assert_eq!(deployed["version"], 1);
        assert_eq!(deployed["resourceName"], "greeting.form");
        let form_key = deployed["formKey"].as_str().expect("a formKey string");

        // getFormByKey now resolves the just-deployed form (non-null in-browser).
        let got = parse(&eng.get_form_by_key(form_key).unwrap());
        assert_eq!(got["formId"], "greeting");
        assert_eq!(got["version"], 1);
        assert_eq!(got["schema"], schema);
        assert_eq!(got["formKey"], form_key);

        // A second deploy of the same id bumps the version and gets its own key.
        let v2 = parse(
            &eng.deploy_form(r#"{"id":"greeting","components":[],"v":2}"#)
                .expect("deployForm v2 succeeds"),
        );
        assert_eq!(v2["version"], 2);
        assert_ne!(v2["formKey"], deployed["formKey"]);
    }

    #[test]
    fn deploy_form_is_idempotent_when_redeploying_the_identical_latest_form() {
        // Redeploying the identical latest form emits no `FormDeployed` event
        // (the engine dedupes it), but the deploy must still succeed and return
        // the existing identity — resolved from post-apply state, not events.
        let mut eng = TestEngine::new();
        let schema = r#"{"id":"greeting","components":[],"v":1}"#;
        let first = parse(&eng.deploy_form(schema).expect("first deployForm succeeds"));
        let again = parse(
            &eng.deploy_form(schema)
                .expect("redeploying the identical latest form succeeds"),
        );
        assert_eq!(again["formKey"], first["formKey"]);
        assert_eq!(again["version"], first["version"]);
        assert_eq!(again["resourceName"], first["resourceName"]);
    }

    #[test]
    fn form_id_of_requires_a_non_empty_string_id() {
        assert_eq!(
            nanobpmn_engine_core::form_id_of(r#"{"id":"greeting","components":[]}"#),
            Some("greeting".to_string())
        );
        // A body without a string `id`, an empty id, or non-JSON is rejected
        // (native parity: Zeebe requires a form id).
        assert_eq!(
            nanobpmn_engine_core::form_id_of(r#"{"components":[]}"#),
            None
        );
        assert_eq!(nanobpmn_engine_core::form_id_of(r#"{"id":""}"#), None);
        assert_eq!(nanobpmn_engine_core::form_id_of(r#"{"id":42}"#), None);
        assert_eq!(nanobpmn_engine_core::form_id_of("not json"), None);
    }

    #[test]
    fn deploy_resource_js_entry_round_trips_through_get_resource_by_key() {
        let mut eng = TestEngine::new();

        let content = "# Agent prompt\nBe helpful.";
        let deployed = parse(
            &eng.deploy_resource("agent-prompt.md", content)
                .expect("deployResource succeeds"),
        );
        assert_eq!(deployed["resourceId"], "agent-prompt.md");
        assert_eq!(deployed["resourceName"], "agent-prompt.md");
        assert_eq!(deployed["version"], 1);
        let resource_key = deployed["resourceKey"]
            .as_str()
            .expect("a resourceKey string");

        // getResourceByKey now resolves the just-deployed generic resource.
        let got = parse(&eng.get_resource_by_key(resource_key).unwrap());
        assert_eq!(got["resourceId"], "agent-prompt.md");
        assert_eq!(got["resourceName"], "agent-prompt.md");
        assert_eq!(got["version"], 1);

        // An unknown key is JSON null.
        assert_eq!(eng.get_resource_by_key("999999").unwrap(), "null");
    }

    #[test]
    fn deploy_resource_is_idempotent_when_redeploying_the_identical_latest_resource() {
        // Redeploying the identical latest resource (same name and content)
        // emits no `GenericResourceDeployed` event, but the deploy is a
        // successful no-op that must return the existing identity — resolved
        // from post-apply state, not events.
        let mut eng = TestEngine::new();
        let content = "# Agent prompt\nBe helpful.";
        let first = parse(
            &eng.deploy_resource("agent-prompt.md", content)
                .expect("first deployResource succeeds"),
        );
        let again = parse(
            &eng.deploy_resource("agent-prompt.md", content)
                .expect("redeploying the identical latest resource succeeds"),
        );
        assert_eq!(again["resourceKey"], first["resourceKey"]);
        assert_eq!(again["version"], first["version"]);
        assert_eq!(again["resourceName"], first["resourceName"]);
    }

    #[test]
    fn search_user_tasks_honours_the_state_filter() {
        let mut eng = TestEngine::new();
        eng.deploy(USER_TASK_XML).unwrap();
        let snap = parse(&eng.create_instance("p", "{}", None, None, None).unwrap());
        let key = snap["userTasks"][0]["key"].as_str().unwrap().to_string();

        // An open task shows up under CREATED (state filtered via the read model)…
        let created = parse(
            &eng.search_user_tasks(r#"{"filter":{"state":"CREATED"}}"#)
                .unwrap(),
        );
        assert_eq!(created["items"].as_array().unwrap().len(), 1);
        assert_eq!(created["items"][0]["elementId"], "review");
        assert_eq!(created["items"][0]["state"], "CREATED");
        assert_eq!(created["items"][0]["userTaskKey"], key);
        assert_eq!(created["page"]["totalItems"], 1);

        // …and NOT under COMPLETED.
        let completed = parse(
            &eng.search_user_tasks(r#"{"filter":{"state":"COMPLETED"}}"#)
                .unwrap(),
        );
        assert_eq!(completed["items"].as_array().unwrap().len(), 0);

        // No filter returns every task.
        let all = parse(&eng.search_user_tasks("").unwrap());
        assert_eq!(all["items"].as_array().unwrap().len(), 1);

        // The canonical nested REST body shape filters identically to the shorthand.
        let nested = parse(
            &eng.search_user_tasks(r#"{"filter":{"state":"CREATED"}}"#)
                .unwrap(),
        );
        assert_eq!(nested["items"].as_array().unwrap().len(), 1);
        assert_eq!(nested["items"][0]["userTaskKey"], key);

        // After completion the task leaves the CREATED (open) set entirely.
        eng.complete_user_task(&key, r#"{"approved":true}"#)
            .unwrap();
        let open = parse(
            &eng.search_user_tasks(r#"{"filter":{"state":"CREATED"}}"#)
                .unwrap(),
        );
        assert_eq!(
            open["items"].as_array().unwrap().len(),
            0,
            "a completed task is no longer CREATED"
        );
        let done = parse(
            &eng.search_user_tasks(r#"{"filter":{"state":"COMPLETED"}}"#)
                .unwrap(),
        );
        assert_eq!(done["items"].as_array().unwrap().len(), 1);
    }

    /// `required` property names of the spec schema `name`, following `allOf`
    /// `$ref`s. Loads every `spec/*.yaml` component schema (refs across files are
    /// `other.yaml#/components/schemas/X`, so the last path segment names it).
    fn spec_required(name: &str) -> std::collections::BTreeSet<String> {
        use serde_yaml::Value as Y;
        fn schemas() -> std::collections::BTreeMap<String, Y> {
            let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../spec");
            let mut all = std::collections::BTreeMap::new();
            for entry in std::fs::read_dir(&dir).expect("spec/ dir") {
                let path = entry.unwrap().path();
                if path.extension().and_then(|e| e.to_str()) != Some("yaml") {
                    continue;
                }
                let doc: Y = serde_yaml::from_str(&std::fs::read_to_string(&path).unwrap())
                    .unwrap_or_else(|e| panic!("{}: {e}", path.display()));
                if let Some(Y::Mapping(m)) = doc.get("components").and_then(|c| c.get("schemas")) {
                    for (k, v) in m {
                        all.insert(k.as_str().unwrap().to_string(), v.clone());
                    }
                }
            }
            all
        }
        fn walk(
            all: &std::collections::BTreeMap<String, Y>,
            s: &Y,
            out: &mut std::collections::BTreeSet<String>,
        ) {
            if let Some(r) = s.get("$ref").and_then(Y::as_str) {
                let target = r.rsplit('/').next().unwrap();
                walk(
                    all,
                    all.get(target).unwrap_or_else(|| panic!("unresolved {r}")),
                    out,
                );
            }
            if let Some(Y::Sequence(req)) = s.get("required") {
                out.extend(req.iter().filter_map(Y::as_str).map(str::to_string));
            }
            if let Some(Y::Sequence(parts)) = s.get("allOf") {
                for p in parts {
                    walk(all, p, out);
                }
            }
        }
        let all = schemas();
        let mut out = std::collections::BTreeSet::new();
        walk(
            &all,
            all.get(name).unwrap_or_else(|| panic!("no schema {name}")),
            &mut out,
        );
        assert!(
            !out.is_empty(),
            "{name} declares no required fields — wrong schema?"
        );
        out
    }

    /// Guard (defect class: hand-built read DTOs drifting from the spec the
    /// published `@nanobpm/engine-wasm/readmodel-types` are generated from). The
    /// facade builds each read result with `json!`, so nothing forces it to
    /// track a spec re-sync: #1291's upstream bump made `UserTaskResult.businessId`
    /// required while the facade kept omitting it — a type that lies to TS
    /// consumers. Every exported read is exercised against real engine state and
    /// must carry every spec-`required` key (present, possibly `null`).
    #[test]
    fn read_results_carry_every_spec_required_field() {
        let mut eng = TestEngine::new();
        eng.deploy(USER_TASK_XML).unwrap();
        eng.create_instance("p", r#"{"amount":1}"#, None, None, None)
            .unwrap();
        let form = parse(&eng.deploy_form(r#"{"id":"f","components":[]}"#).unwrap());
        let resource = parse(&eng.deploy_resource("r.md", "x").unwrap());

        let first = |v: J| v["items"][0].clone();
        let cases = [
            (
                "UserTaskResult",
                first(parse(&eng.search_user_tasks("").unwrap())),
            ),
            (
                "ProcessInstanceResult",
                first(parse(&eng.search_process_instances("").unwrap())),
            ),
            (
                "VariableSearchResult",
                first(parse(&eng.search_variables("", None).unwrap())),
            ),
            (
                "FormResult",
                parse(
                    &eng.get_form_by_key(form["formKey"].as_str().unwrap())
                        .unwrap(),
                ),
            ),
            (
                "ResourceResult",
                parse(
                    &eng.get_resource_by_key(resource["resourceKey"].as_str().unwrap())
                        .unwrap(),
                ),
            ),
        ];
        for (schema, got) in cases {
            let obj = got
                .as_object()
                .unwrap_or_else(|| panic!("{schema}: not an object: {got}"));
            let missing: Vec<_> = spec_required(schema)
                .into_iter()
                .filter(|k| !obj.contains_key(k))
                .collect();
            assert!(
                missing.is_empty(),
                "{schema} is missing spec-required {missing:?}: {got}"
            );
        }
    }

    /// `UserTaskResult.businessId` is the owning instance's business id at the
    /// task's creation, `null` when unset.
    #[test]
    fn search_user_tasks_surfaces_the_instance_business_id() {
        let mut eng = TestEngine::new();
        eng.deploy(USER_TASK_XML).unwrap();
        eng.apply(Command::CreateInstance {
            process_id: "p".into(),
            variables: Default::default(),
            tags: Vec::new(),
            business_id: Some("order-42".into()),
            process_definition_key: None,
            version: None,
        })
        .unwrap();
        eng.create_instance("p", "{}", None, None, None).unwrap();
        let items = parse(&eng.search_user_tasks("").unwrap())["items"].clone();
        let mut ids: Vec<J> = items
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["businessId"].clone())
            .collect();
        ids.sort_by_key(|v| v.to_string());
        assert_eq!(ids, vec![J::String("order-42".into()), J::Null]);
    }

    /// A user task snapshots the business id current at its creation: an id
    /// assigned later (here by completing a parallel job) must not enrich it
    /// (Camunda 8.10 contract; mirrors the gateway, #1295 review).
    #[test]
    fn search_user_tasks_reports_the_creation_time_business_id_snapshot() {
        const XML: &str = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="p">
          <bpmn:startEvent id="s" />
          <bpmn:parallelGateway id="fork" />
          <bpmn:userTask id="review">
            <bpmn:extensionElements><zeebe:userTask /></bpmn:extensionElements>
          </bpmn:userTask>
          <bpmn:serviceTask id="svc">
            <bpmn:extensionElements><zeebe:taskDefinition type="t" /></bpmn:extensionElements>
          </bpmn:serviceTask>
          <bpmn:endEvent id="e1" />
          <bpmn:endEvent id="e2" />
          <bpmn:sequenceFlow id="a" sourceRef="s" targetRef="fork" />
          <bpmn:sequenceFlow id="b" sourceRef="fork" targetRef="review" />
          <bpmn:sequenceFlow id="c" sourceRef="fork" targetRef="svc" />
          <bpmn:sequenceFlow id="d" sourceRef="review" targetRef="e1" />
          <bpmn:sequenceFlow id="f" sourceRef="svc" targetRef="e2" />
        </bpmn:process>
      </bpmn:definitions>"#;
        let mut eng = TestEngine::new();
        eng.deploy(XML).unwrap();
        eng.create_instance("p", "{}", None, None, None).unwrap();
        let jobs = parse(&eng.activate_jobs("t", 1, 60_000.0, "w", None).unwrap());
        let job_key: u64 = jobs[0]["key"].as_str().unwrap().parse().unwrap();
        eng.apply(Command::CompleteJob {
            job_key,
            attribution: None,
            lease_token: None,
            variables: Default::default(),
            adhoc_result: None,
            task_listener_result: None,
            business_id: Some("order-1".into()),
        })
        .unwrap();
        let task = parse(&eng.search_user_tasks("").unwrap())["items"][0].clone();
        let instance_key: u64 = task["processInstanceKey"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
        assert_eq!(
            eng.read_model
                .process_instance(instance_key)
                .and_then(|pi| pi.business_id)
                .as_deref(),
            Some("order-1"),
            "the instance itself carries the assigned id"
        );
        assert_eq!(
            task["businessId"],
            J::Null,
            "the pre-existing task is not enriched"
        );
    }

    #[test]
    fn reset_clears_the_read_model() {
        let mut eng = TestEngine::new();
        eng.deploy(USER_TASK_XML).unwrap();
        eng.create_instance("p", "{}", None, None, None).unwrap();
        assert_eq!(
            parse(&eng.search_user_tasks("").unwrap())["items"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        eng.reset();
        assert_eq!(
            parse(&eng.search_user_tasks("").unwrap())["items"]
                .as_array()
                .unwrap()
                .len(),
            0,
            "reset re-opens a fresh, empty read model"
        );
    }

    #[test]
    fn read_bodies_are_the_spec_search_query_models() {
        // Every migrated search takes the spec's `*SearchQuery` verbatim: the
        // no-query forms are accepted; a non-object root, a non-object `filter`,
        // malformed JSON, an unknown property (the old top-level shorthand
        // included) and an unknown enum spelling are rejected — never silently
        // broadened to "no filter".
        let mut eng = TestEngine::new();
        eng.deploy(USER_TASK_XML).unwrap();
        eng.create_instance("p", "{}", None, None, None).unwrap();

        for body in ["", "  ", "null", "{}", r#"{"filter":{}}"#] {
            assert!(eng.search_user_tasks_json(body).is_ok(), "{body:?}");
            assert!(eng.search_process_instances_json(body).is_ok(), "{body:?}");
            assert!(eng.search_variables_json(body, None).is_ok(), "{body:?}");
        }
        for body in [
            r#"[]"#,
            r#""x""#,
            r#"42"#,
            r#"true"#,
            r#"{"filter":[]}"#,
            r#"{"filter":42}"#,
            r#"{"#,
            r#"{"bogus":1}"#,
        ] {
            assert!(eng.search_user_tasks_json(body).is_err(), "{body:?}");
            assert!(eng.search_process_instances_json(body).is_err(), "{body:?}");
            assert!(eng.search_variables_json(body, None).is_err(), "{body:?}");
        }
        // The pre-#1898 top-level shorthand is not the spec shape: rejected.
        assert!(eng
            .search_user_tasks_json(r#"{"state":"CREATED"}"#)
            .is_err());
        // An unknown `UserTaskStateEnum` spelling is a request error, exactly as
        // the gateway rejects it at deserialization (case-sensitive).
        for bad in ["FOO", "created", ""] {
            let body = format!(r#"{{"filter":{{"state":"{bad}"}}}}"#);
            assert!(eng.search_user_tasks_json(&body).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn variable_search_truncates_long_values_like_the_gateway() {
        let mut eng = TestEngine::new();
        eng.deploy(USER_TASK_XML).unwrap();
        let long = "a".repeat(nanobpmn_read_model::VARIABLE_VALUE_PREVIEW_LEN + 50);
        eng.create_instance(
            "p",
            &format!(r#"{{"big":"{long}","small":"hi"}}"#),
            None,
            None,
            None,
        )
        .unwrap();
        let mut by_name = |truncate: Option<bool>| {
            let items = parse(&eng.search_variables_json("", truncate).unwrap())["items"].clone();
            let pick = |n: &str| {
                items
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|v| v["name"] == n)
                    .unwrap()
                    .clone()
            };
            (pick("big"), pick("small"))
        };
        // Default (`truncateValues` absent ⇒ true): the long value is cut to the
        // shared preview length and flagged; the short one is untouched.
        let (big, small) = by_name(None);
        assert_eq!(big["isTruncated"], true);
        assert!(
            big["value"].as_str().unwrap().len() <= nanobpmn_read_model::VARIABLE_VALUE_PREVIEW_LEN
        );
        assert_eq!(small["isTruncated"], false);
        assert_eq!(small["value"], "\"hi\"");
        // `truncateValues: false` returns the full value.
        let (big, _) = by_name(Some(false));
        assert_eq!(big["isTruncated"], false);
        assert_eq!(big["value"].as_str().unwrap().len(), long.len() + 2);
    }

    #[test]
    fn get_operations_map_the_shared_lookup_onto_null_and_errors() {
        // 404 ⇒ JSON `null` (absent form/resource key,
        // absent agent instance); 400 ⇒ an error (a malformed `LongKey`: form
        // or agent instance key, as native's conversion 400 — #2102, #2243).
        let mut eng = TestEngine::new();
        assert_eq!(eng.get_form_by_key_json("999999").unwrap(), "null");
        assert!(eng.get_form_by_key_json("not-a-key").is_err());
        assert!(eng.get_form_by_key_json("9223372036854775808").is_err());
        assert_eq!(eng.get_resource_by_key_json("999999").unwrap(), "null");
        // Camunda converts `resourceKey` too (#2237): a malformed one is a 400.
        assert!(eng.get_resource_by_key_json("x").is_err());
        assert_eq!(eng.get_agent_instance_json("999999").unwrap(), "null");
        assert!(eng.get_agent_instance_json("x").is_err());
        assert!(eng.get_agent_instance_json("0").is_err());
    }

    const CA_CHILD_XML: &str = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="ca-child">
          <bpmn:startEvent id="s" />
          <bpmn:serviceTask id="work">
            <bpmn:extensionElements>
              <zeebe:taskDefinition type="child-work" />
            </bpmn:extensionElements>
          </bpmn:serviceTask>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="a" sourceRef="s" targetRef="work" />
          <bpmn:sequenceFlow id="b" sourceRef="work" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;

    const CA_PARENT_XML: &str = r#"
      <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                        xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
        <bpmn:process id="ca-parent">
          <bpmn:startEvent id="s" />
          <bpmn:callActivity id="c1">
            <bpmn:extensionElements>
              <zeebe:calledElement processId="ca-child" />
            </bpmn:extensionElements>
          </bpmn:callActivity>
          <bpmn:endEvent id="e" />
          <bpmn:sequenceFlow id="a" sourceRef="s" targetRef="c1" />
          <bpmn:sequenceFlow id="b" sourceRef="c1" targetRef="e" />
        </bpmn:process>
      </bpmn:definitions>"#;

    #[test]
    fn search_process_instances_surfaces_call_activity_parent_and_root_keys() {
        // Issue #977 (Zeebe/C8 parity): the `engine-wasm` read model — the surface
        // nano-ide#473 / the console consume via `@nanobpm/engine-wasm` — must
        // surface the native call-activity hierarchy, not hard-code the linkage to
        // null. A `ca-parent` → `ca-child` run parks the child on a service-task
        // job so both instances stay ACTIVE and are projected.
        let mut eng = TestEngine::new();
        eng.deploy(CA_CHILD_XML).unwrap();
        eng.deploy(CA_PARENT_XML).unwrap();
        let snap = parse(
            &eng.create_instance("ca-parent", "{}", None, None, None)
                .unwrap(),
        );
        let parent_key = snap["instances"]
            .as_array()
            .and_then(|xs| xs.iter().find(|i| i["processId"] == "ca-parent"))
            .map(|i| i["key"].as_str().unwrap().to_string())
            .expect("parent instance created");

        let result = parse(&eng.search_process_instances("").unwrap());
        let items = result["items"].as_array().expect("items array");
        let by_id = |id: &str| -> J {
            items
                .iter()
                .find(|i| i["processDefinitionId"] == id)
                .unwrap_or_else(|| panic!("no {id} instance projected: {result}"))
                .clone()
        };

        // Top-level parent: no parent linkage, self-rooted (no-regression guard).
        let parent = by_id("ca-parent");
        assert_eq!(parent["processInstanceKey"], serde_json::json!(parent_key));
        assert_eq!(parent["parentProcessInstanceKey"], J::Null);
        assert_eq!(parent["parentElementInstanceKey"], J::Null);
        assert_eq!(
            parent["rootProcessInstanceKey"],
            serde_json::json!(parent_key),
            "a top-level instance roots to its own key, not null"
        );

        // Call-activity child: parent linkage populated, roots to the parent.
        let child = by_id("ca-child");
        assert_eq!(
            child["parentProcessInstanceKey"],
            serde_json::json!(parent_key),
            "the child reports its calling instance, not null"
        );
        assert_ne!(
            child["parentElementInstanceKey"],
            J::Null,
            "the child reports the spawning call-activity element instance"
        );
        assert_eq!(
            child["rootProcessInstanceKey"],
            serde_json::json!(parent_key),
            "the child roots to the top-level parent"
        );
    }

    /// Issue #1095 (mirrors #977 for user tasks): a `searchUserTasks` on a
    /// call-activity child-cell run must surface the resolved
    /// `rootProcessInstanceKey` — the top-level parent for a child-instance task,
    /// and its own key for a self-rooted top-level task — never the old
    /// hard-coded null. This is the engine-wasm surface the typed `urban-testkit`
    /// seam passes through, so a null here blocks child-cell escalation → epic
    /// correlation (nanobpm/nano-workforce#646).
    #[test]
    fn search_user_tasks_surfaces_call_activity_root_key() {
        // A child process that parks a user task, called from a parent, so the
        // child instance stays ACTIVE with an open task projected under a
        // non-self root.
        const UT_CHILD_XML: &str = r#"
          <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                            xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
            <bpmn:process id="ut-child">
              <bpmn:startEvent id="s" />
              <bpmn:userTask id="review">
                <bpmn:extensionElements><zeebe:userTask /></bpmn:extensionElements>
              </bpmn:userTask>
              <bpmn:endEvent id="e" />
              <bpmn:sequenceFlow id="a" sourceRef="s" targetRef="review" />
              <bpmn:sequenceFlow id="b" sourceRef="review" targetRef="e" />
            </bpmn:process>
          </bpmn:definitions>"#;
        const UT_PARENT_XML: &str = r#"
          <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                            xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
            <bpmn:process id="ut-parent">
              <bpmn:startEvent id="s" />
              <bpmn:callActivity id="c1">
                <bpmn:extensionElements>
                  <zeebe:calledElement processId="ut-child" />
                </bpmn:extensionElements>
              </bpmn:callActivity>
              <bpmn:endEvent id="e" />
              <bpmn:sequenceFlow id="a" sourceRef="s" targetRef="c1" />
              <bpmn:sequenceFlow id="b" sourceRef="c1" targetRef="e" />
            </bpmn:process>
          </bpmn:definitions>"#;

        let mut eng = TestEngine::new();
        eng.deploy(UT_CHILD_XML).unwrap();
        eng.deploy(UT_PARENT_XML).unwrap();
        let snap = parse(
            &eng.create_instance("ut-parent", "{}", None, None, None)
                .unwrap(),
        );
        let parent_key = snap["instances"]
            .as_array()
            .and_then(|xs| xs.iter().find(|i| i["processId"] == "ut-parent"))
            .map(|i| i["key"].as_str().unwrap().to_string())
            .expect("parent instance created");
        let child_key = snap["instances"]
            .as_array()
            .and_then(|xs| xs.iter().find(|i| i["processId"] == "ut-child"))
            .map(|i| i["key"].as_str().unwrap().to_string())
            .expect("child instance created");
        assert_ne!(parent_key, child_key, "child is a distinct instance");

        let result = parse(&eng.search_user_tasks("").unwrap());
        let items = result["items"].as_array().expect("items array");
        assert_eq!(items.len(), 1, "exactly the child's user task is projected");
        let task = &items[0];
        assert_eq!(task["elementId"], "review");
        assert_eq!(
            task["processInstanceKey"],
            serde_json::json!(child_key),
            "the task lives on the child instance"
        );
        assert_eq!(
            task["rootProcessInstanceKey"],
            serde_json::json!(parent_key),
            "the child-cell task roots to the top-level parent, not null"
        );
    }

    /// Issue #1095 no-regression guard: a top-level (self-rooted) user task
    /// reports `rootProcessInstanceKey == processInstanceKey`, never null.
    #[test]
    fn search_user_tasks_self_roots_a_top_level_task() {
        let mut eng = TestEngine::new();
        eng.deploy(USER_TASK_XML).unwrap();
        let snap = parse(&eng.create_instance("p", "{}", None, None, None).unwrap());
        let instance_key = snap["instances"][0]["key"].as_str().unwrap().to_string();

        let result = parse(&eng.search_user_tasks("").unwrap());
        let task = &result["items"][0];
        assert_eq!(task["processInstanceKey"], serde_json::json!(instance_key));
        assert_eq!(
            task["rootProcessInstanceKey"],
            serde_json::json!(instance_key),
            "a top-level task roots to its own key, not null"
        );
    }

    #[test]
    fn call_activity_propagates_variables_both_ways_through_the_shipped_artifact() {
        // Issue #1057 (Zeebe parity): a *bare* callActivity (no ioMappings,
        // propagate flags absent ⇒ both `true`) must copy the parent's variables
        // into the child at spawn AND merge the child's variables back into the
        // parent on completion — end-to-end through the shipped wasm surface the
        // console / Bojtos consume, not just the Rust unit layer.
        //
        // The child scriptTask computes `doubled = orderId * 2`. Observing
        // `doubled` on the *parent* proves BOTH directions in one shot: `orderId`
        // reached the child (parent→child), and its result crossed back
        // (child→parent). The parent parks on a downstream job so it stays ACTIVE
        // and its variables remain in the read model.
        const CHILD: &str = r#"
          <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                            xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
            <bpmn:process id="prop-child">
              <bpmn:startEvent id="s" />
              <bpmn:scriptTask id="dbl">
                <bpmn:extensionElements>
                  <zeebe:script expression="=orderId * 2" resultVariable="doubled" />
                </bpmn:extensionElements>
              </bpmn:scriptTask>
              <bpmn:endEvent id="e" />
              <bpmn:sequenceFlow id="a" sourceRef="s" targetRef="dbl" />
              <bpmn:sequenceFlow id="b" sourceRef="dbl" targetRef="e" />
            </bpmn:process>
          </bpmn:definitions>"#;
        const PARENT: &str = r#"
          <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                            xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
            <bpmn:process id="prop-parent">
              <bpmn:startEvent id="s" />
              <bpmn:callActivity id="c1">
                <bpmn:extensionElements>
                  <zeebe:calledElement processId="prop-child" />
                </bpmn:extensionElements>
              </bpmn:callActivity>
              <bpmn:serviceTask id="park">
                <bpmn:extensionElements>
                  <zeebe:taskDefinition type="park-work" />
                </bpmn:extensionElements>
              </bpmn:serviceTask>
              <bpmn:endEvent id="e" />
              <bpmn:sequenceFlow id="a" sourceRef="s" targetRef="c1" />
              <bpmn:sequenceFlow id="b" sourceRef="c1" targetRef="park" />
              <bpmn:sequenceFlow id="d" sourceRef="park" targetRef="e" />
            </bpmn:process>
          </bpmn:definitions>"#;

        let mut eng = TestEngine::new();
        eng.deploy(CHILD).unwrap();
        eng.deploy(PARENT).unwrap();
        let snap = parse(
            &eng.create_instance("prop-parent", r#"{"orderId": 21}"#, None, None, None)
                .unwrap(),
        );
        let parent_key = snap["instances"]
            .as_array()
            .and_then(|xs| xs.iter().find(|i| i["processId"] == "prop-parent"))
            .map(|i| i["key"].as_str().unwrap().to_string())
            .expect("parent instance created");

        let vars = parse(&eng.search_variables("", None).unwrap());
        let items = vars["items"].as_array().expect("items array");
        let doubled = items.iter().find(|v| {
            v["name"] == "doubled" && v["processInstanceKey"] == serde_json::json!(parent_key)
        });
        assert!(
            doubled.is_some(),
            "the child's computed `doubled` must merge back onto the parent \
             (propagateAllChildVariables default true): {vars}"
        );
        assert_eq!(
            doubled.unwrap()["value"],
            "42",
            "orderId=21 reached the child (propagateAllParentVariables default true) \
             and doubled=42 crossed back"
        );
    }

    #[test]
    fn agent_instance_projection_rejects_corrupt_projected_json() {
        let mut eng = TestEngine::new();
        let minted = mint_agent_instance(&mut eng);
        let key = minted["agentInstanceKey"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
        let mut row = eng.read_model.agent_instance(key).unwrap();
        assert!(nanobpmn_search::agent::agent_instance_result(&row).is_ok());
        // Corrupt projected JSON is rejected, never silently defaulted.
        row.tools_json = "not JSON".into();
        assert!(nanobpmn_search::agent::agent_instance_result(&row).is_err());
    }

    // The read-model history output must mirror the gateway's
    // `AgentInstanceHistoryItemResult` wire shape, not dump the engine's internal
    // snake_case layout: content blocks use camelCase keys + REST `contentType`
    // spellings, an `object` payload round-trips as structured JSON (never a
    // JSON-in-a-string), and `producedAt` is an RFC-3339 string round-tripped from
    // the string the driver parsed to millis. Guards the S6 parity fix for the
    // regenerated engine-wasm AgentInstance surface.
    #[test]
    fn agent_history_output_is_rest_shaped_and_round_trips_json_object() {
        let mut eng = TestEngine::new();
        let minted = mint_agent_instance(&mut eng);
        let req = serde_json::json!({
            "elementInstanceKey": minted["elementInstanceKey"],
            "jobKey": minted["jobKey"],
            "jobLease": minted["jobLease"],
            "status": "THINKING",
            "history": [{
                "historyItemId": "assistant-json",
                "loopIteration": 1,
                "producedAt": "2026-01-02T03:04:05.250Z",
                "role": "ASSISTANT",
                "content": [
                    { "contentType": "OBJECT", "object": { "a": 1, "b": [2, 3] } },
                    { "contentType": "TEXT", "text": "hello" },
                ],
            }],
        });
        eng.update_agent_instance(
            minted["agentInstanceKey"].as_str().unwrap(),
            &req.to_string(),
        )
        .unwrap();

        let history = parse(
            &eng.search_agent_instance_history(
                minted["agentInstanceKey"].as_str().unwrap(),
                r#"{"filter":{"commitStatus":"PENDING"}}"#,
            )
            .unwrap(),
        );
        let turn = history["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["role"] == "ASSISTANT")
            .expect("the pushed ASSISTANT turn");

        // producedAt is the RFC-3339 string the gateway emits.
        assert_eq!(turn["producedAt"], "2026-01-02T03:04:05.250Z");

        let content = turn["content"].as_array().unwrap();
        let obj_block = &content[0];
        // camelCase keys + REST enum spelling, never the engine's snake_case layout.
        assert_eq!(obj_block["contentType"], "OBJECT");
        assert!(
            obj_block.get("content_type").is_none(),
            "no snake_case content_type leaks: {obj_block}"
        );
        assert!(
            obj_block.get("documentReference").is_none()
                && obj_block.get("document_reference").is_none(),
            "OBJECT contains no unrelated union fields: {obj_block}"
        );
        // The `object` payload round-trips as structured JSON, not a JSON string.
        assert_eq!(
            obj_block["object"],
            serde_json::json!({ "a": 1, "b": [2, 3] })
        );

        // toolCalls / tools are present as arrays in the REST shape.
        assert!(turn["toolCalls"].is_array() && turn["tools"].is_array());
    }

    /// Registers an agent instance through the worker job and returns its
    /// identity JSON together with the activated job's attribution.
    fn mint_agent_instance(eng: &mut TestEngine) -> J {
        let xml = include_str!("../../engine-core/tests/fixtures/external-agent-job-type.bpmn")
            .replace("agentType=\"external\"", "agentType=\"aiAgentTask\"");
        eng.deploy(&xml).unwrap();
        eng.create_instance(
            "external-agent-routing",
            r#"{"route":"senior:rebase"}"#,
            None,
            None,
            None,
        )
        .unwrap();
        assert_eq!(
            parse(&eng.search_agent_instances("{}").unwrap())["items"],
            serde_json::json!([])
        );
        let jobs = parse(
            &eng.activate_jobs("senior:rebase", 1, 60_000.0, "W", Some(true))
                .unwrap(),
        );
        let job = &jobs[0];
        eng.create_agent_instance(
            &serde_json::json!({
                "elementInstanceKey": job["elementInstanceKey"],
                "jobKey": job["key"],
                "jobLease": job["jobLeaseToken"],
                "history": [{
                    "historyItemId": "initial-config", "loopIteration": 1,
                    "producedAt": "2026-01-02T03:04:05Z", "role": "CONFIGURATION",
                    "content": [], "model": "gpt", "provider": "openai",
                    "systemPrompt": [{"contentType":"TEXT", "text":"Be helpful"}],
                }],
            })
            .to_string(),
        )
        .unwrap();
        let mut agent = parse(&eng.search_agent_instances("{}").unwrap())["items"][0].clone();
        agent["elementInstanceKey"] = job["elementInstanceKey"].clone();
        agent["jobKey"] = job["key"].clone();
        agent["jobLease"] = job["jobLeaseToken"].clone();
        agent["jobLeaseToken"] = job["jobLeaseToken"].clone();
        agent
    }

    /// The instance's current `tools` array via the read channel.
    fn instance_tools(eng: &mut TestEngine, key: &str) -> Vec<J> {
        let inst = parse(
            &eng.search_agent_instances(&format!(r#"{{"filter":{{"agentInstanceKey":"{key}"}}}}"#))
                .unwrap(),
        )["items"][0]
            .clone();
        inst["tools"].as_array().cloned().unwrap_or_default()
    }

    #[test]
    fn update_agent_instance_stages_tools_in_configuration_history() {
        let mut eng = TestEngine::new();
        let minted = mint_agent_instance(&mut eng);
        let key = minted["agentInstanceKey"].as_str().unwrap().to_string();
        let request = serde_json::json!({
            "elementInstanceKey": minted["elementInstanceKey"],
            "jobKey": minted["jobKey"], "jobLease": minted["jobLease"],
            "history": [{
                "historyItemId": "new-tools", "loopIteration": 1, "role":"CONFIGURATION",
                "producedAt": "2026-01-02T03:04:06Z", "content": [],
                "tools": [{"name":"search", "description":null, "elementId":null}],
            }],
        });
        eng.update_agent_instance(&key, &request.to_string())
            .unwrap();
        assert!(
            instance_tools(&mut eng, &key).is_empty(),
            "uncommitted tools are pending"
        );
        eng.complete_job(
            minted["jobKey"].as_str().unwrap(),
            "{}",
            Some(minted["jobLease"].as_str().unwrap().to_owned()),
        )
        .unwrap();
        assert_eq!(instance_tools(&mut eng, &key)[0]["name"], "search");
    }

    // The request-level `jobKey`/`jobLease` must be attributed to every appended
    // history turn, mirroring the gateway (`agent_history_turn_from`). The read
    // channel projects `jobKey` onto each history item, so a turn pushed with a
    // `jobKey` must carry it — otherwise wasm callers cannot exercise the job
    // attribution/dedupe semantics the gateway supports.
    #[test]
    fn update_agent_instance_stamps_job_attribution_onto_each_turn() {
        let mut eng = TestEngine::new();
        let minted = mint_agent_instance(&mut eng);
        let key = minted["agentInstanceKey"].as_str().unwrap().to_string();
        let req = serde_json::json!({
            "elementInstanceKey": minted["elementInstanceKey"],
            "status": "THINKING",
            "jobKey": minted["jobKey"],
            "jobLease": minted["jobLease"],
            "history": [
                {
                    "historyItemId": "assistant-a",
                    "loopIteration": 1,
                    "producedAt": "2026-01-02T03:04:05.250Z",
                    "role": "ASSISTANT",
                    "content": [{ "contentType": "TEXT", "text": "a" }],
                },
                {
                    "historyItemId": "assistant-b",
                    "loopIteration": 1,
                    "producedAt": "2026-01-02T03:04:06.250Z",
                    "role": "ASSISTANT",
                    "content": [{ "contentType": "TEXT", "text": "b" }],
                },
            ],
        });
        eng.update_agent_instance(&key, &req.to_string()).unwrap();

        let history = parse(
            &eng.search_agent_instance_history(&key, r#"{"filter":{"commitStatus":"PENDING"}}"#)
                .unwrap(),
        );
        let assistant: Vec<&J> = history["items"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|t| t["role"] == "ASSISTANT")
            .collect();
        assert_eq!(assistant.len(), 2, "both pushed turns are present");
        for turn in assistant {
            assert_eq!(
                turn["jobKey"], minted["jobKey"],
                "each turn carries the request jobKey: {turn}"
            );
            assert_eq!(turn["jobLeaseToken"], minted["jobLeaseToken"]);
        }
    }

    #[test]
    fn update_agent_instance_requires_keys_but_treats_lease_as_opaque() {
        type Update = agent_command::rest_models::AgentInstanceUpdateRequest;
        let request = serde_json::json!({
            "elementInstanceKey":"1", "jobKey":"2", "jobLease":"opaque:token/0009",
        });
        let parsed: Update = agent_command::decode_request(&request.to_string()).unwrap();
        // The legacy `jobLease` deserializes into its own field; presence and
        // reconciliation are handler-enforced (see `agent_lease_token`), not
        // folded onto the canonical field by a serde alias.
        assert_eq!(parsed.job_lease.as_deref(), Some("opaque:token/0009"));
        assert_eq!(parsed.job_lease_token, None);
        // The structural keys remain required at deserialize time.
        for key in ["elementInstanceKey", "jobKey"] {
            let mut missing = request.clone();
            missing.as_object_mut().unwrap().remove(key);
            assert!(agent_command::decode_request::<Update>(&missing.to_string()).is_err());
            let mut null = request.clone();
            null[key] = J::Null;
            assert!(agent_command::decode_request::<Update>(&null.to_string()).is_err());
        }
        for field in ["definition", "limits", "metrics", "tools"] {
            let mut old_shape = request.clone();
            // The retired top-level fields are undefined properties: rejected
            // like the gateway's strict extractor does (which, like it, skips
            // an explicit `null`).
            old_shape[field] = serde_json::json!({});
            assert!(agent_command::decode_request::<Update>(&old_shape.to_string()).is_err());
        }
    }

    #[test]
    fn agent_lease_reconcile_matches_rest_deprecation_window() {
        // Canonical-only and legacy-only both resolve to their supplied token
        // (the deprecation window keeps legacy `jobLease` working).
        assert_eq!(
            agent_lease_token(Some("canon".into()), None).unwrap(),
            Some("canon".into())
        );
        assert_eq!(
            agent_lease_token(None, Some("legacy".into())).unwrap(),
            Some("legacy".into())
        );
        // An EQUAL dual-send is accepted (mirrors REST) — a serde alias would
        // have rejected it as a duplicate field.
        assert_eq!(
            agent_lease_token(Some("same".into()), Some("same".into())).unwrap(),
            Some("same".into())
        );
        // A DIFFERING dual-send fails loudly rather than fencing on a stale token,
        // with the gateway's own detail.
        assert_eq!(
            agent_lease_token(Some("a".into()), Some("b".into()))
                .unwrap_err()
                .detail,
            agent_command::CONFLICTING_LEASE_TOKENS_DETAIL
        );
        // Neither name supplied resolves to no token; the shared conversion
        // then rejects the request because the lease is required.
        assert_eq!(agent_lease_token(None, None).unwrap(), None);
        let body: agent_command::rest_models::AgentInstanceUpdateRequest =
            agent_command::decode_request(r#"{"elementInstanceKey":"1","jobKey":"2"}"#).unwrap();
        assert!(agent_command::update_agent_instance("3", &body, None).is_err());
    }

    #[test]
    fn create_agent_instance_accepts_equal_dual_send() {
        let mut eng = TestEngine::new();
        let xml = include_str!("../../engine-core/tests/fixtures/external-agent-job-type.bpmn")
            .replace("agentType=\"external\"", "agentType=\"aiAgentTask\"");
        eng.deploy(&xml).unwrap();
        eng.create_instance(
            "external-agent-routing",
            r#"{"route":"senior:rebase"}"#,
            None,
            None,
            None,
        )
        .unwrap();
        let jobs = parse(
            &eng.activate_jobs("senior:rebase", 1, 60_000.0, "W", Some(true))
                .unwrap(),
        );
        let job = &jobs[0];
        let token = job["jobLeaseToken"].as_str().unwrap();
        let history = serde_json::json!([{
            "historyItemId": "initial-config", "loopIteration": 1,
            "producedAt": "2026-01-02T03:04:05Z", "role": "CONFIGURATION",
            "content": [], "model": "gpt", "provider": "openai",
            "systemPrompt": [{"contentType":"TEXT", "text":"Be helpful"}],
        }]);
        // An EQUAL dual-send (both jobLeaseToken and jobLease, same value) is
        // accepted — the alias-based shape previously rejected it as a duplicate
        // field, making the WASM window inconsistent with REST (#1283). The
        // conflicting/missing branches are covered by the pure-reconcile unit
        // test above and the server REST regression suite (they return a
        // `JsValue` error the native test target cannot construct).
        eng.create_agent_instance(
            &serde_json::json!({
                "elementInstanceKey": job["elementInstanceKey"], "jobKey": job["key"],
                "jobLeaseToken": token, "jobLease": token, "history": history,
            })
            .to_string(),
        )
        .expect("equal dual-sent lease fields are accepted");
    }

    /// Server/WASM parity for the agent write surface (#1941): the WASM
    /// `createAgentInstance` answers exactly what the gateway's shared
    /// conversion (`nanobpmn-agent-command`, also run by
    /// `create_agent_instance_inner` in the server) produces when applied to an
    /// identical engine — the WASM driver adds no request handling of its own.
    #[test]
    fn create_agent_instance_matches_the_shared_gateway_conversion() {
        let setup = || {
            let mut eng = TestEngine::new();
            let xml = include_str!("../../engine-core/tests/fixtures/external-agent-job-type.bpmn")
                .replace("agentType=\"external\"", "agentType=\"aiAgentTask\"");
            eng.deploy(&xml).unwrap();
            eng.create_instance(
                "external-agent-routing",
                r#"{"route":"senior:rebase"}"#,
                None,
                None,
                None,
            )
            .unwrap();
            let jobs = parse(
                &eng.activate_jobs("senior:rebase", 1, 60_000.0, "W", Some(true))
                    .unwrap(),
            );
            (eng, jobs[0].clone())
        };
        let (mut via_wasm, job) = setup();
        let (mut via_shared, twin_job) = setup();
        assert_eq!(job, twin_job, "the twin engines are deterministic");
        let request = serde_json::json!({
            "elementInstanceKey": job["elementInstanceKey"], "jobKey": job["key"],
            "jobLeaseToken": job["jobLeaseToken"],
            "history": [
                {
                    "historyItemId": "initial-config", "loopIteration": 1,
                    "producedAt": "2026-01-02T03:04:05+02:00", "role": "CONFIGURATION",
                    "content": [], "model": "gpt", "provider": "openai",
                    "systemPrompt": [{"contentType":"TEXT", "text":"Be helpful"}],
                    "tools": [{"name": "search", "elementId": "search", "description": "find"}],
                    "limits": {"maxTokens": 20, "maxModelCalls": 2, "maxToolCalls": 3},
                },
                {
                    "historyItemId": "user-1", "loopIteration": 1,
                    "producedAt": "2026-01-02T03:04:06.250Z", "role": "USER",
                    "content": [{"contentType":"OBJECT", "object": {"a": [1, 2]}}],
                },
            ],
        })
        .to_string();

        let wasm_result = parse(&via_wasm.create_agent_instance(&request).unwrap());

        let body: agent_command::rest_models::AgentInstanceCreationRequest =
            agent_command::decode_request(&request).unwrap();
        let create =
            agent_command::create_agent_instance(&body, body.job_lease_token.as_deref()).unwrap();
        let submitted_ids = create.submitted_ids();
        let events = via_shared.apply(create.into_command()).unwrap();
        let shared_result = serde_json::to_value(
            agent_command::rest_models::AgentInstanceCreationResult::new(
                agent_command::rest_models::AgentInstanceKey(
                    agent_command::created_agent_instance_key(&events)
                        .unwrap()
                        .to_string(),
                ),
                agent_command::created_history_from_events(&events, submitted_ids).unwrap(),
            ),
        )
        .unwrap();
        assert_eq!(wasm_result, shared_result);
        assert_eq!(
            parse(&via_wasm.events().unwrap()),
            parse(&via_shared.events().unwrap()),
            "the WASM driver applied exactly the shared conversion's command"
        );
    }

    /// Drift guard (#1941): the WASM agent write surface must not grow a
    /// hand-written request shape again — it decodes the generated models
    /// through `nanobpmn-agent-command`.
    #[test]
    fn agent_write_surface_has_no_hand_written_request_structs() {
        let source = include_str!("lib.rs");
        for retired in [
            "CreateAgentInstanceReq",
            "UpdateAgentInstanceReq",
            "AgentTurnReq",
            "AgentLimitsReq",
            "AgentToolReq",
            "AgentToolCallReq",
            "AgentMetricsReq",
            "AgentContentReq",
        ] {
            let decl = format!("struct {retired}");
            assert!(!source.contains(&decl), "{decl} is back in engine-wasm");
        }
    }

    #[test]
    fn agent_instance_search_honours_the_nested_rest_filter_shape() {
        let mut eng = TestEngine::new();
        let minted = mint_agent_instance(&mut eng);
        let key = minted["agentInstanceKey"].as_str().unwrap().to_string();

        let mut count = |body: &str| {
            parse(&eng.search_agent_instances(body).unwrap())["items"]
                .as_array()
                .unwrap()
                .len()
        };

        // The canonical REST envelope `{ "filter": { … } }` is honoured, not
        // silently ignored: a nested key that matches returns the instance, and a
        // nested key that does not match filters it out. Without the unwrap the
        // nested body would be treated as unfiltered and always return 1.
        assert_eq!(
            count(&format!(r#"{{"filter":{{"agentInstanceKey":"{key}"}}}}"#)),
            1
        );
        assert_eq!(count(r#"{"filter":{"agentInstanceKey":"999999999"}}"#), 0);
        // The legacy top-level shorthand is not in the spec: it is rejected,
        // never silently run as an unfiltered search (#1883).
        assert!(eng
            .search_agent_instances_json(&format!(r#"{{"agentInstanceKey":"{key}"}}"#))
            .is_err());
    }

    #[test]
    fn agent_history_search_honours_the_nested_rest_filter_shape() {
        let mut eng = TestEngine::new();
        let minted = mint_agent_instance(&mut eng);
        let key = minted["agentInstanceKey"].as_str().unwrap().to_string();
        let req = serde_json::json!({
            "elementInstanceKey": minted["elementInstanceKey"],
            "jobKey": minted["jobKey"],
            "jobLease": minted["jobLease"],
            "status": "THINKING",
            "history": [{
                "historyItemId":"filter-test",
                "loopIteration": 1,
                "producedAt": "2026-01-02T03:04:05.250Z",
                "role": "ASSISTANT",
                "content": [{ "contentType": "TEXT", "text": "hello" }],
            }],
        });
        eng.update_agent_instance(&key, &req.to_string()).unwrap();

        let mut has_assistant = |body: &str| {
            parse(&eng.search_agent_instance_history(&key, body).unwrap())["items"]
                .as_array()
                .unwrap()
                .iter()
                .any(|t| t["role"] == "ASSISTANT")
        };

        assert!(!has_assistant("{}"), "default excludes pending history");
        assert!(has_assistant(r#"{"filter":{"commitStatus":"PENDING"}}"#));
        assert!(eng
            .search_agent_instance_history_json(&key, r#"{"commitStatus":"PENDING"}"#)
            .is_err());
    }
}
