//! The engine: a single-writer command/event/applier loop.
//!
//! [`Engine::apply_command`] is the one entry point that changes anything. It:
//!
//! 1. validates the [`Command`] and emits the top-level event(s),
//! 2. drives an internal work queue of [`Step`]s — the BPMN element lifecycle —
//!    until the instance is quiescent (finished, or resting on a job/incident),
//! 3. detects process-instance completion,
//!
//! applying every event through [`state::apply`] as it goes. The processor
//! ([`Engine::process_step`]) only *reads* state and *decides*; it never mutates.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use crate::command::{Command, JobAttribution};
use crate::event::Event;
use crate::model::{ElementId, ElementKind, IncomingFlow, ProcessDefinition, SequenceFlow, Value};
use crate::state::{self, Key, ProcessInstanceState, State};

mod ack_outcome;
mod adhoc;
mod agent_behavior;
mod agent_instance;
mod api;
mod boundary;
mod call_activity;
mod command;
mod compensation_escalation;
pub(crate) mod completion_step;
mod debug;
pub(crate) mod definition_suspension;
mod deploy;
mod event_gateway_trigger;
mod event_subprocess;
mod expression;
mod flow_scope;
pub(crate) mod gateway_route;
mod incidents;
mod jobs;
pub(crate) mod join_bookkeeping;
pub(crate) mod join_guard;
mod lifecycle;
mod listeners;
mod memory;
pub(crate) mod message_start_lock;
mod mi_start;
mod migration;
mod modify;
mod multi_instance;
mod publication_decision;
mod resolve;
mod setup;
mod start_message_guard;
mod step_guard;
pub(crate) mod stranded_completion;
mod stranded_repair;
pub(crate) mod timer_cycle;
mod timers_catch;
#[cfg(any(test, kani))]
mod token_flow;
mod user_task;
pub use debug::{BreakCondition, DebugSession};
use resolve::rearm_repetitions;

/// Whether the fixpoint loop should keep draining after a processed step, or pause
/// and hand control back to a debugger. See [`StepDriver`].
enum Drive {
    Continue,
    Pause,
}

/// Consulted by [`Engine::run_with`] after every processed [`Step`], with the
/// slice of events that step emitted. Production uses [`RunToCompletion`] (never
/// pauses); the debugger supplies pausing drivers so the *same* loop can single-
/// step or break, without forking the step semantics in [`Engine::process_step`].
trait StepDriver {
    fn after_step(&mut self, events: &[Event]) -> Drive;
}

/// The run-to-completion driver: never pauses. This is what real workers see;
/// because `run_with` is generic over the driver, the `RunToCompletion`
/// instantiation monomorphizes and its `#[inline]` `after_step` (always
/// `Continue`) optimizes away, so the production path keeps the old `run` loop's
/// codegen — no vtable, no per-step call.
struct RunToCompletion;

impl StepDriver for RunToCompletion {
    #[inline]
    fn after_step(&mut self, _events: &[Event]) -> Drive {
        Drive::Continue
    }
}

/// The captured mid-drain state of the fixpoint loop: the still-pending work queue
/// and the conditional-reevaluation cursor. Returned by [`Engine::run_with`] when a
/// driver pauses, and fed back in to resume exactly where it left off. Opaque to
/// callers (wraps the private [`Step`] queue), owned by a [`DebugSession`].
struct Paused {
    queue: VecDeque<Step>,
    cursor: usize,
}

/// See [`Engine::emit_pending_correlation_ack`] (#1874).
#[derive(Debug, Clone)]
struct PendingCorrelationAck {
    subscription_key: Key,
    message_key: Key,
    instance_key: Key,
    target_partition: u64,
    delivery_key: Key,
}

/// The version of the serialized snapshot/event **payload** shape (the
/// serde-derived form of [`EngineSnapshot`] / [`State`] / [`crate::Event`]).
///
/// This is the single source of truth the on-disk snapshot envelope stamps into
/// its header (`format_version`) and the number the CI drift guard (#1069) is
/// tied to. It lives here in `engine-core` — alongside the types it versions —
/// rather than in the storage crate, because the dependency edge is one-way
/// (`nano-server-storage` -> `engine-core`); the storage envelope references
/// this constant *downward*. engine-core cannot see storage, so the guard that
/// fingerprints these types (also in engine-core) can only tie to a constant
/// that lives here.
///
/// Bump this whenever a **breaking** change is made to the serialized shape of
/// the snapshot or event payload (a rename/retag/type-change/reorder — anything
/// serde's additive `#[serde(default)]` forward-compat does not rescue). A bump
/// declares "old on-disk snapshots at a lower version are not payload-compatible
/// with this build", which the loader surfaces as a typed format mismatch (and
/// #1071's replay-migrator branches on).
///
/// `0` is reserved for the historical *headerless* on-disk format (bare
/// `serde_json` with no envelope); the first versioned envelope is `1`.
/// Version `2` writes opaque string lease tokens, typed system-prompt arrays,
/// and explicitly nullable history metrics.
/// Persistence decoders retain numeric tokens and literal legacy prompt strings
/// so version-1 journals and snapshots still load.
/// Version `3` reframes the LOCAL (non-Raft) `snapshot.*.bin` / `msnapshot.bin`
/// payload as the #1337 chunked sidecar stream (control frame + bounded
/// instance-chunk frames + a terminal end frame) so a snapshot never
/// materializes the whole cold/spilled set in RAM (#1463). The versioned
/// `EngineSnapshot` *payload shape* itself is unchanged — a v3 control frame
/// carries the same `EngineSnapshot` value a v2 monolith did — so version-2
/// (and headerless version-0) snapshots still load under this build, and a
/// pre-v3 build fails a v3 file closed as `FormatMismatch` (then migrates it by
/// replay, #1071).
/// Version `4` adds gateway-owned event-based gateway subscriptions
/// (`ProcessInstance::gateway_subscriptions`, #1963 / #2003). The payload is
/// additive, so v3 snapshots migrate unchanged — EXCEPT one holding an in-flight
/// legacy event-gateway race (`State::legacy_event_gateway_race_instances`),
/// which the loader refuses with a typed `LegacyEventGatewayRace` error naming
/// the instances (settle or cancel them on the previous release first). See
/// `docs/adr/0067-event-gateway-runtime-latch.md` for the replay contract.
/// Version `5` adds root-scope completion evidence
/// (`ProcessInstance::last_root_completed`, #2165) that the stranded-completion
/// net needs. The field is additive, but a pre-v5 snapshot holding a drained
/// active instance (a candidate) lacks the evidence, so the loader refuses it
/// with a typed, *migratable* `SnapshotLoadError` and the replay migrator
/// (#1071) rebuilds it from the journal, keeping replicas convergent.
pub const SNAPSHOT_FORMAT_VERSION: u32 = 5;
/// A compact, serializable capture of an [`Engine`]: its materialized [`State`]
/// plus the scalar generator and clock metadata required to resume operation
/// identically. Produced by [`Engine::snapshot`] and consumed by
/// [`Engine::from_snapshot`]; the body of a bounded Raft state-machine snapshot.
#[cfg(feature = "serde")]
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct EngineSnapshot {
    pub state: State,
    pub partition_id: u64,
    pub next_local: u64,
    pub num_partitions: u64,
    pub now: u64,
    pub start_dispatch_rr: u64,
    /// The last Raft applied-entry record (#1405) at snapshot time —
    /// `(raft log index, opaque replication state)` — so a snapshot+tail
    /// recovery restores it exactly as a full journal replay would. Additive: a
    /// pre-#1405 snapshot decodes with `None`.
    #[serde(default)]
    pub raft_applied: Option<(u64, String)>,
}

/// Synthetic worker name stamped on a job whose activation lease was recovered
/// from a soft lease digest by a newly-promoted leader (see
/// [`Engine::recover_lease`]). It marks the lease as "restored from a digest, not
/// held by a live worker connection".
/// Never a durable attribution: [`state::Job::attribution_worker`] filters it.
pub const LEASE_DIGEST_WORKER: &str = "__lease_digest__";

struct ActivationPlan {
    job_keys: Vec<Key>,
    worker: String,
    timeout: u64,
    now: u64,
    options: crate::JobActivationOptions,
    durable: bool,
}

/// An embeddable BPMN engine instance.
///
/// Holds all state in memory. It is `Send` and contains no threads, locks or I/O,
/// so it can be owned by a single actor/task on a server, wrapped behind an FFI
/// boundary on mobile, or compiled to wasm.
#[derive(Debug, Default)]
pub struct Engine {
    state: State,
    /// Id of the partition this engine instance owns. Mints keys in its own
    /// namespace (see [`crate::partition_of`]); `0` for a single-partition host,
    /// which yields the historical `1, 2, 3, …` key sequence.
    partition_id: u64,
    /// Per-partition monotonic local counter. The next minted key is
    /// `compose_key(partition_id, next_local + 1)`. The single-writer loop makes
    /// plain increments deterministic.
    next_local: u64,
    /// Total number of partitions in the cluster (`1` for a single-partition
    /// host). Used to place message subscriptions on the partition owning
    /// `hash(correlation_key)` (see [`crate::subscription_partition`]); with a
    /// value of `1` every subscription is local, so behaviour is unchanged.
    num_partitions: u64,
    /// The clock reading for the command currently being processed, in the units
    /// the host supplies (Unix epoch milliseconds on the server). Set at the top
    /// of [`Engine::apply_command_at`] and read where the engine stamps a
    /// timestamp onto an event (e.g. when an incident is raised). The engine
    /// never reads a wall clock itself; replay is unaffected because the
    /// timestamp is carried on the event.
    now: u64,
    /// Per-command FEEL evaluation environment (#1642): the command's `now`
    /// plus an RNG seeded from replicated engine state, installed around
    /// planning and draining so FEEL's `now()`/`today()`/`random number()`/
    /// `uuid()` agree across Raft replicas. Reseeded by every
    /// `plan_command_at`, so it is per-command scratch and never snapshotted.
    feel_env: crate::feel::EvalEnv,
    /// Round-robin cursor for spreading start-triggered (message-/timer-start)
    /// instances across the cluster's partitions. Not derived from events (the
    /// chosen target is baked onto the emitted `StartInstanceDispatched` event,
    /// so replay is unaffected), so it is carried explicitly: in the snapshot
    /// and in every [`Event::RaftEntryApplied`] record (#1405), which a replay
    /// restores — a replica seeded from the journal then routes the next
    /// round-robin start exactly like a peer that never restarted.
    start_dispatch_rr: u64,
    /// LEGACY (pre-cutover) lenient completion (#1661, ADR 0066 "Rolling
    /// upgrade"): host config set from the activation policy at startup,
    /// identically on every node — today's (pre-#1661) behaviour, kept only
    /// until every cluster member advertises the replicated-lenient feature and
    /// the leader commits `SetLenientCompletion`. From that log index on the
    /// replicated [`State::lenient_completion`] governs; this flag can then only
    /// agree with it (lenience is one-way). NOT part of the snapshot.
    legacy_lenient_completion: bool,
    /// The current command's proposer-stamped terminal deadlines (#1494, #1570):
    /// `job_key -> deadline` from the replicated command envelope
    /// (`ReplicatedCommand::terminal_deadlines`, passed via
    /// [`Engine::apply_command_records_stamped_at`]) plus any per-job
    /// [`JobAttribution::deadline`] on `CompleteJob` / `FailJob` /
    /// `ThrowJobError`, read by [`Engine::job_terminal_deadline`] at the
    /// [`Engine::emit`] choke point. Per-command scratch: armed before
    /// planning and cleared on every exit so a rejected command's stamps can
    /// never leak into a later one. Never snapshotted.
    terminal_deadline_stamps: BTreeMap<Key, u64>,
    /// The current command's caller `operationReference` (#1556), set ONLY by
    /// [`Engine::apply_command_records_at`] — the single seam that stamps it on
    /// every [`Record`](crate::Record) the command produces — and read at the
    /// [`Engine::emit`] choke point for the legacy per-event audit fields.
    /// Per-command scratch: reset by every `plan_command_at`. Never
    /// snapshotted.
    operation_reference: Option<i64>,
    /// Test-only probe (#1528 review): counts every linear scan of
    /// `state.user_tasks` a teardown performs — both the per-element `None`
    /// fallback and every shared-index construction — so a
    /// regression test can assert an N-member teardown scans ONCE (the shared
    /// fallback index), never once per member. Never snapshotted; always 0 in
    /// production builds.
    #[cfg(test)]
    pub(crate) user_task_scan_count: std::cell::Cell<usize>,
    /// Test-only count of scope-map scans by `cancel_scope_tree_events`.
    #[cfg(test)]
    pub(crate) scope_scan_count: std::cell::Cell<usize>,
    /// Test-only probe (#1767): counts every full scan of the job / timer /
    /// subscription / incident maps a teardown performs (per-element fallbacks
    /// and [`boundary::TeardownIndex`] builds), so a regression test can assert
    /// an N-child teardown scans a constant number of times, never once per
    /// child. Never snapshotted; always 0 in production builds.
    #[cfg(test)]
    pub(crate) resource_scan_count: std::cell::Cell<usize>,
    /// Test-only count of process instances `cascade_cancel_children` examined
    /// as candidate call-activity children (#1827). The cascade runs on every
    /// command that ends an instance, so it must look up the ended parents'
    /// children, never walk the resident instance map.
    #[cfg(test)]
    pub(crate) cascade_scan_count: std::cell::Cell<usize>,
    /// Test-only count of buffered messages visited while building
    /// subscriptions' candidate queues (#1874): only messages matching the
    /// subscription's name + correlation key are ever visited (index read),
    /// once per subscription per command — never the whole buffer.
    #[cfg(test)]
    pub(crate) buffer_scan_count: std::cell::Cell<usize>,
    /// When `true`, runtime event application ([`Engine::emit`]) records the
    /// instances whose variables changed into [`Engine::dirty_vars`] and terminal
    /// evictions into [`Engine::forgotten_vars`], so a host can checkpoint just
    /// the delta into an authoritative durable variable store and write a lean
    /// (control-only) snapshot. Off by default (the full-variable snapshot path is
    /// unchanged); set by the host from `NANOBPMN_LEAN_SNAPSHOT`. Not part of the
    /// snapshot — it is pure host-side bookkeeping and never affects determinism.
    track_dirty_vars: bool,
    /// Resumable scan position for [`Engine::retire_below`] (#1908): the next
    /// key to examine, so each call examines a bounded window of the resident
    /// backlog and successive calls sweep all of it. Host-side bookkeeping
    /// only — not part of the snapshot, never affects determinism.
    retire_cursor: Key,
    /// Instances whose process-level variables changed since the last
    /// [`drain_dirty_vars`](Engine::drain_dirty_vars) (i.e. since the last
    /// snapshot checkpoint). Only populated when [`track_dirty_vars`] is set.
    dirty_vars: BTreeSet<Key>,
    /// Instances evicted (terminal) since the last checkpoint, whose durable
    /// variable rows must be deleted from the store. Only populated when
    /// [`track_dirty_vars`] is set.
    forgotten_vars: BTreeSet<Key>,
    /// Sub-process scopes torn down (by a scoped terminate end or an interrupting
    /// boundary) during the command currently draining. A scoped teardown removes
    /// every descendant token but deliberately leaves the enclosing sub-process
    /// token active until the post-drain [`complete_drained_subprocesses`](Self::complete_drained_subprocesses)
    /// sweep completes it — so a sibling branch's `Step::Activate` still queued in
    /// the *same* drain would otherwise pass [`step_targets_dead_scope`](Self::step_targets_dead_scope)'s
    /// "scope still active" check and recreate a token inside the dead scope,
    /// which then keeps the parent from ever draining (a wedge). Recording the
    /// scope here lets the guard reject those queued activations. NOT journaled:
    /// the guard runs only during live command processing (recovery replays the
    /// emitted events, never re-runs the guard), and the whole window lives inside
    /// one command's drain — so it is cleared at the top of every
    /// [`plan_command_at`](Self::plan_command_at) and never affects determinism.
    torn_down_scopes: BTreeSet<Key>,
    /// Event payloads (message / signal variables) for an event sub-process
    /// whose start event carries output mappings, keyed by `(instance_key,
    /// host_scope_key, esp_element_id)` (#1555, Zeebe parity): Zeebe creates
    /// such a payload LOCAL to the start event instance — only the mapped
    /// targets propagate. This in-drain scratch only bridges correlation to
    /// the container activation queued in the SAME drain, which journals the
    /// payload as [`Event::EventSubProcessPayloadHeld`] against the concrete
    /// container instance (durable from then on). Cleared per command, like
    /// [`torn_down_scopes`](Self::torn_down_scopes).
    esp_start_payloads: BTreeMap<(Key, Key, String), BTreeMap<String, Value>>,
    /// Event payloads (message / signal variables) of a boundary event that
    /// just fired, keyed by `(instance_key, flow_scope_key,
    /// boundary_element_id)` (#1535, Zeebe parity): Zeebe creates the payload
    /// LOCAL to the boundary event instance, then propagates it (or only its
    /// output-mapped targets). The boundary's activation is queued in the SAME
    /// drain as the correlation, so this in-drain scratch bridges the two;
    /// cleared per command like [`esp_start_payloads`](Self::esp_start_payloads).
    ///
    /// The value is a FIFO **queue**, not a single payload: one broadcast can
    /// reach several instances of the same activity in one flow scope (e.g. a
    /// signal caught by the same boundary on two concurrent multi-instance
    /// hosts sharing a scope). Each queued boundary activation pops exactly one
    /// payload, so every host gets its own copy — a single overwritten entry
    /// would hand the whole payload to the first activation and leave the rest
    /// reading a missing (or, for output-mapped boundaries, stale) payload.
    boundary_payloads: BTreeMap<(Key, Key, String), VecDeque<BTreeMap<String, Value>>>,
    /// A fired gateway-owned subscription's payload (#2047 review), keyed by
    /// `(instance, gateway element instance)`, staged by `merge_event_payload`
    /// and consumed by `trigger_event_gateway` later in the same drain, which
    /// records it on `EventGatewayTriggered`.
    gateway_trigger_payloads: BTreeMap<(Key, Key), BTreeMap<String, Value>>,
    /// The last Raft applied-entry record (#1405): `(raft log index, opaque
    /// replication state)` of the most recent [`Event::RaftEntryApplied`] this
    /// engine journaled or replayed. It is written in the SAME atomic journal
    /// frame as the entry's events, so after a crash it names exactly the last
    /// Raft entry whose effects are durable. A Raft state machine bootstrapping
    /// without a snapshot seeds `last_applied` from it so journaled entries are
    /// never re-applied. `None` on a non-replicated engine.
    raft_applied: Option<(u64, String)>,
    /// Due timers of the current `TriggerTimers` batch not yet fired (#1712).
    /// The fixpoint loop pops one at quiescence and drains it to completion
    /// before the next, mirroring Zeebe's one-TRIGGER-command-per-timer
    /// processing. Per-command scratch: cleared by every `plan_command_at`.
    pending_timer_fires: VecDeque<PendingTimerFire>,
    /// Instances whose due timers the NEXT `TriggerTimers` skips (they stay
    /// armed for a later tick). Set by a host that cannot safely fire them
    /// yet — e.g. part of the instance's call-activity tree is unreadable in
    /// off-heap storage — so one impaired instance never blocks the tick for
    /// every other instance (#2104, Zeebe-style failure isolation). Consumed
    /// (taken) by that `TriggerTimers`; never persisted.
    timer_holds: BTreeSet<Key>,
    /// Log index from which the fixpoint loop still has to look for freshly
    /// opened message subscriptions that may correlate a **buffered** message
    /// (#1874). Per-command scratch: reset by every `plan_command_at`.
    buffer_scan_from: usize,
    /// Message-start locks (#2137) released on this partition during the
    /// current drain, whose next deferred start runs on the next quiescent
    /// pass. Per-command scratch.
    pending_lock_releases: Vec<(String, String)>,
    /// Still-open persistent subscriptions that took a buffered message and
    /// may take the next one (#1874). Per-command scratch.
    buffer_requeue: VecDeque<Key>,
    /// Resume cursor into the `buffered_by_correlation` index, shared by
    /// every subscription of one instance on one (name, correlation key)
    /// (#1874): the last index entry proven ineligible for that instance
    /// (expired, or already correlated to it). Ineligibility is permanent
    /// within a command, so each candidate is visited at most once per
    /// (instance, name, key) — k catches over M matching messages cost
    /// O(k + M), never O(k*M). Per-command scratch; reset whenever a
    /// message is buffered.
    pub(crate) buffer_candidates: BTreeMap<(Key, String, String), (u64, Key)>,
    /// The ack an ack-paced `CorrelateMessageSubscription` owes the message
    /// partition (#1874), emitted once the command has fully drained so
    /// `accepted` reflects whether the scope survived the delivery. Per-command
    /// scratch.
    pending_correlation_ack: Option<PendingCorrelationAck>,
    /// Whether a buffered message may be delivered to a subscription whose
    /// instance lives on ANOTHER partition (ack-paced, #1949). `true` for a
    /// standalone engine. A replicated host sets it per command from the
    /// replicated envelope (decided by the proposing leader), so every replica
    /// applies the same choice: `false` keeps the pre-#1949 local-only
    /// behaviour while any member of the group cannot apply ack-paced
    /// delivery (rolling upgrade). Not snapshotted: re-set before each apply.
    remote_buffered_delivery: bool,
    /// Set when this apply's envelope turned remote buffered delivery ON for
    /// the first time (#1949): the next command seeds a backlog scan of every
    /// open remote subscription that opened while the gate was closed.
    /// Per-command scratch, consumed by `plan_command_at`.
    remote_backlog_scan_pending: bool,
    /// The CURRENT replicated envelope's remote-buffered-delivery bit (#1949),
    /// as last passed to [`Engine::set_remote_buffered_delivery`]. Drives the
    /// one-time [`Event::RemoteBufferedDeliveryActivated`] record.
    remote_buffered_delivery_envelope: bool,
    /// The CURRENT replicated envelope's `event-gateway-runtime-v1` bit
    /// (#2004), as last passed to [`Engine::set_event_gateway_runtime`].
    /// `true` for a standalone engine (every member is this build); a Raft
    /// host sets it from every entry, `false` while any member lacks the
    /// capability. Drives the one-time [`Event::EventGatewayRuntimeActivated`]
    /// latch; the RUNTIME decision reads only the durable latch.
    event_gateway_runtime_envelope: bool,
    /// The CURRENT replicated envelope's `message-correlation-ack-v2` bit
    /// (#2037), as last passed to [`Engine::set_message_correlation_ack_v2`].
    /// Drives the one-time [`Event::MessageCorrelationAckV2Activated`]
    /// record; the v2 ack output itself is gated on the durable latch only.
    message_correlation_ack_v2_envelope: bool,
    /// Start of the log window the drain sweeps (`complete_drained_subprocesses`,
    /// `complete_finished_instances`) derive their touched-instance set from.
    /// `0` for a whole command; advanced to the fire point each time the
    /// fixpoint loop fires the next timer of a batch (#1712), because every
    /// instance touched before that point already swept to a fixpoint at
    /// quiescence, and any later state change to it emits an event carrying
    /// its key into the new window. Keeps an N-timer batch linear instead of
    /// rescanning the growing prefix after every fire. Per-command scratch.
    sweep_from: usize,
}

/// One due timer awaiting its fire in a `TriggerTimers` batch (#1712).
#[derive(Clone, Copy, Debug)]
enum PendingTimerFire {
    /// An in-instance timer (catch, boundary, event sub-process start).
    Timer(Key),
    /// A process-level start timer.
    Start(Key),
}

/// A `zeebe:ioMapping` source expression that failed to evaluate. Carries a
/// human-readable `reason` for the `IO_MAPPING_ERROR` incident the caller raises
/// (#939); the `reason` text embeds the failing mapping's `source` expression and
/// `target`. Discrimination of an *expected* body-level per-child-binding failure
/// (`loopCounter` / the configured `inputElement`, absent at the body level) from
/// a *genuine* failure is done inside [`Engine::eval_io_mappings_tolerating`] by
/// re-checking the mapping's referenced variables — not by the caller reading a
/// field off this struct (#946).
pub(crate) struct IoMappingFailure {
    pub(crate) reason: String,
}

/// The instance-derived context copied off an [`AgentInstance`](crate::agent::AgentInstance)
/// when materialising a batch of AgentHistory turns, so the borrow is released
/// before keys are minted / events emitted.
struct AgentHistoryBase {
    instance_key: Key,
    element_instance_key: Key,
    process_instance_key: Key,
    root_process_instance_key: Key,
    bpmn_process_id: String,
    process_definition_key: Key,
    tenant_id: String,
}

/// The decision an ad-hoc container makes after a tool's output mappings are
/// applied, driven by its `<completionCondition>` (ADR 0023 seam 4). Returned by
/// [`Engine::adhoc_completion_after_tool`] so the leaf path
/// (`complete_adhoc_tool`) and the mid-chain hand-off (`continue_adhoc_inner_flow`)
/// share one canonical completion decision.
enum AdHocPostTool {
    /// The completion condition triggered — finish the container now. `cancel`
    /// mirrors `cancelRemainingInstances`: `true` cancels any still-active tools,
    /// `false` completes only because none remain.
    Complete { cancel: bool },
    /// `cancelRemainingInstances=false` with other children still active — latch
    /// the fulfilment (emitting `fulfilled_event` the first time) and park so the
    /// container completes as its children drain, without a new agent turn or any
    /// further activation.
    Defer { fulfilled_event: Option<Box<Event>> },
    /// The completion condition did not trigger — continue normally.
    Continue,
}

/// A unit of internal work in the processing loop — one transition of the BPMN
/// element lifecycle.
enum Step {
    /// Fire the **interrupting** event sub-process `esp_element_id` hosted by
    /// scope `scope` (`0` = the process root) — queued by an escalation throw
    /// caught by an interrupting escalation event sub-process (#1555), so the
    /// interrupt runs once the throw's own completion is applied. Handled in
    /// the drain loop (it needs the queue to purge host-scope work).
    TriggerEventSubProcess {
        instance_key: Key,
        scope: Key,
        esp_element_id: String,
    },
    /// Run an element through `ACTIVATING -> ACTIVATED` (and decide what comes
    /// next based on its kind).
    Activate {
        instance_key: Key,
        element_id: String,
        /// The enclosing sub-process element instance this activation runs in,
        /// or `0` for the process-level (root) scope.
        scope: Key,
        /// The sequence flow this token arrived over, or `None` when the
        /// activation did not come over a flow (a start event, a boundary event,
        /// a link catch, a modification, ...). A parallel join counts arrivals
        /// per flow (#1233). Build flow activations with
        /// [`Engine::take_flow`], never by hand.
        via: Option<IncomingFlow>,
    },
    /// Activate the catch an event-based gateway's trigger selected (#2004,
    /// Zeebe `BpmnEventSubscriptionBehavior.activateTriggeredEvent`), directly
    /// (no sequence flow) under the key journaled on
    /// [`Event::EventGatewayTriggered`]. The catch finds its trigger recorded
    /// and completes instead of subscribing again.
    ActivateTriggeredCatch {
        instance_key: Key,
        element_id: ElementId,
        scope: Key,
        element_instance_key: Key,
    },
    /// LEGACY (#1676, before the `event-gateway-runtime-v1` latch, #2004):
    /// activate a catch an event-based gateway armed by taking its outgoing
    /// flow, tagged with the gateway element instance (`race`) on
    /// [`Event::ElementActivating`], so the race winner withdraws exactly the
    /// siblings armed by the SAME gateway activation. Built only by
    /// [`Engine::take_completion_flows`] from a [`Step::Activate`].
    ActivateLegacyRaceMember {
        instance_key: Key,
        element_id: ElementId,
        scope: Key,
        via: Option<IncomingFlow>,
        race: Key,
    },
    /// Re-run ONLY the catch walk of an [`ErrorEndEvent`](ElementKind::ErrorEndEvent)
    /// parked by an `UNHANDLED_ERROR` incident (#1592). The element already
    /// rests in COMPLETING with its output mappings applied and its end
    /// listeners finished, so resolving the incident must not re-drive
    /// `Complete` (which would re-apply outputs and re-fire listeners).
    RetryErrorEndThrow {
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
    },
    /// Run an already-activated element through `COMPLETING -> COMPLETED` and take
    /// its outgoing sequence flows.
    Complete {
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
    },
    /// Complete an ad-hoc call-activity tool child once its spawned child process
    /// finished (issue #1159). Carries the tool's output projection ALREADY
    /// evaluated once (in `complete_adhoc_call_activity_tool`) against the child
    /// process's produced variables, so the shared `complete_adhoc_tool` leaf
    /// applies it verbatim instead of re-evaluating it against the seeded tool
    /// scope — which would double-apply chained mappings (`status -> intermediate`
    /// then `intermediate -> toolCallResult`) and break `eval_io_mappings_in`'s
    /// single-pass semantics. The bridge's seed events are applied before this
    /// step runs, so the container's `outputElement` still sees the real result.
    CompleteAdHocCallActivityTool {
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
        container_key: Key,
        inner_key: Key,
        output_updates: BTreeMap<String, Value>,
    },
    /// Create a fresh job for an already-active service-task element instance.
    /// Used to retry a parked service task when its incident is resolved (the
    /// element instance stays active throughout; only a new job is minted).
    CreateJob {
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
    },
    /// Re-mint ONLY the agent job of an ad-hoc container whose agent-job
    /// `type` / `retries` expression raised an incident
    /// ([`state::IoMappingRedrive::AdHocAgentJob`], #1398 review): the
    /// container's collected results and ad-hoc state are preserved.
    MintAdHocAgentJob {
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
    },
    /// Restart an element's `event_type` execution-listener chain at listener
    /// 0 after its incident was resolved
    /// ([`state::IoMappingRedrive::ExecutionListenerJob`], #1406). An `end`
    /// chain re-projects the element's output mappings first (Zeebe re-runs
    /// the completing step); a multi-instance body's `start` chain just
    /// re-mints listener 0. See [`Engine::restart_listener_chain_step`].
    RestartExecutionListenerChain {
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
        event_type: crate::model::ListenerEventType,
        scope: Key,
    },
    /// Re-mint the listener job of a user task's task-listener chain whose
    /// `type` / `retries` expression raised an incident (#1398).
    MintTaskListenerJob {
        instance_key: Key,
        element_instance_key: Key,
        user_task_key: Key,
        event_type: crate::model::TaskListenerEventType,
        index: usize,
    },
    /// Re-run only the activation body (not input mappings / start listeners)
    /// of an already-active element whose activation-time expression raised an
    /// `ExpressionEvaluation` incident: a message intermediate catch whose
    /// correlation key or name failed (re-opens its subscription), or a job
    /// worker whose job type/retries failed (#1390, creates its job). The
    /// element instance stays active throughout, so its
    /// `ElementActivating`/`ElementActivated` are not re-emitted — only the
    /// behaviour is re-derived once the referenced variables are corrected.
    RerunActivationBody {
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
        /// `true` when the element is still in `ACTIVATING` (the incident was
        /// raised before `ElementActivated`, [`state::IoMappingRedrive::ActivationPending`]):
        /// a successful re-run then emits `ElementActivated` first.
        pending: bool,
    },
    /// Re-run the activation body of an already-active element whose input
    /// `zeebe:ioMapping` raised an `IoMapping` incident (#939). The element
    /// instance is already ACTIVATED (its `ElementActivating`/`ElementActivated`
    /// were emitted on the first pass and are not re-emitted); this re-applies the
    /// (now-fixed) input mappings and re-enacts the element's behaviour, exactly
    /// as the first activation would have had the mappings evaluated cleanly.
    RetryActivation {
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
        /// `true` when the element is still in `ACTIVATING` (the incident was
        /// raised before `ElementActivated`, [`state::IoMappingRedrive::ActivationPending`]):
        /// a successful re-run then emits `ElementActivated` first.
        pending: bool,
    },
    /// Resume arming a host's boundary events at the one whose timer expression
    /// failed while the host was activating
    /// ([`state::IoMappingRedrive::BoundaryTimer`], #1398 review): that boundary
    /// and every sibling after it in the deterministic arming order are armed;
    /// the host's job and the siblings armed before it stayed live, so a full
    /// activation re-drive would duplicate them. Expressions re-evaluate against
    /// the host's flow-scope view.
    RetryBoundaryTimer {
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
        /// Id of the boundary event whose timer is re-armed.
        boundary_element_id: String,
        /// Scope the boundary expression evaluates against (the host's flow
        /// scope — the same view the failed arming used).
        base: Key,
    },
    /// Retry ONLY the re-arm of a fired repeating timer cycle whose FEEL
    /// expression failed ([`state::IoMappingRedrive::TimerCycleRearm`], #1596
    /// review), resuming its partially consumed repetition count from the
    /// fired timer's due time — never the host's activation, which would reset
    /// a bounded cycle to its full count.
    RetryTimerCycleRearm {
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
        kind: state::TimerKind,
        previous_due_at: u64,
        remaining: Option<u32>,
    },
    /// Re-drive the completion of an already-activated multi-instance child
    /// whose `outputElement` / the body's `completionCondition` raised
    /// ([`state::IoMappingRedrive::MiChildCompletion`], #1398 review).
    /// `output_overlay` carries the preserved, already-projected outputs of a
    /// call-activity child so the retry collects its real result instead of
    /// re-deriving (and losing) it.
    RetryMiChildCompletion {
        instance_key: Key,
        element_id: String,
        body_key: Key,
        child_key: Key,
        output_overlay: Option<BTreeMap<String, Value>>,
    },
    /// Run the activation body of an element a process-instance modification
    /// already activated and seeded with element-local variables (Zeebe sets a
    /// modification's element-scoped variables BEFORE the element activates).
    /// Queued in instruction order; the body's input mappings, FEEL attributes
    /// and start listeners evaluate against the element's own (seeded) scope.
    ResumeSeededActivation {
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
    },
    /// A process-instance modification's activation of a join (parallel /
    /// inclusive gateway with several incoming flows) carrying element-local
    /// variables. Queued in instruction order — so it runs after the command's
    /// terminations, like every other modification activation — and handled by
    /// [`Engine::activate_seeded_join`], which seeds the join instance the
    /// activation will take over BEFORE the guarded activation evaluates and
    /// completes it.
    ActivateSeededJoin {
        instance_key: Key,
        element_id: String,
        scope: Key,
        locals: Vec<BTreeMap<String, Value>>,
    },
    /// Activate one child of a multi-instance body: instantiate `element_id`
    /// again in the body's scope with the `index`-th item's local bindings. The
    /// item and bindings are read from the body's runtime state.
    ActivateMiChild {
        instance_key: Key,
        element_id: String,
        body_key: Key,
        index: usize,
    },
    /// A parallel multi-instance body's child-activation batch (Zeebe's
    /// `ProcessInstanceBatch ACTIVATE` follow-up command, written by
    /// `BpmnStateTransitionBehavior.activateChildInstancesInBatches`). Running it
    /// queues the first [`Step::ActivateMiChild`]; the hop puts the inner
    /// instances behind every activation already queued when the body activated
    /// (#2108).
    ActivateMiBatch {
        instance_key: Key,
        element_id: String,
        body_key: Key,
    },
    /// Complete a multi-instance body: aggregate the collected output, cancel any
    /// children still running (an early completion-condition fire), write the
    /// output collection, and take the activity's outgoing flow.
    CompleteMiBody { instance_key: Key, body_key: Key },
    /// Activate one ad-hoc "tool" child: instantiate `element_id` inside the
    /// container's scope, seeded with the agent's `variables`, and mark it active
    /// in the container. Created for each activate-element instruction an ad-hoc
    /// agent job returns (ADR 0023 seam 2).
    ActivateAdHocTool {
        instance_key: Key,
        container_key: Key,
        element_id: String,
        variables: BTreeMap<String, Value>,
    },
    /// Complete an ad-hoc container: write its aggregated `outputCollection`,
    /// (when `cancel`) cancel any tool children still running, drop its runtime
    /// state and take the container's outgoing flow. Driven by the agent
    /// signalling completion / cancellation, or by the loop draining with no
    /// further tools requested.
    CompleteAdHoc {
        instance_key: Key,
        container_key: Key,
        cancel: bool,
    },
    /// Advance an element's execution-listener chain after one listener job
    /// completed (ADR 0037): create the next listener job, or — when the chain
    /// is drained — run the deferred lifecycle transition (a `Start` chain runs
    /// the element's normal activation behaviour; an `End` chain emits
    /// `ElementCompleted` and takes the outgoing flows).
    AdvanceListener {
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
        event_type: crate::model::ListenerEventType,
        /// The 0-based index of the listener that just completed.
        index: usize,
        /// The element's enclosing flow scope.
        scope: Key,
    },
    /// Advance a user task's task-listener chain after a listener job completed
    /// (ADR 0037 §6): mint the next listener's job, or — when the chain drains —
    /// commit the deferred transition (assign/update/complete/create/cancel).
    AdvanceTaskListener {
        user_task_key: Key,
        event_type: crate::model::TaskListenerEventType,
        /// The 0-based index (within this event type's listener list) of the
        /// listener that just completed.
        index: usize,
    },
    /// Complete a call-activity token once its spawned child process instance
    /// has finished. The parent's call-activity element instance parked in
    /// ACTIVATED while the child ran; this projects the child's final variables
    /// through the call activity's output mappings, completes the element and
    /// takes its outgoing flow. `child_variables` is captured at the moment the
    /// child completes (before the terminal instance drops its variables).
    CompleteCallActivity {
        instance_key: Key,
        element_instance_key: Key,
        element_id: ElementId,
        child_variables: BTreeMap<String, Value>,
    },
    /// Re-drive a multi-instance **child**'s activation after its input-mapping
    /// incident is resolved (#946): re-apply the child's inputs against its
    /// already-bound `inputElement`/`loopCounter` scope and re-enact its
    /// behaviour, for the same already-activated child instance (its activation
    /// events are not re-emitted). See [`Engine::retry_mi_child_activation`].
    RetryMiChildActivation {
        instance_key: Key,
        element_id: ElementId,
        body_key: Key,
        child_key: Key,
        index: usize,
        /// `false` when the incident was raised *after* the child's input
        /// mappings succeeded (a job-property failure,
        /// [`state::IoMappingRedrive::MiChildBehaviour`]): only the behaviour is
        /// re-run, so non-idempotent inputs are not applied twice.
        reapply_inputs: bool,
    },
    /// Re-drive a multi-instance **body**'s activation (fan-out) after its body
    /// input-mapping incident is resolved (#946): re-apply the body input
    /// mappings, re-evaluate the input collection and spawn the children, for the
    /// same already-activated body (its activation/scope events are not
    /// re-emitted). See [`Engine::run_mi_body_activation`].
    RetryMiBodyActivation {
        instance_key: Key,
        element_id: ElementId,
        body_key: Key,
        scope: Key,
    },
    /// Re-drive a call activity's child-process **spawn** after its input-mapping
    /// incident is resolved (#946): re-attempt seeding and creating the child
    /// process for the already-activated call activity (its boundary events were
    /// armed on the first pass and are not re-armed). `preserved_seed` carries the
    /// ad-hoc call-activity *tool*'s single-pass input projection captured on the
    /// failed first spawn (#1176) so the respawn reuses it verbatim rather than
    /// re-projecting the tool's (possibly chained) input mappings against the
    /// already-mutated child scope; `None` for a mainstream call activity (whose
    /// seed re-derives idempotently from its still-stable element scope) and for
    /// legacy journals predating #1176.
    RetryCallActivitySpawn {
        instance_key: Key,
        element_instance_key: Key,
        element_id: ElementId,
        preserved_seed: Option<BTreeMap<String, Value>>,
    },
    /// Activate the child `PROCESS` a call activity spawned (#2107). Zeebe's
    /// `CallActivityProcessor.finalizeActivation` creates the child instance via
    /// `BpmnStateTransitionBehavior.createChildProcessInstance`, which appends
    /// the child's `ACTIVATE_ELEMENT` as a **follow-up command**: it takes its
    /// FIFO turn behind every activation already queued (e.g. the sibling
    /// branches of the fork that activated the call activity). This step
    /// journals the [`Event::ProcessInstanceCreated`] under the child key the
    /// spawn minted (and journaled in its inline [`Event::CalledProcessSeeded`],
    /// #2114) and queues the child's start event. Dropped by the terminal-scope
    /// guard if the call activity was torn down before its turn; the key is
    /// already journaled, so live and replayed allocators agree.
    ActivateCalledProcess {
        instance_key: Key,
        call_element_instance_key: Key,
        child_instance_key: Key,
        process_id: String,
        variables: BTreeMap<String, Value>,
        process_definition_key: Key,
        version: i32,
        start_event: ElementId,
    },
}

/// Maximum depth of the call-activity parent-child chain before a spawning call
/// activity parks on an incident instead of recursing further. Guards against
/// self / mutually-recursive callees that never terminate.
const MAX_CALL_ACTIVITY_DEPTH: usize = 1000;

/// `reason` of a resident off-heap orphan's `VariablesLost` incident (#1384).
const RESIDENT_ORPHAN_REASON: &str = "variables lost: spill row missing";
/// `reason` of a cold off-heap orphan's `VariablesLost` incident (#1481).
const COLD_ORPHAN_REASON: &str = "variables lost: cold instance row missing from the spill \
                                  store; the whole instance is unrecoverable";

/// An entity owned by a single process instance, identified by `instance_key`.
/// Lets [`drain_owned`] lift every record an instance owns out of a hot-state map
/// in one generic pass during cold-spill snapshotting.
trait OwnedByInstance {
    fn instance_key(&self) -> Key;
}

impl OwnedByInstance for state::Timer {
    fn instance_key(&self) -> Key {
        // #1482: test-only op-count instrumentation for the streaming
        // decomposition guard below — the concrete accessor a per-instance
        // rescan regression would drive N times per entity. Gated on
        // `feature = "serde"` to match the `decompose_scaling` module it
        // counts for, so `cargo check --tests` without serde still compiles.
        #[cfg(all(test, feature = "serde"))]
        decompose_scaling::TIMER_OWNER_READS.with(|r| r.set(r.get() + 1));
        self.instance_key
    }
}
impl OwnedByInstance for state::MessageSubscription {
    fn instance_key(&self) -> Key {
        self.instance_key
    }
}
impl OwnedByInstance for state::SignalSubscription {
    fn instance_key(&self) -> Key {
        self.instance_key
    }
}
impl OwnedByInstance for state::ConditionalSubscription {
    fn instance_key(&self) -> Key {
        self.instance_key
    }
}
impl OwnedByInstance for state::UserTask {
    fn instance_key(&self) -> Key {
        self.instance_key
    }
}
impl OwnedByInstance for state::Incident {
    fn instance_key(&self) -> Key {
        self.instance_key
    }
}

/// The dense, index-based view of a process graph the pure join guard
/// ([`join_guard`]) decides over: the impure *collector* half of the guard.
///
/// Nodes are the process's elements in id order. `succ[n]` holds, for element
/// `n`, its outgoing sequence flows (each with its own flow index into
/// `taken`) and an edge to every boundary event attached to it; a link throw
/// has instead only edges to its same-named catches in the same scope
/// ([`join_guard::NO_FLOW`] for both non-flow edges). `taken[f]` is the number
/// of tokens waiting on flow `f` into the join (`0` for every other flow).
struct JoinGraph<'a> {
    ids: Vec<&'a str>,
    succ: Vec<Vec<(usize, usize)>>,
    taken: Vec<u32>,
    join: usize,
}

impl<'a> JoinGraph<'a> {
    /// The view of `process` for a guard at `join` with `arrivals` counted;
    /// `None` when `join` is not an element of `process`.
    fn collect(
        process: &'a crate::model::ProcessDefinition,
        join: &str,
        arrivals: &state::FlowArrivals,
    ) -> Option<Self> {
        let ids: Vec<&'a str> = process.elements.keys().map(String::as_str).collect();
        let index_of = |id: &str| ids.binary_search(&id).ok();
        let join_index = index_of(join)?;
        let mut succ: Vec<Vec<(usize, usize)>> = vec![Vec::new(); ids.len()];
        let mut taken = Vec::new();
        let mut catches: Vec<(&str, Option<&str>, usize)> = Vec::new();
        for (node, element) in process.elements.values().enumerate() {
            if let ElementKind::LinkIntermediateCatchEvent { link_name } = &element.kind {
                catches.push((link_name.as_str(), element.parent.as_deref(), node));
            }
            if let Some(host) = element.kind.attached_to().and_then(index_of) {
                succ[host].push((node, join_guard::NO_FLOW));
            }
        }
        for (node, element) in process.elements.values().enumerate() {
            if let ElementKind::LinkIntermediateThrowEvent { link_name } = &element.kind {
                // A link throw hands its token to its catches only: no flows,
                // no boundary events.
                succ[node] = catches
                    .iter()
                    .filter(|(name, parent, _)| {
                        *name == link_name.as_str() && *parent == element.parent.as_deref()
                    })
                    .map(|(_, _, catch)| (*catch, join_guard::NO_FLOW))
                    .collect();
                continue;
            }
            let mut flows = Vec::with_capacity(element.outgoing.len());
            for (index, flow) in element.outgoing.iter().enumerate() {
                let Some(target) = index_of(&flow.to) else {
                    continue;
                };
                let into_join = target == join_index;
                let arrived = if into_join {
                    process
                        .incoming_flow(&element.id, index)
                        .map_or(0, |(_, incoming)| arrivals.count(&incoming))
                } else {
                    0
                };
                flows.push((target, taken.len()));
                taken.push(join_bookkeeping::flow_tokens(into_join, arrived));
            }
            // Flows first, then boundary edges (order is irrelevant to the
            // decision).
            flows.append(&mut succ[node]);
            succ[node] = flows;
        }
        Some(Self {
            ids,
            succ,
            taken,
            join: join_index,
        })
    }

    /// The node index of element `id`, if it is one.
    fn index_of(&self, id: &str) -> Option<usize> {
        self.ids.binary_search(&id).ok()
    }
}

/// The sorted set of root variable names a conditional event's FEEL `condition`
/// references, used both to record the subscription's dependencies and to decide
/// which variable changes re-evaluate it. Sorted for a deterministic event body.
fn sorted_referenced_vars(condition: &str) -> Vec<String> {
    // `referenced_variables` is a BTreeSet (#1662): already sorted.
    crate::feel::referenced_variables(condition)
        .into_iter()
        .collect()
}

/// The postfix Zeebe appends to an ad-hoc sub-process id to form its
/// `AD_HOC_SUB_PROCESS_INNER_INSTANCE` element id
/// (`ZeebeConstants.AD_HOC_SUB_PROCESS_INNER_INSTANCE_ID_POSTFIX`). Kept as the
/// single source of truth so the engine (which mints inner instances) and the
/// read model (which stamps their element type) agree.
pub const ADHOC_INNER_INSTANCE_ID_POSTFIX: &str = "#innerInstance";

/// The element id of the `AD_HOC_SUB_PROCESS_INNER_INSTANCE` that nests the tools
/// of the ad-hoc container `container_element_id`.
pub fn adhoc_inner_instance_id(container_element_id: &str) -> String {
    format!("{container_element_id}{ADHOC_INNER_INSTANCE_ID_POSTFIX}")
}

/// Removes from `map` every entity owned by `instance_key`, returning them. Used
/// to lift an instance's timers/subscriptions/user-tasks/incidents out of hot
/// state when snapshotting it for cold spill.
fn drain_owned<V: OwnedByInstance>(map: &mut BTreeMap<Key, V>, instance_key: Key) -> Vec<V> {
    let owned: Vec<Key> = map
        .iter()
        .filter(|(_, v)| v.instance_key() == instance_key)
        .map(|(k, _)| *k)
        .collect();
    owned.into_iter().filter_map(|k| map.remove(&k)).collect()
}

/// Removes from `map` every entity owned by an instance in `owners`, grouped by
/// owning instance, in a single pass over `map`. Entities whose owner is not in
/// `owners` stay in `map`. The linear-time counterpart of calling
/// [`drain_owned`] once per instance (which is quadratic over a backlog).
#[cfg(feature = "serde")]
fn group_owned<V: OwnedByInstance>(
    map: &mut BTreeMap<Key, V>,
    owners: &BTreeSet<Key>,
) -> BTreeMap<Key, Vec<V>> {
    let mut grouped: BTreeMap<Key, Vec<V>> = BTreeMap::new();
    let owned: Vec<Key> = map
        .iter()
        .filter(|(_, v)| owners.contains(&v.instance_key()))
        .map(|(k, _)| *k)
        .collect();
    for k in owned {
        if let Some(v) = map.remove(&k) {
            grouped.entry(v.instance_key()).or_default().push(v);
        }
    }
    grouped
}

/// #1482: `group_owned` (the per-map step of `decompose_state_for_streaming`)
/// must be linear in the map size — each entity's owner is read a constant
/// number of times, independent of how many owners there are. A per-instance
/// rescan (`drain_owned` in a loop) reads every owner N times, i.e. N×M work.
/// Deterministic op-count guard instead of a wall-clock timing test.
#[cfg(all(test, feature = "serde"))]
mod group_owned_scaling {
    use std::cell::Cell;
    use std::collections::{BTreeMap, BTreeSet};

    use super::{group_owned, Key, OwnedByInstance};

    thread_local! { static READS: Cell<usize> = const { Cell::new(0) }; }

    struct Probe(Key);
    impl OwnedByInstance for Probe {
        fn instance_key(&self) -> Key {
            READS.with(|r| r.set(r.get() + 1));
            self.0
        }
    }

    fn reads_for(n: u64) -> usize {
        let mut map: BTreeMap<Key, Probe> = (0..n).map(|i| (1_000_000 + i, Probe(i))).collect();
        let owners: BTreeSet<Key> = (0..n).collect();
        READS.with(|r| r.set(0));
        let grouped = group_owned(&mut map, &owners);
        assert!(map.is_empty());
        assert_eq!(grouped.len() as u64, n);
        assert!(grouped.iter().all(|(k, v)| v.len() == 1 && v[0].0 == *k));
        READS.with(Cell::get)
    }

    #[test]
    fn group_owned_reads_each_owner_a_constant_number_of_times() {
        let small = reads_for(500);
        let large = reads_for(4_000);
        assert!(
            small <= 2 * 500,
            "owner reads per entity must be O(1): {small}"
        );
        assert!(
            large <= 2 * 4_000,
            "owner reads per entity must be O(1): {large}"
        );
        // 8x the backlog must cost ~8x the work, never ~64x.
        assert!(
            large <= 8 * small,
            "group_owned scaled super-linearly: {small} -> {large}"
        );
    }
}

/// #1482: the same linear-scaling guarantee at the level a regression would
/// actually break it — [`Engine::decompose_state_for_streaming`] itself. The
/// `group_owned` guard above pins the helper, but a per-instance `drain_owned`
/// rescan restored in the decomposition loop would leave that guard green
/// while going quadratic here. This drives the real decomposition over a
/// hand-built backlog (N instances, one timer each) and counts owner reads
/// through the concrete `state::Timer` accessor (instrumented above, test-only).
#[cfg(all(test, feature = "serde"))]
mod decompose_scaling {
    use std::cell::Cell;
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use super::Engine;
    use crate::state::{
        ProcessInstance, ProcessInstanceState, State, Timer, TimerKind, TimerState,
    };

    thread_local! { pub(super) static TIMER_OWNER_READS: Cell<usize> = const { Cell::new(0) }; }

    fn backlog(n: u64) -> State {
        let mut state = State::default();
        for i in 0..n {
            let key = 1_000 + i;
            state.insert_instance(ProcessInstance {
                key,
                process_id: "probe".to_string(),
                process_definition_key: 0,
                state: ProcessInstanceState::Active,
                terminated_epoch: 0,
                suspended_at: None,
                created_at: 1_000,
                tags: Vec::new(),
                business_id: None,
                parent_process_instance_key: None,
                parent_element_instance_key: None,
                start_message_key: None,
                active: BTreeMap::new(),
                scopes: BTreeMap::new(),
                variables: Arc::new(BTreeMap::new()),
                join_counts: BTreeMap::new(),
                join_flow_arrivals: BTreeMap::new(),
                join_instances: BTreeMap::new(),
                parked_joins: Default::default(),
                activating: Default::default(),
                gateway_routes: BTreeMap::new(),
                races: BTreeMap::new(),
                last_root_completed: None,
                gateway_subscriptions: BTreeMap::new(),
                gateway_triggers: BTreeMap::new(),
                latched_activations: Default::default(),
                incidents: Vec::new(),
                variables_spilled: false,
                multi_instances: BTreeMap::new(),
                adhoc_instances: BTreeMap::new(),
                scope_parents: BTreeMap::new(),
                scope_variables: BTreeMap::new(),
                esp_held_payloads: BTreeMap::new(),
                compensable: Default::default(),
                compensation_waits: BTreeMap::new(),
                agent_instances: BTreeMap::new(),
                agent_history: BTreeMap::new(),
            });
            state.timers.insert(
                2_000_000 + i,
                Timer {
                    key: 2_000_000 + i,
                    instance_key: key,
                    element_instance_key: key,
                    element_id: "wait".to_string(),
                    due_at: 5_000,
                    state: TimerState::Created,
                    kind: TimerKind::IntermediateCatch,
                    repetitions: None,
                },
            );
        }
        state
    }

    fn timer_owner_reads_for(n: u64) -> usize {
        let state = backlog(n);
        TIMER_OWNER_READS.with(|r| r.set(0));
        let (control, instances) = Engine::decompose_state_for_streaming(state);
        assert_eq!(instances.len() as u64, n);
        assert!(control.instances.is_empty());
        assert!(control.timers.is_empty(), "every owned timer is lifted out");
        for snap in &instances {
            assert_eq!(snap.timers.len(), 1);
            assert_eq!(snap.timers[0].instance_key, snap.instance.key);
        }
        TIMER_OWNER_READS.with(Cell::get)
    }

    #[test]
    fn decompose_for_streaming_reads_each_timer_owner_a_constant_number_of_times() {
        let small = timer_owner_reads_for(500);
        let large = timer_owner_reads_for(4_000);
        assert!(
            small <= 2 * 500,
            "timer owner reads per entity must be O(1): {small}"
        );
        assert!(
            large <= 2 * 4_000,
            "timer owner reads per entity must be O(1): {large}"
        );
        // 8x the backlog must cost ~8x the work, never ~64x: a per-instance
        // rescan reads every timer once per instance, i.e. N×M.
        assert!(
            large <= 8 * small,
            "decompose_state_for_streaming scaled super-linearly: {small} -> {large}"
        );
    }
}

/// A process start event's deploy-time-resolved trigger.
enum ResolvedStart {
    Message {
        message_name: String,
        /// The start event's `io.camunda.tool:name` zeebe:property (#1499).
        tool_name: Option<String>,
        /// The start event's `io.camunda.tool:*` zeebe:properties subset.
        tool_properties: std::collections::BTreeMap<String, String>,
    },
    Timer {
        due_at: u64,
        interval_millis: u64,
        repeating: bool,
        /// A bounded `Rn/…` cycle's fire count (#1596).
        repetitions: Option<u32>,
    },
}

/// Whether a partition-0 delivery whose publication expires at the absolute
/// `deadline` (if the buffering partition fixed one) is too late at `now`
/// (#1943 review). Pure and total.
fn delivery_expired(deadline: Option<u64>, now: u64) -> bool {
    match deadline {
        Some(d) => d <= now,
        None => false,
    }
}

/// The deadline a partition-0 delivery record keeps: the buffering
/// partition's absolute `deadline` when the delivery carries one (never
/// extended past it), else `now + time_to_live`. Pure and total.
fn delivery_deadline(deadline: Option<u64>, now: u64, time_to_live: u64) -> u64 {
    let local = now.saturating_add(time_to_live);
    match deadline {
        Some(d) if d < local => d,
        _ => local,
    }
}

/// Marker that precedes the existing publication's key in the
/// [`EngineError::MessageAlreadyExists`] message. A host that receives the
/// rejection only as text (a replicated apply, a peer reply) reads the key back
/// with [`message_already_exists_key`], the one parser for this format.
const MESSAGE_KEY_MARKER: &str = " (message key ";

/// The existing publication's key carried by a rendered
/// [`EngineError::MessageAlreadyExists`] message (#1943), or `None` when
/// `message` is not one.
pub fn message_already_exists_key(message: &str) -> Option<Key> {
    let (_, rest) = message.rsplit_once(MESSAGE_KEY_MARKER)?;
    rest.strip_suffix(')')?.parse().ok()
}

/// Marker that precedes the existing publication's remaining time-to-live in
/// the [`EngineError::MessageAlreadyExists`] message (#1943 review).
const MESSAGE_REMAINING_TTL_MARKER: &str = ", remaining time to live ";

/// The existing publication's remaining time-to-live (ms) carried by a
/// rendered [`EngineError::MessageAlreadyExists`] message, or `None` when
/// `message` is not one (or was rendered by a build that did not carry it).
/// The one parser for this format.
pub fn message_already_exists_remaining_ttl(message: &str) -> Option<u64> {
    message_already_exists_key(message)?;
    let (head, _) = message.rsplit_once(MESSAGE_KEY_MARKER)?;
    let (_, rest) = head.rsplit_once(MESSAGE_REMAINING_TTL_MARKER)?;
    rest.strip_suffix("ms")?.parse().ok()
}

/// Marker that precedes the existing publication's absolute expiry in the
/// [`EngineError::MessageAlreadyExists`] message (#1943 review).
const MESSAGE_DEADLINE_MARKER: &str = ", expires at ";

/// The existing publication's absolute expiry (engine clock, ms) carried by a
/// rendered [`EngineError::MessageAlreadyExists`] message, or `None` when
/// `message` is not one (or was rendered by a build that did not carry it).
/// The one parser for this format.
pub fn message_already_exists_deadline(message: &str) -> Option<u64> {
    message_already_exists_remaining_ttl(message)?;
    let (head, _) = message.rsplit_once(MESSAGE_KEY_MARKER)?;
    let (head, _) = head.rsplit_once(MESSAGE_REMAINING_TTL_MARKER)?;
    let (_, rest) = head.rsplit_once(MESSAGE_DEADLINE_MARKER)?;
    rest.parse().ok()
}

/// Marker that heads a rendered [`EngineError::MessageRetryMismatch`]
/// message, so a host receiving it only as text (a replicated apply, a peer
/// reply) can tell it from a duplicate: see [`message_retry_mismatch_field`].
const MESSAGE_RETRY_MISMATCH_MARKER: &str = "message retry mismatch: ";

/// Separates the differing field from the rest of a rendered
/// [`EngineError::MessageRetryMismatch`] message.
const MESSAGE_RETRY_MISMATCH_FIELD: &str = " with a different ";

/// The differing field (`variables` / `timeToLive`) of a rendered
/// [`EngineError::MessageRetryMismatch`] message (#1943), or `None` when
/// `message` is not one. The one parser for that format.
pub fn message_retry_mismatch_field(message: &str) -> Option<&str> {
    let rest = message.strip_prefix(MESSAGE_RETRY_MISMATCH_MARKER)?;
    let (_, field) = rest.rsplit_once(MESSAGE_RETRY_MISMATCH_FIELD)?;
    Some(field)
}

/// Errors returned by [`Engine::apply_command`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EngineError {
    /// `CreateInstance` referenced a process id that was never deployed.
    ProcessNotFound { process_id: String },
    /// `CreateInstance` resolved to a process-definition version that is
    /// suspended (Camunda 8.11 definition suspension, #2177): no new instance
    /// can be created from it until it is resumed.
    ProcessDefinitionSuspended {
        process_id: String,
        process_definition_key: Key,
    },
    /// `EvaluateDecision` referenced a decision (by id or key) that was never
    /// deployed. `reference` describes it (`id 'x'` / `key 123`).
    DecisionNotFound { reference: String },
    /// `CreateClusterVariable` named a `(tenant, name)` that already exists
    /// (#1657). `tenant_id` `None` is the global scope.
    ClusterVariableAlreadyExists {
        tenant_id: Option<String>,
        name: String,
    },
    /// `UpdateClusterVariable` / `DeleteClusterVariable` named a
    /// `(tenant, name)` that does not exist (#1657).
    ClusterVariableNotFound {
        tenant_id: Option<String>,
        name: String,
    },
    /// `DeployProcess` was given a definition whose `start_event` is not among
    /// its elements.
    NoStartEvent { process_id: String },
    /// `DeployProcess` was given a process whose start event carries a FEEL
    /// expression (message name, timer) that fails to evaluate at deploy time
    /// (Zeebe `ProcessMessageStartEventMessageNameValidator` /
    /// `TimerCatchEventExpressionValidator`, #1398).
    StartEventExpressionInvalid {
        process_id: String,
        element_id: String,
        reason: String,
    },
    /// `DeployProcess`/`DeployResources` was given a structurally invalid
    /// process (e.g. a malformed event sub-process) that the builder or BPMN
    /// parser would have rejected; direct deploys run the same validation.
    InvalidProcessModel { process_id: String, reason: String },
    /// `CompleteJob` referenced a job key that does not exist.
    JobNotFound { job_key: Key },
    /// `CompleteJob`/`FailJob` referenced a job that is not in a state where it
    /// can be acted on (already completed, or failed with an incident raised).
    JobNotActive { job_key: Key },
    /// A leased lifecycle command omitted its token, or supplied a stale token (409).
    JobLeaseMismatch { job_key: Key },
    /// A requested job property is invalid for the current job (400).
    JobUpdateInvalid { job_key: Key, reason: String },
    /// CREATE cannot replace an agent already associated with the element (409).
    AgentInstanceAlreadyExists {
        element_instance_key: Key,
        agent_instance_key: Key,
    },
    /// Another element's activated job still owns the write claim (409).
    AgentInstanceActiveWriter {
        agent_instance_key: Key,
        element_instance_key: Key,
    },
    /// Invalid history shape, configuration, or request-level history patch (400).
    AgentHistoryInvalid { reason: String },
    /// `CompleteJob`/`FailJob` referenced a job that has never been activated. A
    /// job must be activated at least once before it can be completed or failed.
    JobNotActivated { job_key: Key },
    /// `CompleteJob` tried to assign a business id to a child (call-activity)
    /// process instance; only root instances accept one (409, INVALID_STATE).
    BusinessIdOnChildInstance { instance_key: Key },
    /// A command carried a business id outside the spec's `BusinessId` range
    /// (1..=[`BUSINESS_ID_MAX_CHARS`] characters) — 400. Enforced in the
    /// engine so every surface (REST, Falcon, wasm) shares one check.
    BusinessIdInvalid { chars: usize },
    /// `CompleteJob` tried to assign a business id differing from the one the
    /// instance already carries; assignment is single and irreversible (409).
    BusinessIdAlreadyAssigned { instance_key: Key },
    /// `CorrelateMessage` carried a `message_id` that is still buffered for the
    /// same message name and correlation key (#1874, Zeebe ALREADY_EXISTS, 409).
    /// `message_key` is the key the existing publication carries, so a host
    /// retrying a partially delivered publication can complete its delivery
    /// under the same identity (#1943).
    MessageAlreadyExists {
        message_name: String,
        correlation_key: String,
        message_id: String,
        message_key: Key,
        /// Milliseconds the existing publication has left at rejection time
        /// (#1943 review): a host resuming its delivery uses this, never the
        /// retry's own TTL, so the resumed delivery cannot outlive the original.
        remaining_ttl: u64,
        /// The existing publication's absolute expiry (engine clock, ms)
        /// (#1943 review): a host resuming its partition-0 delivery carries it
        /// on the delivery command, so a delayed delivery is still checked
        /// against the original window when it applies. `None` when unknown
        /// (a peer on an older build did not report it): the rendered message
        /// then omits the segment, so "unknown" never reads back as
        /// "expired at 0".
        deadline: Option<u64>,
    },
    /// `CorrelateMessage` retried a `message_id` that is still buffered for the
    /// same message name and correlation key, but with a different `field`
    /// (`variables`, `timeToLive` or `businessId`) than the original (#1943, 409). Unlike
    /// [`Self::MessageAlreadyExists`] it carries no key: the host must not
    /// resume the original's delivery with the changed publication.
    MessageRetryMismatch {
        message_name: String,
        correlation_key: String,
        message_id: String,
        field: String,
    },
    /// `ResolveIncident` referenced an incident key that does not exist.
    IncidentNotFound { incident_key: Key },
    /// `ResolveIncident` referenced a job-incident whose job still has no
    /// retries; the retries must be updated before it can be resolved.
    IncidentNotResolvable { incident_key: Key, reason: String },
    /// `SetVariables` referenced a scope key that is neither a process instance
    /// nor any active element instance.
    ScopeNotFound { scope_key: Key },
    /// `CancelInstance` referenced a process instance that does not exist or is
    /// no longer active (already completed or terminated).
    InstanceNotFound { instance_key: Key },
    /// A `SuspendInstance` / `ResumeInstance` referenced a process instance that
    /// exists but is in a state from which the requested transition is illegal
    /// (e.g. suspending/resuming an already terminal instance). Only the live
    /// `Active ⇄ Suspended` transitions are valid.
    InstanceTransitionInvalid {
        instance_key: Key,
        from: &'static str,
        to: &'static str,
    },
    /// A `ModifyInstance` activate instruction referenced an element id that is
    /// not part of the instance's process definition.
    ElementNotFound {
        instance_key: Key,
        element_id: String,
    },
    /// A `ModifyInstance` terminate instruction referenced a key that is not an
    /// active element instance of the target process instance.
    ElementInstanceNotFound {
        instance_key: Key,
        element_instance_key: Key,
    },
    /// `AssignUserTask`/`CompleteUserTask` referenced a user-task key that does
    /// not exist.
    UserTaskNotFound { user_task_key: Key },
    /// `AssignUserTask`/`CompleteUserTask` referenced a user task that is not in
    /// a state where it can be acted on (already completed or cancelled).
    UserTaskNotActive { user_task_key: Key },
    /// `AssignUserTask` with `allow_override = false` targeted a user task that
    /// already has an assignee; it must be unassigned first.
    UserTaskAlreadyAssigned { user_task_key: Key },
    /// A task-listener job was completed with variables, which Zeebe forbids for
    /// listener jobs (ADR 0037 §6).
    TaskListenerJobWithVariables { job_key: Key },
    /// A task-listener job denied its transition while also returning
    /// corrections; the two are mutually exclusive (ADR 0037 §6).
    TaskListenerDenyWithCorrections { job_key: Key },
    /// A task-listener job denied a transition whose event type does not support
    /// denial (only `assigning`, `updating`, `completing` do; ADR 0037 §6).
    TaskListenerDenyNotSupported { job_key: Key },
    /// A `creating` task listener tried to correct the assignee of a user task
    /// that already declares an initial assignee (ADR 0037 §6, Zeebe parity).
    TaskListenerAssigneeCorrectionOnCreating { user_task_key: Key },
    /// An ad-hoc sub-process agent's `activateElements[]` instruction referenced
    /// an element id that is not one of the container's tools. Zeebe rejects the
    /// activation with NOT_FOUND (`AdHocSubProcessInstructionActivateProcessor`).
    AdHocUnknownElement {
        instance_key: Key,
        element_id: String,
    },
    /// An ad-hoc sub-process agent asserted `completionConditionFulfilled` while
    /// also requesting new element activations in the same turn. The two are
    /// contradictory; Zeebe rejects with INVALID_ARGUMENT
    /// (`AdHocSubProcessUtils.verifyCompletionConditionFulfilled`).
    AdHocActivateWithCompletion { job_key: Key },
    /// The external "activate ad-hoc activities" command (#614 gap 3) named an
    /// `adHocSubProcessInstanceKey` that does not identify an active ad-hoc
    /// sub-process container. Zeebe rejects with NOT_FOUND
    /// (`AdHocSubProcessInstructionActivateProcessor`).
    AdHocSubProcessNotFound { ad_hoc_instance_key: Key },
    /// The external "activate ad-hoc activities" command (#614 gap 3) was sent
    /// with no `elements` to activate and `cancelRemainingInstances = false`.
    /// That request is a no-op the caller cannot have intended — completing the
    /// container is only expressible via `cancelRemainingInstances` — so it is
    /// rejected as INVALID_ARGUMENT rather than silently finishing a parked
    /// container. (The agent-job completion seam, #614 gap 4, still ends a turn
    /// by activating nothing; only this external command forbids it.)
    AdHocNoActivationTargets { ad_hoc_instance_key: Key },
    /// A `MigrateInstance` named a `target_process_definition_key` that is not
    /// deployed (or is not the latest retained version of its process id). Maps
    /// to HTTP 404. Zeebe parity: "expected to migrate ... but the target process
    /// definition could not be found".
    TargetProcessDefinitionNotFound { process_definition_key: Key },
    /// A `MigrateInstance` mapping list contained the same `source_element_id`
    /// twice. Maps to HTTP 400. Zeebe parity: "the mapping instructions ... target
    /// the same source element more than once".
    DuplicateMappingSourceElement {
        instance_key: Key,
        element_id: String,
    },
    /// A `MigrateInstance` mapping referenced a `source_element_id` absent from
    /// the instance's (current) process definition. Maps to HTTP 400.
    MappingSourceElementNotFound {
        instance_key: Key,
        element_id: String,
    },
    /// A `MigrateInstance` mapping referenced a `target_element_id` absent from
    /// the target process definition. Maps to HTTP 400.
    MappingTargetElementNotFound {
        target_process_definition_key: Key,
        element_id: String,
    },
    /// A `MigrateInstance` left an active element instance without a mapping
    /// instruction. Maps to HTTP 409. Zeebe parity: "no mapping instruction
    /// defined for active element with id".
    UnmappedActiveElement {
        instance_key: Key,
        element_id: String,
    },
    /// A `MigrateInstance` mapped a source element to a target element of a
    /// different BPMN type. Maps to HTTP 409. Zeebe parity: "active element ...
    /// is mapped to an element with id ... and different type".
    MappedElementTypeChanged {
        instance_key: Key,
        source_element_id: String,
        target_element_id: String,
    },
    /// A `MigrateInstance` mapped an already-open join (a token has arrived on
    /// some but not all of its incoming flows) onto a target gateway with a
    /// different number of incoming sequence flows, where the join's partial
    /// count would be re-read against the target's arity: every open parallel
    /// join, and an inclusive join holding unidentified arrivals (#1241). A
    /// mismatch would early-fire or deadlock the migrated join. Maps to HTTP 409.
    MigratedParallelJoinArityChanged {
        instance_key: Key,
        source_element_id: String,
        target_element_id: String,
        source_incoming_count: usize,
        target_incoming_count: usize,
    },
    /// A `MigrateInstance` mapped an open parallel- or inclusive-gateway join that has counted
    /// a token on an incoming flow (the `flow_ordinal`-th flow from
    /// `flow_source_element_id` to the join) that is not an incoming flow of the
    /// target gateway. The migrated join would count a flow that no longer
    /// exists and fire early (#1233). Maps to HTTP 409.
    MigratedJoinFlowMissing {
        instance_key: Key,
        source_element_id: String,
        target_element_id: String,
        flow_source_element_id: String,
        flow_ordinal: usize,
    },
    /// A `MigrateInstance` moved a split gateway (exclusive, or an inclusive
    /// fork) whose activation-time outgoing-flow selection is still carried
    /// ([`Event::GatewayRouteSelected`], #1402) onto a target gateway whose
    /// outgoing flows no longer contain that selection: the carried indices are
    /// source-definition positions, so a reordered, removed, or differently
    /// routed target flow would complete the migrated gateway onto the wrong
    /// branch (or panic `take_flow`). Every carried flow must exist in the
    /// target with the same condition, the same default flag, and a target
    /// element the source flow's target maps to. Maps to HTTP 409.
    MigratedGatewayRouteMissing {
        instance_key: Key,
        source_element_id: String,
        target_element_id: String,
        flow_index: usize,
    },
    /// A `MigrateInstance` targeted an instance that contains an active element
    /// class this phase does not yet support migrating (currently none is
    /// listed in `unsupported_migration_reason`). Maps to HTTP 409. Zeebe itself
    /// rejects several of these as "not supported yet"; reproducing the
    /// rejection is parity.
    UnsupportedMigration {
        instance_key: Key,
        element_id: String,
        reason: String,
    },
    // ---- Process-instance modification / migration rejection surface (#1374).
    // Shape-only scaffold: later slices construct these; the REST status class
    // of each is mapped once in `engine_error_status` (nano-server-raft).
    /// A `ModifyInstance` carried an instruction (field) the engine does not act
    /// on yet. Rejected explicitly rather than silently ignored. HTTP 400.
    ModificationInstructionNotYetSupported {
        instance_key: Key,
        /// The command field, e.g. `move_instructions`.
        instruction: &'static str,
    },
    /// A `ModifyInstance` instruction is malformed (e.g. a move with neither
    /// source nor target, or duplicate move sources). HTTP 400. Zeebe
    /// INVALID_ARGUMENT.
    ModificationInstructionInvalid {
        instance_key: Key,
        process_id: String,
        reason: String,
    },
    /// The instance exists but is not in a modifiable/migratable state (e.g.
    /// suspended). HTTP 409. Zeebe INVALID_STATE.
    InstanceNotActive {
        instance_key: Key,
        process_id: String,
        state: &'static str,
    },
    /// An activate instruction's element has a flow scope with more than one
    /// active instance and no ancestor was selected. HTTP 400.
    AmbiguousFlowScope {
        instance_key: Key,
        process_id: String,
        element_id: String,
    },
    /// An activate instruction's `ancestor_element_instance_key` does not exist
    /// or is not active in the instance. HTTP 400.
    AncestorScopeNotFound {
        instance_key: Key,
        process_id: String,
        ancestor_element_instance_key: Key,
    },
    /// An activate instruction's `ancestor_element_instance_key` is not an
    /// ancestor (flow-scope instance) of the element to activate. HTTP 400.
    AncestorNotAnAncestor {
        instance_key: Key,
        process_id: String,
        element_id: String,
        ancestor_element_instance_key: Key,
    },
    /// An activate/move target cannot be activated by modification (a start
    /// event inside a sub-process, a boundary event, an element inside a
    /// multi-instance body, …). HTTP 400.
    ElementNotActivatable {
        instance_key: Key,
        process_id: String,
        element_id: String,
        reason: String,
    },
    /// A migration mapping would change the flow scope of an active element.
    /// HTTP 409. Zeebe `ERROR_MESSAGE_ELEMENT_FLOW_SCOPE_CHANGED`. (An
    /// unsupported element class in migration is [`EngineError::UnsupportedMigration`].)
    MigrationFlowScopeChanged {
        instance_key: Key,
        element_id: String,
        source_flow_scope_id: Option<String>,
        target_flow_scope_id: Option<String>,
    },
    /// A migration mapped a multi-instance element onto a non-multi-instance
    /// one or vice versa: the element-instance types differ
    /// (`MULTI_INSTANCE_BODY` vs. the plain activity type). HTTP 409. Zeebe
    /// `requireSameElementType` (`ERROR_ELEMENT_TYPE_CHANGED`, INVALID_STATE).
    MigrationMultiInstanceMismatch {
        instance_key: Key,
        source_element_id: String,
        source_element_type: String,
        target_element_id: String,
        target_element_type: String,
    },
    /// A migration mapped a parallel multi-instance element onto a sequential
    /// one or vice versa. HTTP 409. Zeebe
    /// `requireSameMultiInstanceLoopCharacteristics`
    /// (`ERROR_UPDATED_LOOP_CHARACTERISTICS`, INVALID_STATE).
    MigrationLoopCharacteristicsChanged {
        instance_key: Key,
        source_element_id: String,
        target_element_id: String,
    },
    /// A migration mapped a catch event attached to an active element (a
    /// boundary event) onto a catch event that is not attached to that
    /// element's mapped target. HTTP 409. Zeebe
    /// `ERROR_CATCH_EVENT_DETACHED_FROM_ELEMENT`.
    MigrationCatchEventDetached {
        instance_key: Key,
        element_id: String,
        target_element_id: String,
        catch_event_id: String,
        target_catch_event_id: String,
    },
    /// Several catch events of one active element are mapped onto the same
    /// target catch event. HTTP 409. Zeebe
    /// `requireNoDuplicateTargetsInCatchEventMappings`.
    MigrationCatchEventsMerged {
        instance_key: Key,
        element_id: String,
        target_catch_event_id: String,
        source_catch_event_ids: Vec<String>,
    },
    /// A migration mapped a compensation boundary event onto a target boundary
    /// event of a different event type (#1631). HTTP 400. Zeebe
    /// `ERROR_BOUNDARY_HAS_WRONG_EVENT_TYPE` (INVALID_ARGUMENT).
    MigrationCompensationBoundaryTypeChanged {
        instance_key: Key,
        /// The source process id (Zeebe names it in the message).
        process_id: String,
        source_boundary_id: String,
        target_boundary_id: String,
        /// The target boundary's event type, e.g. `TIMER`.
        target_event_type: &'static str,
    },
    /// A migrated compensation subscription's compensable activity would sit
    /// at a different flow-scope depth in the target (#1631). HTTP 409. Zeebe
    /// `ERROR_COMPENSATION_SUBSCRIPTION_FLOW_SCOPE_CHANGED` (INVALID_STATE).
    MigrationCompensationFlowScopeChanged {
        instance_key: Key,
        /// The source process id (Zeebe names it in the message).
        process_id: String,
        /// The source-side flow scope at the level that diverged (the process
        /// id when the source reached the root first).
        source_flow_scope_id: String,
        /// The target-side flow scope at that level (the target process id
        /// when the target reached the root first).
        target_flow_scope_id: String,
    },
    /// A target catch event the migrated element must subscribe to has an
    /// expression (message / signal name, correlation key, timer) that fails
    /// to evaluate. HTTP 409. Zeebe `ProcessInstanceMigrationCatchEventBehavior`
    /// (#1398).
    MigrationCatchEventSubscriptionFailed {
        instance_key: Key,
        element_id: String,
        target_element_id: String,
        reason: String,
    },
    /// An AgentInstance command referenced an `agent_instance_key` that does not
    /// identify a known agent instance.
    AgentInstanceNotFound { agent_instance_key: Key },
    /// A CREATE/UPDATE command referenced an `element_instance_key` that is not
    /// an *active* element instance (unknown, or already completed/terminated).
    AgentInstanceElementInstanceInactive { element_instance_key: Key },
    /// A CREATE command referenced an active element instance whose element is
    /// not agent-eligible (not a service task / ad-hoc sub-process).
    AgentInstanceElementNotEligible { element_instance_key: Key },
    /// A CREATE command referenced an eligible element *type* (service task /
    /// ad-hoc sub-process) that carries no `agentDefinition` (`agentDefinitionKey`).
    AgentInstanceMissingAgentDefinition { element_instance_key: Key },
    /// A worker-issued CREATE (or history-bearing UPDATE) for an `external`,
    /// job-backed agent element attached a history batch but supplied **no**
    /// `jobKey` (`job_key == 0`). Maps to Camunda's `JOB_REQUIRED_FOR_HISTORY`
    /// (`INVALID_ARGUMENT`, HTTP **400**): a history batch must be attributed to
    /// the active job that produced it.
    AgentInstanceJobRequiredForHistory { element_instance_key: Key },
    /// A CREATE/UPDATE for an `external` agent referenced a `job_key` that is not
    /// a currently-**ACTIVATED** job (unknown, expired, completed, …). Maps to
    /// Camunda's `JOB_NOT_ACTIVE` (`NOT_FOUND`, HTTP **404**).
    AgentInstanceJobNotActive {
        element_instance_key: Key,
        job_key: Key,
    },
    /// A CREATE/UPDATE for an `external` agent referenced an ACTIVATED job whose
    /// opaque lease token does not match the supplied `job_lease` — the job was
    /// re-activated since the lease was issued. Maps to Camunda's
    /// `JOB_LEASE_MISMATCH` (`NOT_FOUND`, HTTP **404**).
    AgentInstanceJobLeaseMismatch {
        element_instance_key: Key,
        job_key: Key,
    },
    /// A CREATE/UPDATE for an `external` agent referenced an ACTIVATED job that
    /// belongs to a *different* element instance than the one requested. Maps to
    /// Camunda's `JOB_ELEMENT_MISMATCH` (`INVALID_ARGUMENT`, HTTP **400**).
    AgentInstanceJobElementMismatch {
        job_key: Key,
        job_element_instance_key: Key,
        element_instance_key: Key,
    },
    /// An UPDATE command's asserted `element_id` / `process_instance_key` do not
    /// match the stored agent instance (a stale or misrouted update).
    AgentInstanceOwnershipMismatch { agent_instance_key: Key },
    /// An UPDATE command referenced an `element_instance_key` already owned by a
    /// *different* agent instance (a conflicting instance).
    AgentInstanceConflict {
        agent_instance_key: Key,
        element_instance_key: Key,
        conflicting_agent_instance_key: Key,
    },
    /// An UPDATE command tried to set a status that is not settable via UPDATE
    /// (only the *active* states are; `COMPLETED` is reached only via COMPLETE).
    AgentInstanceStatusNotSettable {
        agent_instance_key: Key,
        status: crate::agent::AgentInstanceStatus,
    },
    /// A COMPLETE command targeted an agent instance that is already terminal
    /// (`COMPLETED`); completion is not idempotent-repeatable.
    AgentInstanceAlreadyCompleted { agent_instance_key: Key },
    /// A CREATE/UPDATE batch would push the instance's cumulative metrics over a
    /// configured (`!= -1`) limit; the batch is rejected and nothing is applied.
    AgentInstanceLimitExceeded {
        agent_instance_key: Key,
        limit: crate::agent::AgentLimitKind,
    },
    /// The instance exists but its off-heap (cold-spilled) state could not be
    /// read back right now, so the command was not applied (#1388). Transient
    /// and retryable (503) — distinct from [`EngineError::InstanceNotFound`].
    InstanceUnavailable { instance_key: Key },
}

/// Whether `definition` declares a process-level (root) conditional start
/// event — the definitions a [`Command::EvaluateConditionalStartEvents`] can
/// trigger.
fn has_conditional_start(definition: &ProcessDefinition) -> bool {
    definition
        .elements
        .values()
        .any(|e| e.parent.is_none() && matches!(e.kind, ElementKind::ConditionalStartEvent { .. }))
}

/// Whether `element_id` is an intermediate catch event — the only element
/// class that takes part in an event-based gateway's deferred choice.
pub(crate) fn is_intermediate_catch(
    def: &crate::model::ProcessDefinition,
    element_id: &str,
) -> bool {
    // Delegates to the one shared classification (#2076). Callers such as
    // `event_gateway_race_index` add the legacy race model's extra
    // single-incoming requirements on top; `event_gateway_targets` does not
    // (Zeebe subscribes on every catch target) — an intended difference.
    def.elements
        .get(element_id)
        .is_some_and(|e| e.kind.is_intermediate_catch())
}

/// One O(V + E) pass over a definition's flow graph indexing which catch
/// events race in which event-based gateway's deferred choice, so a caller
/// resolving many catches (runtime sibling withdrawal, migration) pays the
/// scan once instead of per catch. Catches with no unambiguous owning gateway
/// are simply absent from the map — the one definition of "race membership"
/// shared by the runtime withdrawal of losing siblings and by migration
/// (#1554), so the two can never disagree:
///
/// * `catch_id` must be an intermediate catch event (a malformed model routing a
///   gateway into e.g. a service task must never have that node force-completed,
///   which would orphan its job);
/// * it must have exactly one incoming flow — otherwise its token may not have
///   arrived via the gateway;
/// * exactly one event-based gateway may route into it — otherwise the owning
///   race is ambiguous;
/// * that gateway must itself have exactly one incoming flow — otherwise several
///   concurrent activations could arm several instances of each sibling in one
///   scope, and siblings (matched by element id + scope) could not be isolated.
pub(crate) struct EventGatewayRaceIndex<'a> {
    owners: BTreeMap<&'a str, &'a crate::model::Element>,
}

impl<'a> EventGatewayRaceIndex<'a> {
    /// The gateway `catch_id` races in, or `None` when it is not an
    /// unambiguous race member.
    pub(crate) fn owner_of(&self, catch_id: &str) -> Option<&'a crate::model::Element> {
        self.owners.get(catch_id).copied()
    }

    /// The catch events racing in `owner`'s deferred choice, in declaration
    /// order (non-catch targets are never part of the race).
    pub(crate) fn members_of(&self, owner: &crate::model::Element) -> Vec<&'a str> {
        let mut members: Vec<&'a str> = Vec::new();
        for flow in &owner.outgoing {
            if let Some((id, _)) = self
                .owners
                .get_key_value(flow.to.as_str())
                .filter(|(_, o)| o.id == owner.id)
            {
                if !members.contains(id) {
                    members.push(id);
                }
            }
        }
        members
    }
}

/// Indexes every catch element's owning event-based gateway in one traversal
/// of the definition: incoming-flow counts first, then a single pass over the
/// gateways' outgoing flows recording each catch's owner — O(V + E) total,
/// where per-catch owner lookups would each rescan the whole graph (O(C ×
/// (V + E)) on catch-heavy models).
pub(crate) fn event_gateway_race_index(
    def: &crate::model::ProcessDefinition,
) -> EventGatewayRaceIndex<'_> {
    let mut incoming: BTreeMap<&str, usize> = BTreeMap::new();
    for element in def.elements.values() {
        for flow in &element.outgoing {
            *incoming.entry(flow.to.as_str()).or_default() += 1;
        }
    }
    let mut owners: BTreeMap<&str, &crate::model::Element> = BTreeMap::new();
    for gateway in def.elements.values() {
        if !matches!(gateway.kind, ElementKind::EventBasedGateway)
            || incoming.get(gateway.id.as_str()).copied().unwrap_or(0) != 1
        {
            continue;
        }
        for flow in &gateway.outgoing {
            let catch = flow.to.as_str();
            if !is_intermediate_catch(def, catch) || incoming.get(catch).copied().unwrap_or(0) != 1
            {
                continue;
            }
            // incoming(catch) == 1 makes this gateway's flow the catch's only
            // incoming flow, so no second gateway can claim it — a second
            // claimant would itself be a second incoming flow. The ambiguity
            // checks therefore reduce to the two incoming-count requirements.
            let previous = owners.insert(catch, gateway);
            debug_assert!(
                previous.is_none(),
                "catch {catch} claimed by two event-based gateways"
            );
        }
    }
    EventGatewayRaceIndex { owners }
}

/// Element classes this migration phase does not remap yet, mirroring Zeebe's
/// "not supported yet" migration rejections. Returns `Some(reason)` when a
/// migration touching an active element (or armed boundary runtime) of this kind
/// must be rejected with [`EngineError::UnsupportedMigration`].
fn unsupported_migration_reason(_kind: &crate::model::ElementKind) -> Option<&'static str> {
    // Every element class Zeebe migrates is supported; extend here when a new
    // non-migratable kind appears.
    None
}

impl std::fmt::Display for EngineError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EngineError::JobLeaseMismatch { job_key } => write!(f, "job {job_key} requires the current activation lease token"),
            EngineError::JobUpdateInvalid { job_key, reason } => write!(f, "invalid update for job {job_key}: {reason}"),
            EngineError::AgentInstanceAlreadyExists { element_instance_key, agent_instance_key } => write!(f, "element instance {element_instance_key} is already associated with agent instance {agent_instance_key}"),
            EngineError::AgentInstanceActiveWriter { agent_instance_key, element_instance_key } => write!(f, "agent instance {agent_instance_key} still has an active writer on element instance {element_instance_key}"),
            EngineError::AgentHistoryInvalid { reason } => write!(f, "invalid agent history: {reason}"),
            EngineError::ModificationInstructionNotYetSupported { instance_key, instruction } => write!(
                f,
                "Expected to modify process instance '{instance_key}' but it contains '{instruction}', which is not yet supported"
            ),
            EngineError::ModificationInstructionInvalid { process_id, reason, .. } => write!(
                f,
                "Expected to modify instance of process '{process_id}' but it contains an invalid instruction: {reason}"
            ),
            EngineError::InstanceNotActive { instance_key, process_id, state } => write!(
                f,
                "Expected to modify instance of process '{process_id}' but process instance '{instance_key}' is {state}"
            ),
            EngineError::AmbiguousFlowScope { process_id, element_id, .. } => write!(
                f,
                "Expected to modify instance of process '{process_id}' but it contains one or more activate instructions for an element that has a flow scope with more than one active instance: '{element_id}'. Can't decide in which instance of the flow scope the element should be activated. Please specify an ancestor element instance key for this activate instruction."
            ),
            EngineError::AncestorScopeNotFound { process_id, ancestor_element_instance_key, .. } => write!(
                f,
                "Expected to modify instance of process '{process_id}' but it contains one or more activate instructions with an ancestor scope key that does not exist, or is not in an active state: '{ancestor_element_instance_key}'"
            ),
            EngineError::AncestorNotAnAncestor { process_id, element_id, ancestor_element_instance_key, .. } => write!(
                f,
                "Expected to modify instance of process '{process_id}' but it contains one or more activate instructions with an ancestor scope key that is not an ancestor of the element to activate: '{ancestor_element_instance_key}' is not an ancestor of '{element_id}'"
            ),
            EngineError::ElementNotActivatable { process_id, element_id, reason, .. } => write!(
                f,
                "Expected to modify instance of process '{process_id}' but it contains one or more activate instructions for elements that are unsupported: '{element_id}'. {reason}."
            ),
            EngineError::MigrationFlowScopeChanged { instance_key, element_id, source_flow_scope_id, target_flow_scope_id } => write!(
                f,
                "Expected to migrate process instance '{instance_key}' but the flow scope of active element with id '{element_id}' is changed. The flow scope of the active element is expected to be '{}' but was '{}'. The flow scope of an element cannot be changed during migration yet.",
                source_flow_scope_id.as_deref().unwrap_or("<process>"),
                target_flow_scope_id.as_deref().unwrap_or("<process>")
            ),
            EngineError::MigrationMultiInstanceMismatch { instance_key, source_element_id, source_element_type, target_element_id, target_element_type } => write!(
                f,
                "Expected to migrate process instance '{instance_key}' but active element with id '{source_element_id}' and type '{source_element_type}' is mapped to an element with id '{target_element_id}' and different type '{target_element_type}'. Elements must be mapped to elements of the same type."
            ),
            EngineError::MigrationLoopCharacteristicsChanged { instance_key, source_element_id, target_element_id } => write!(
                f,
                "Expected to migrate process instance '{instance_key}' but active element with id '{source_element_id}' has a different loop characteristics than the target element with id '{target_element_id}'. Both elements must have either sequential or parallel loop characteristics."
            ),
            EngineError::MigrationCatchEventDetached { instance_key, element_id, target_element_id, catch_event_id, target_catch_event_id } => write!(
                f,
                "Expected to migrate process instance '{instance_key}' but active element with id '{element_id}' is mapped to an element with id '{target_element_id}' and has a catch event with id '{catch_event_id}' that is mapped to a catch event with id '{target_catch_event_id}'. These mappings detach the catch event from the element in the target process. Catch events must stay attached to the same element instance."
            ),
            EngineError::MigrationCatchEventSubscriptionFailed { instance_key, element_id, target_element_id, reason } => write!(
                f,
                "Expected to migrate process instance '{instance_key}' but active element with id '{element_id}' is mapped to element with id '{target_element_id}' that must be subscribed to a catch event. {reason}"
            ),
            EngineError::MigrationCompensationBoundaryTypeChanged { process_id, source_boundary_id, target_boundary_id, target_event_type, .. } => write!(
                f,
                "Expected to migrate process instance with id '{process_id}' but compensation boundary event '{source_boundary_id}' is mapped to a target boundary event '{target_boundary_id}' that has event type '{target_event_type}' different than compensation boundary event type."
            ),
            EngineError::MigrationCompensationFlowScopeChanged { process_id, source_flow_scope_id, target_flow_scope_id, .. } => write!(
                f,
                "Expected to migrate process instance with id '{process_id}' but the flow scope of compensation boundary event is changed. Flow scope '{source_flow_scope_id}' is not in the same level as '{target_flow_scope_id}'. The flow scope of a compensation boundary event cannot be changed during migration yet."
            ),
            EngineError::MigrationCatchEventsMerged { instance_key, element_id, target_catch_event_id, source_catch_event_ids } => write!(
                f,
                "Expected to migrate process instance '{instance_key}' but active element with id '{element_id}' has a catch event attached that is mapped to a catch event with id '{target_catch_event_id}'. There are multiple mapping instructions that target this catch event: '{}'. Catch events cannot be merged by process instance migration. Please ensure the mapping instructions target a catch event only once.",
                source_catch_event_ids.join("', '")
            ),
            EngineError::ProcessNotFound { process_id } => {
                write!(f, "no deployed process with id {process_id}")
            }
            EngineError::ProcessDefinitionSuspended {
                process_id,
                process_definition_key,
            } => write!(
                f,
                "Expected to create an instance of process '{process_id}' (definition key \
                 {process_definition_key}) but the process definition is suspended"
            ),
            EngineError::DecisionNotFound { reference } => {
                write!(f, "no deployed decision with {reference}")
            }
            EngineError::MessageAlreadyExists {
                message_name,
                correlation_key,
                message_id,
                message_key,
                remaining_ttl,
                deadline,
            } => {
                write!(
                    f,
                    "a message with id '{message_id}' named '{message_name}' and correlation key '{correlation_key}' is already published"
                )?;
                if let Some(deadline) = deadline {
                    write!(f, "{MESSAGE_DEADLINE_MARKER}{deadline}")?;
                }
                write!(f, "{MESSAGE_REMAINING_TTL_MARKER}{remaining_ttl}ms{MESSAGE_KEY_MARKER}{message_key})")
            }
            EngineError::MessageRetryMismatch {
                message_name,
                correlation_key,
                message_id,
                field,
            } => write!(
                f,
                "{MESSAGE_RETRY_MISMATCH_MARKER}a message with id '{message_id}' named '{message_name}' and correlation key '{correlation_key}' is already published{MESSAGE_RETRY_MISMATCH_FIELD}{field}"
            ),
            EngineError::ClusterVariableAlreadyExists { tenant_id, name } => match tenant_id {
                None => write!(f, "a global cluster variable named '{name}' already exists"),
                Some(t) => write!(
                    f,
                    "a cluster variable named '{name}' already exists for tenant '{t}'"
                ),
            },
            EngineError::ClusterVariableNotFound { tenant_id, name } => match tenant_id {
                None => write!(f, "no global cluster variable named '{name}'"),
                Some(t) => write!(f, "no cluster variable named '{name}' for tenant '{t}'"),
            },
            EngineError::StartEventExpressionInvalid {
                process_id,
                element_id,
                reason,
            } => write!(
                f,
                "Expected to deploy process '{process_id}' but start event '{element_id}' has an invalid expression: {reason}"
            ),
            EngineError::InvalidProcessModel { process_id, reason } => write!(
                f,
                "Expected to deploy process '{process_id}' but it is invalid: {reason}"
            ),
            EngineError::NoStartEvent { process_id } => {
                write!(
                    f,
                    "process {process_id} has no start event among its elements"
                )
            }
            EngineError::JobNotFound { job_key } => write!(f, "no job with key {job_key}"),
            EngineError::JobNotActive { job_key } => {
                write!(f, "job {job_key} is not in a state that can be acted on")
            }
            EngineError::JobNotActivated { job_key } => {
                write!(
                    f,
                    "job {job_key} must be activated before it can be completed or failed"
                )
            }
            EngineError::BusinessIdOnChildInstance { instance_key } => write!(
                f,
                "cannot assign a business id to process instance {instance_key}: it is a child process instance; a business id can only be assigned to root process instances"
            ),
            EngineError::BusinessIdInvalid { chars } => write!(
                f,
                "invalid business id: must be 1 to {BUSINESS_ID_MAX_CHARS} characters, got {chars}"
            ),
            EngineError::BusinessIdAlreadyAssigned { instance_key } => write!(
                f,
                "cannot assign a business id to process instance {instance_key}: it already has a different business id assigned"
            ),
            EngineError::IncidentNotFound { incident_key } => {
                write!(f, "no incident with key {incident_key}")
            }
            EngineError::IncidentNotResolvable {
                incident_key,
                reason,
            } => {
                write!(f, "incident {incident_key} cannot be resolved: {reason}")
            }
            EngineError::ScopeNotFound { scope_key } => {
                write!(f, "no variable scope with key {scope_key}")
            }
            EngineError::InstanceNotFound { instance_key } => {
                write!(f, "no active process instance with key {instance_key}")
            }
            EngineError::InstanceUnavailable { instance_key } => {
                write!(
                    f,
                    "process instance {instance_key} is temporarily unavailable \
                     (its off-heap state could not be read); retry"
                )
            }
            EngineError::InstanceTransitionInvalid {
                instance_key,
                from,
                to,
            } => {
                write!(
                    f,
                    "process instance {instance_key} cannot transition from {from} to {to}"
                )
            }
            EngineError::ElementNotFound {
                instance_key,
                element_id,
            } => {
                write!(
                    f,
                    "instance {instance_key} has no element with id {element_id}"
                )
            }
            EngineError::ElementInstanceNotFound {
                instance_key,
                element_instance_key,
            } => {
                write!(
                    f,
                    "instance {instance_key} has no active element instance {element_instance_key}"
                )
            }
            EngineError::UserTaskNotFound { user_task_key } => {
                write!(f, "no user task with key {user_task_key}")
            }
            EngineError::UserTaskNotActive { user_task_key } => {
                write!(
                    f,
                    "user task {user_task_key} is not in a state that can be acted on"
                )
            }
            EngineError::UserTaskAlreadyAssigned { user_task_key } => {
                write!(
                    f,
                    "user task {user_task_key} is already assigned; unassign it before assigning again"
                )
            }
            EngineError::TaskListenerJobWithVariables { job_key } => {
                write!(
                    f,
                    "task-listener job {job_key} cannot be completed with variables"
                )
            }
            EngineError::TaskListenerDenyWithCorrections { job_key } => {
                write!(
                    f,
                    "task-listener job {job_key} cannot both deny the transition and return corrections"
                )
            }
            EngineError::TaskListenerDenyNotSupported { job_key } => {
                write!(
                    f,
                    "task-listener job {job_key} denied a transition whose event type does not support denial"
                )
            }
            EngineError::TaskListenerAssigneeCorrectionOnCreating { user_task_key } => {
                write!(
                    f,
                    "a creating task listener cannot correct the assignee of user task {user_task_key}: it already has an initial assignee"
                )
            }
            EngineError::AdHocUnknownElement {
                instance_key,
                element_id,
            } => {
                write!(
                    f,
                    "ad-hoc sub-process in instance {instance_key} has no activatable element with id {element_id}"
                )
            }
            EngineError::AdHocActivateWithCompletion { job_key } => {
                write!(
                    f,
                    "ad-hoc agent job {job_key} cannot both assert the completion condition is fulfilled and activate elements"
                )
            }
            EngineError::AdHocSubProcessNotFound {
                ad_hoc_instance_key,
            } => {
                write!(
                    f,
                    "no active ad-hoc sub-process container with instance key {ad_hoc_instance_key}"
                )
            }
            EngineError::AdHocNoActivationTargets {
                ad_hoc_instance_key,
            } => {
                write!(
                    f,
                    "ad-hoc sub-process activation for container {ad_hoc_instance_key} named no elements and did not cancel remaining instances"
                )
            }
            EngineError::TargetProcessDefinitionNotFound {
                process_definition_key,
            } => {
                write!(
                    f,
                    "no deployed process definition with key {process_definition_key} to migrate to"
                )
            }
            EngineError::DuplicateMappingSourceElement {
                instance_key,
                element_id,
            } => {
                write!(
                    f,
                    "migration of instance {instance_key} maps source element {element_id} more than once"
                )
            }
            EngineError::MappingSourceElementNotFound {
                instance_key,
                element_id,
            } => {
                write!(
                    f,
                    "migration of instance {instance_key} maps source element {element_id}, which its process definition does not contain"
                )
            }
            EngineError::MappingTargetElementNotFound {
                target_process_definition_key,
                element_id,
            } => {
                write!(
                    f,
                    "migration target process definition {target_process_definition_key} has no element with id {element_id}"
                )
            }
            EngineError::UnmappedActiveElement {
                instance_key,
                element_id,
            } => {
                write!(
                    f,
                    "migration of instance {instance_key} leaves active element {element_id} unmapped"
                )
            }
            EngineError::MappedElementTypeChanged {
                instance_key,
                source_element_id,
                target_element_id,
            } => {
                write!(
                    f,
                    "migration of instance {instance_key} maps element {source_element_id} to {target_element_id} of a different type"
                )
            }
            EngineError::MigratedParallelJoinArityChanged {
                instance_key,
                source_element_id,
                target_element_id,
                source_incoming_count,
                target_incoming_count,
            } => {
                write!(
                    f,
                    "migration of instance {instance_key} maps open join {source_element_id} \
                     ({source_incoming_count} incoming flows) to {target_element_id} \
                     ({target_incoming_count} incoming flows); an in-flight join can only map to a \
                     gateway with the same number of incoming sequence flows"
                )
            }
            EngineError::MigratedJoinFlowMissing {
                instance_key,
                source_element_id,
                target_element_id,
                flow_source_element_id,
                flow_ordinal,
            } => {
                write!(
                    f,
                    "migration of instance {instance_key} maps open join {source_element_id} \
                     to {target_element_id}, but the join holds a token on flow #{flow_ordinal} from \
                     {flow_source_element_id}, which is not an incoming flow of {target_element_id}"
                )
            }
            EngineError::MigratedGatewayRouteMissing {
                instance_key,
                source_element_id,
                target_element_id,
                flow_index,
            } => {
                write!(
                    f,
                    "migration of instance {instance_key} maps split gateway {source_element_id} \
                     to {target_element_id}, but the gateway's carried activation-time selection \
                     names source outgoing flow #{flow_index}, which has no equal outgoing flow \
                     (same condition, default flag, and mapped target) on {target_element_id}"
                )
            }
            EngineError::UnsupportedMigration {
                instance_key,
                element_id,
                reason,
            } => {
                write!(
                    f,
                    "migration of instance {instance_key} is not supported yet: active element {element_id} ({reason})"
                )
            }
            EngineError::AgentInstanceNotFound { agent_instance_key } => {
                write!(f, "no agent instance with key {agent_instance_key}")
            }
            EngineError::AgentInstanceElementInstanceInactive {
                element_instance_key,
            } => {
                write!(
                    f,
                    "element instance {element_instance_key} is not active for an agent-instance command"
                )
            }
            EngineError::AgentInstanceElementNotEligible {
                element_instance_key,
            } => {
                write!(
                    f,
                    "element instance {element_instance_key} is not an agent-eligible element (service task / ad-hoc sub-process)"
                )
            }
            EngineError::AgentInstanceMissingAgentDefinition {
                element_instance_key,
            } => {
                write!(
                    f,
                    "element instance {element_instance_key} has no agentDefinition (agentDefinitionKey)"
                )
            }
            EngineError::AgentInstanceJobRequiredForHistory {
                element_instance_key,
            } => {
                write!(
                    f,
                    "agent-instance command for element instance {element_instance_key} attached a history batch but supplied no jobKey; a history batch must be attributed to the active job that produced it"
                )
            }
            EngineError::AgentInstanceJobNotActive {
                element_instance_key,
                job_key,
            } => {
                write!(
                    f,
                    "agent-instance command for element instance {element_instance_key} references job {job_key}, but that job is not active"
                )
            }
            EngineError::AgentInstanceJobLeaseMismatch {
                element_instance_key,
                job_key,
            } => {
                write!(
                    f,
                    "agent-instance command for element instance {element_instance_key} references job {job_key}, but the job did not hold the supplied lease (it may have been re-activated)"
                )
            }
            EngineError::AgentInstanceJobElementMismatch {
                job_key,
                job_element_instance_key,
                element_instance_key,
            } => {
                write!(
                    f,
                    "agent-instance command references job {job_key}, but that job belongs to element instance {job_element_instance_key} instead of the requested element instance {element_instance_key}"
                )
            }
            EngineError::AgentInstanceOwnershipMismatch { agent_instance_key } => {
                write!(
                    f,
                    "agent instance {agent_instance_key} update does not match its element/process instance"
                )
            }
            EngineError::AgentInstanceConflict {
                agent_instance_key,
                element_instance_key,
                conflicting_agent_instance_key,
            } => {
                write!(
                    f,
                    "agent instance {agent_instance_key} update references element instance {element_instance_key} already owned by agent instance {conflicting_agent_instance_key}"
                )
            }
            EngineError::AgentInstanceStatusNotSettable {
                agent_instance_key,
                status,
            } => {
                write!(
                    f,
                    "status {} is not settable on agent instance {agent_instance_key} via UPDATE",
                    status.as_str()
                )
            }
            EngineError::AgentInstanceAlreadyCompleted { agent_instance_key } => {
                write!(
                    f,
                    "agent instance {agent_instance_key} is already completed"
                )
            }
            EngineError::AgentInstanceLimitExceeded {
                agent_instance_key,
                limit,
            } => {
                write!(
                    f,
                    "agent instance {agent_instance_key} batch exceeds its {} limit",
                    limit.as_str()
                )
            }
        }
    }
}

impl std::error::Error for EngineError {}

impl EngineError {
    /// Whether this rejection is **environmental** — a function of THIS
    /// replica's local machinery (an off-heap cold/spill row that will not read,
    /// #1388) rather than of the command and the replicated state.
    ///
    /// The Raft apply path (`PartitionStateMachine::apply`, #1405) keys the
    /// fail-closed decision off this classification: a *deterministic* rejection
    /// is a pure function of `(command, replicated state)`, so every replica
    /// computes it identically and the log entry is consumed as a per-command
    /// rejection (replicas stay in lockstep). An *environmental* failure can
    /// strike one replica and not its peers, so consuming the entry would
    /// silently diverge the impaired replica from the healthy ones — the apply
    /// must instead fail closed and return a `StorageError` so openraft halts
    /// this replica's Raft core, leaving `last_applied` behind so recovery
    /// re-applies the still-unapplied entry via snapshot/replay.
    ///
    /// This match is deliberately **exhaustive** (no wildcard): a newly added
    /// `EngineError` variant fails to compile until its author classifies it
    /// here, so a new environmental error can never silently degrade into a
    /// replicated per-command rejection.
    pub fn is_environmental(&self) -> bool {
        match self {
            // The only environmental failure the engine surface defines: the
            // command's target instance exists in the replicated state, but its
            // off-heap (cold-spilled / variable-spilled) payload could not be
            // read back on THIS replica. Retryable once the local store
            // recovers; a peer with a healthy store applies the same command
            // fine.
            EngineError::InstanceUnavailable { .. } => true,
            // Everything else is a deterministic function of the command and the
            // replicated state: every replica that has applied the same log
            // prefix reaches the same verdict, so the rejection itself is
            // replicated truth.
            EngineError::ProcessNotFound { .. }
            | EngineError::ProcessDefinitionSuspended { .. }
            | EngineError::DecisionNotFound { .. }
            | EngineError::ClusterVariableAlreadyExists { .. }
            | EngineError::MessageAlreadyExists { .. }
            | EngineError::MessageRetryMismatch { .. }
            | EngineError::ClusterVariableNotFound { .. }
            | EngineError::NoStartEvent { .. }
            | EngineError::StartEventExpressionInvalid { .. }
            | EngineError::InvalidProcessModel { .. }
            | EngineError::JobNotFound { .. }
            | EngineError::JobNotActive { .. }
            | EngineError::JobLeaseMismatch { .. }
            | EngineError::JobUpdateInvalid { .. }
            | EngineError::AgentInstanceAlreadyExists { .. }
            | EngineError::AgentInstanceActiveWriter { .. }
            | EngineError::AgentHistoryInvalid { .. }
            | EngineError::JobNotActivated { .. }
            | EngineError::BusinessIdOnChildInstance { .. }
            | EngineError::BusinessIdInvalid { .. }
            | EngineError::BusinessIdAlreadyAssigned { .. }
            | EngineError::IncidentNotFound { .. }
            | EngineError::IncidentNotResolvable { .. }
            | EngineError::ScopeNotFound { .. }
            | EngineError::InstanceNotFound { .. }
            | EngineError::InstanceTransitionInvalid { .. }
            | EngineError::ElementNotFound { .. }
            | EngineError::ElementInstanceNotFound { .. }
            | EngineError::UserTaskNotFound { .. }
            | EngineError::UserTaskNotActive { .. }
            | EngineError::UserTaskAlreadyAssigned { .. }
            | EngineError::TaskListenerJobWithVariables { .. }
            | EngineError::TaskListenerDenyWithCorrections { .. }
            | EngineError::TaskListenerDenyNotSupported { .. }
            | EngineError::TaskListenerAssigneeCorrectionOnCreating { .. }
            | EngineError::AdHocUnknownElement { .. }
            | EngineError::AdHocActivateWithCompletion { .. }
            | EngineError::AdHocSubProcessNotFound { .. }
            | EngineError::AdHocNoActivationTargets { .. }
            | EngineError::TargetProcessDefinitionNotFound { .. }
            | EngineError::DuplicateMappingSourceElement { .. }
            | EngineError::MappingSourceElementNotFound { .. }
            | EngineError::MappingTargetElementNotFound { .. }
            | EngineError::UnmappedActiveElement { .. }
            | EngineError::MappedElementTypeChanged { .. }
            | EngineError::MigratedParallelJoinArityChanged { .. }
            | EngineError::MigratedJoinFlowMissing { .. }
            | EngineError::MigratedGatewayRouteMissing { .. }
            | EngineError::UnsupportedMigration { .. }
            | EngineError::ModificationInstructionNotYetSupported { .. }
            | EngineError::ModificationInstructionInvalid { .. }
            | EngineError::InstanceNotActive { .. }
            | EngineError::AmbiguousFlowScope { .. }
            | EngineError::AncestorScopeNotFound { .. }
            | EngineError::AncestorNotAnAncestor { .. }
            | EngineError::ElementNotActivatable { .. }
            | EngineError::MigrationFlowScopeChanged { .. }
            | EngineError::MigrationMultiInstanceMismatch { .. }
            | EngineError::MigrationLoopCharacteristicsChanged { .. }
            | EngineError::MigrationCatchEventDetached { .. }
            | EngineError::MigrationCatchEventsMerged { .. }
            | EngineError::MigrationCompensationBoundaryTypeChanged { .. }
            | EngineError::MigrationCompensationFlowScopeChanged { .. }
            | EngineError::MigrationCatchEventSubscriptionFailed { .. }
            | EngineError::AgentInstanceNotFound { .. }
            | EngineError::AgentInstanceElementInstanceInactive { .. }
            | EngineError::AgentInstanceElementNotEligible { .. }
            | EngineError::AgentInstanceMissingAgentDefinition { .. }
            | EngineError::AgentInstanceJobRequiredForHistory { .. }
            | EngineError::AgentInstanceJobNotActive { .. }
            | EngineError::AgentInstanceJobLeaseMismatch { .. }
            | EngineError::AgentInstanceJobElementMismatch { .. }
            | EngineError::AgentInstanceOwnershipMismatch { .. }
            | EngineError::AgentInstanceConflict { .. }
            | EngineError::AgentInstanceStatusNotSettable { .. }
            | EngineError::AgentInstanceAlreadyCompleted { .. }
            | EngineError::AgentInstanceLimitExceeded { .. } => false,
        }
    }
}

/// The call-activity links of instances a host has spilled out of the engine
/// to a cold tier (#1856 review). The engine's own indices only cover resident
/// instances, so walks that must cross a cold instance (e.g.
/// [`Engine::resolve_cascade_terminal_deadlines_with`]) consult this.
pub trait ColdTopology {
    /// The calling parent of the COLD instance `key` (`None` if `key` is not
    /// cold or is top-level).
    fn parent_of(&self, key: Key) -> Option<Key>;
    /// The COLD call-activity children of `parent` (itself resident or cold).
    fn children_of(&self, parent: Key) -> Vec<Key>;
    /// The COLD instances `command` addresses directly (by job, user task,
    /// incident, scope, instance key, message correlation or due timer) —
    /// cascade roots the engine's resident indices cannot see.
    fn command_roots(&self, _command: &Command) -> Vec<Key> {
        Vec::new()
    }
}

/// A [`ColdTopology`] for an engine without a cold tier.
pub struct NoColdTopology;

impl ColdTopology for NoColdTopology {
    fn parent_of(&self, _key: Key) -> Option<Key> {
        None
    }

    fn children_of(&self, _parent: Key) -> Vec<Key> {
        Vec::new()
    }
}

/// A job handed to a worker by [`Engine::activate_jobs`]: everything the worker
/// needs to do the work and complete it by key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActivatedJob {
    pub key: Key,
    pub job_type: String,
    pub instance_key: Key,
    pub element_instance_key: Key,
    pub element_id: String,
    /// The BPMN process id of the job's process definition (Zeebe
    /// `ActivatedJob.bpmnProcessId`).
    pub bpmn_process_id: String,
    /// The key of the job's process definition (Zeebe
    /// `ActivatedJob.processDefinitionKey`).
    pub process_definition_key: Key,
    /// The version of the job's process definition (Zeebe
    /// `ActivatedJob.processDefinitionVersion`).
    pub process_definition_version: i32,
    /// The worker the job was locked to.
    pub worker: String,
    /// Logical instant at which the activation lock expires.
    pub deadline: u64,
    /// Opaque token for an explicitly leased activation, distinct from `deadline`.
    /// Every job kind supports leasing. `None` when the worker did not opt in.
    pub lease_token: Option<String>,
    /// Remaining retries for this job.
    pub retries: i32,
    /// Activation priority (higher is activated first; Zeebe
    /// `ActivatedJob.priority`).
    pub priority: i32,
    /// Static custom headers declared on the task via `zeebe:taskHeaders`,
    /// surfaced verbatim (Zeebe `ActivatedJob.customHeaders`). Empty for jobs
    /// that are not ordinary BPMN-element jobs or whose task declares none. A
    /// `BTreeMap` for deterministic serialization order.
    pub custom_headers: std::collections::BTreeMap<String, String>,
    /// User-defined tags on the owning process instance (Zeebe
    /// `ActivatedJob.tags`).
    pub tags: Vec<String>,
    /// The owning process instance's business id, if any (Zeebe
    /// `ActivatedJob.businessId`).
    pub business_id: Option<String>,
    /// A snapshot of the instance's variables at activation time. Shared via
    /// `Arc` with the engine's instance state, so activation does not deep-clone
    /// the (up to 50 KB) value tree on the single command thread; the response
    /// mapper encodes it to JSON off-thread by borrowing.
    pub variables: Arc<BTreeMap<String, Value>>,
    /// Whether this is an ordinary BPMN-element job or an execution-listener job
    /// (ADR 0037), surfaced so the worker/transport can report `jobKind` and
    /// `listenerEventType` (Camunda parity).
    pub kind: state::JobKind,
}

/// Whether a job can be activated at the logical instant `now`: it is created
/// (never activated, or its lock was released) or its current lock has expired.
/// Failed (incident-parked) and completed jobs are never activatable.
fn job_activatable(job: &state::Job, now: u64) -> bool {
    match job.state {
        state::JobState::Completed
        | state::JobState::Failed
        | state::JobState::Errored
        | state::JobState::Canceled => false,
        // A failed-with-backoff job (#933) waits out its `retryBackOff`.
        state::JobState::Created => job_backoff_elapsed(job, now),
        state::JobState::Activated => job.deadline.is_some_and(|d| d <= now),
    }
}

/// Whether a job's Camunda 8 v2 `retryBackOff` (#933) has elapsed at `now`:
/// true when no backoff is pending or its instant has been reached.
fn job_backoff_elapsed(job: &state::Job, now: u64) -> bool {
    job.retry_backoff_until.is_none_or(|until| until <= now)
}

#[cfg(test)]
mod tests;

/// The spec's `BusinessId` maximum length (`spec/identifiers.yaml`,
/// `maxLength: 256`), counted in characters as JSON Schema does.
pub const BUSINESS_ID_MAX_CHARS: usize = 256;

/// Longest job error message (in characters) the engine records, matching
/// Zeebe's `EngineConfiguration.DEFAULT_MAX_ERROR_MESSAGE_SIZE` (#1327).
pub const MAX_ERROR_MESSAGE_LEN: usize = 10_000;

/// Longest evaluated job type the engine accepts: Zeebe's default
/// `maxWorkerTypeLength` (`EngineConfiguration.DEFAULT_MAX_WORKER_TYPE_LENGTH =
/// 32 * 1024`), enforced by `BpmnJobBehavior.evalTypeExp`. A `taskDefinition`
/// `type` expression whose resolved value exceeds this raises an
/// `EXTRACT_VALUE_ERROR` incident instead of creating the job (#1390). The single
/// source of truth — [`expression`] re-uses it.
pub const MAX_JOB_TYPE_LENGTH: usize = 32 * 1024;

/// Limits a worker-reported job error message like Zeebe's
/// `StringUtil.limitString(msg, DEFAULT_MAX_ERROR_MESSAGE_SIZE)`: a message
/// longer than [`MAX_ERROR_MESSAGE_LEN`] **UTF-16 code units** (Java
/// `String.length()`) keeps its first that-many units followed by `"..."`. Unlike
/// Java's `substring`, it never splits a surrogate pair: an astral character
/// that would straddle the bound is dropped whole.
pub fn limit_error_message(message: String) -> String {
    let mut units = 0usize;
    for (idx, ch) in message.char_indices() {
        units += ch.len_utf16();
        if units > MAX_ERROR_MESSAGE_LEN {
            let mut limited = message;
            limited.truncate(idx);
            limited.push_str("...");
            return limited;
        }
    }
    message
}

/// The single business-id range check (1..=[`BUSINESS_ID_MAX_CHARS`]
/// characters) applied to every command that carries one. `None` is valid.
/// Public so a host fanning one command out to several partitions can reject
/// up front (atomically) with the engine's own rule.
pub fn check_business_id(business_id: Option<&str>) -> Result<(), EngineError> {
    let Some(id) = business_id else {
        return Ok(());
    };
    let chars = id.chars().count();
    if (1..=BUSINESS_ID_MAX_CHARS).contains(&chars) {
        Ok(())
    } else {
        Err(EngineError::BusinessIdInvalid { chars })
    }
}

/// Why a split gateway could not select an outgoing flow (Zeebe
/// `CONDITION_ERROR`): a condition failed to evaluate
/// ([`state::IncidentKind::ExpressionEvaluation`]) or nothing matched and there
/// is no default ([`state::IncidentKind::NoMatchingSequenceFlow`]).
#[derive(Debug)]
struct RoutingFailure {
    kind: state::IncidentKind,
    reason: String,
}

impl RoutingFailure {
    fn condition(gateway: &str, element_id: &str, expression: &str, err: &str) -> Self {
        RoutingFailure {
            kind: state::IncidentKind::ExpressionEvaluation,
            reason: format!(
                "failed to evaluate condition '{expression}' at {gateway} gateway \
                 '{element_id}': {err}"
            ),
        }
    }

    fn no_match(gateway: &str, element_id: &str) -> Self {
        RoutingFailure {
            kind: state::IncidentKind::NoMatchingSequenceFlow,
            reason: format!(
                "no matching outgoing sequence flow at {gateway} gateway '{element_id}'"
            ),
        }
    }
}

/// Whether `events` open a `start` execution-listener chain (ADR 0037) on the
/// element instance `eik`: an `ExecutionListenerJobCreated { event_type: Start }`
/// record — or an incident raised while creating the chain's first listener job
/// (`IoMappingRedrive::ExecutionListenerJob { event_type: Start }`), whose
/// resolution mints that job — means the element stays ACTIVATING behind the
/// chain, so its `ElementActivated` is deferred to the chain's drain (#1429) and
/// the caller must NOT insert it. Matches are restricted to `eik`: an activation
/// can carry OTHER element instances' records (a compensation throw appends its
/// handlers' activations), whose chains must not suppress this marker.
fn opens_start_chain(events: &[Event], eik: state::Key) -> bool {
    events.iter().any(|e| match e {
        Event::ExecutionListenerJobCreated {
            element_instance_key,
            event_type: crate::model::ListenerEventType::Start,
            ..
        } => *element_instance_key == eik,
        Event::IncidentRaised {
            element_instance_key,
            redrive:
                Some(state::IoMappingRedrive::ExecutionListenerJob {
                    event_type: crate::model::ListenerEventType::Start,
                    ..
                }),
            ..
        } => *element_instance_key == eik,
        _ => false,
    })
}

/// Whether `events` raise a multi-instance child activation-phase incident on
/// `child_key` (an input-mapping [`state::IoMappingRedrive::MiChildActivation`]
/// or a behaviour [`state::IoMappingRedrive::MiChildBehaviour`] failure — a job
/// property, user-task expression or form-linkage miss): the child stays in
/// ACTIVATING and its `ElementActivated` is withheld (#1724).
fn parks_mi_child_activation(events: &[Event], child_key: state::Key) -> bool {
    events.iter().any(|e| {
        matches!(
            e,
            Event::IncidentRaised {
                element_instance_key,
                redrive: Some(
                    state::IoMappingRedrive::MiChildActivation { .. }
                        | state::IoMappingRedrive::MiChildBehaviour { .. }
                ),
                ..
            } if *element_instance_key == child_key
        )
    })
}

/// Zeebe parity for activation-time failures: `onActivate` (input mappings, job
/// expressions) runs BEFORE `transitionToActivated`, so a failure leaves the
/// element in `ACTIVATING`. If `events` raise an [`state::IoMappingRedrive::Activation`]
/// incident on the activating element instance, that incident is re-tagged
/// [`state::IoMappingRedrive::ActivationPending`] (so its resolution emits
/// `ElementActivated` once the re-run succeeds) and `activated` is withheld;
/// otherwise `activated` is inserted at `at`. An
/// [`state::IoMappingRedrive::ActivationBody`] incident (a body-expression
/// failure after the inputs/listeners succeeded, #1398 review) is likewise
/// re-tagged [`state::IoMappingRedrive::ActivationBodyPending`] and withholds
/// `activated` — the body re-run then emits it once it succeeds.
fn gate_activated(mut events: Vec<Event>, activated: Event, at: usize) -> Vec<Event> {
    let eik = match &activated {
        Event::ElementActivated {
            element_instance_key,
            ..
        } => *element_instance_key,
        _ => 0,
    };
    let mut parked = false;
    for e in &mut events {
        if let Event::IncidentRaised {
            element_instance_key,
            redrive: Some(redrive),
            ..
        } = e
        {
            if *element_instance_key == eik {
                match redrive {
                    state::IoMappingRedrive::Activation => {
                        *redrive = state::IoMappingRedrive::ActivationPending;
                        parked = true;
                    }
                    state::IoMappingRedrive::ActivationBody => {
                        *redrive = state::IoMappingRedrive::ActivationBodyPending;
                        parked = true;
                    }
                    // Already pending-tagged (the failure site detected the
                    // pre-activation state itself): still withhold `activated`.
                    state::IoMappingRedrive::ActivationPending
                    | state::IoMappingRedrive::ActivationBodyPending => {
                        parked = true;
                    }
                    _ => {}
                }
            }
        }
    }
    if !parked {
        events.insert(at.min(events.len()), activated);
    }
    events
}

/// Bottom-to-top scope-subscription drain (#901, Zeebe
/// `completeFlowScopeSubscriptionFromBottomToTop`) for a compensation wait
/// whose handler instance `completing_handler_eik` has just completed.
///
/// A triggered scope subscription is drained when no still-outstanding handler
/// was recorded inside its scope AND no still-outstanding scope subscription
/// is nested directly inside it. This uses the durable handler -> scope and
/// scope-subscription -> parent relationships journaled on the trigger — NOT
/// `compensable`, which the trigger already emptied for every consumed
/// subscription. Retiring an inner scope can make its parent drained, so this
/// iterates to a fixpoint. Returns the drained keys in bottom-to-top order and
/// the count of scope subscriptions that remain outstanding.
fn drain_scope_subscriptions(
    wait: &crate::state::CompensationWait,
    completing_handler_eik: Key,
) -> (Vec<Key>, usize) {
    // Scopes of the handler instances still outstanding once the completing
    // one retires. A wait without the aligned binding (pre-#901 journal)
    // carries no scope subscriptions, so the empty fallback is never consulted.
    let remaining_handler_scopes: Vec<Key> =
        if wait.pending_handler_scopes.len() == wait.pending_handler_keys.len() {
            wait.pending_handler_keys
                .iter()
                .zip(&wait.pending_handler_scopes)
                .filter(|(k, _)| **k != completing_handler_eik)
                .map(|(_, s)| *s)
                .collect()
        } else {
            Vec::new()
        };
    let aligned =
        wait.pending_scope_subscription_parents.len() == wait.pending_scope_subscriptions.len();
    let subs = &wait.pending_scope_subscriptions;
    let parent_of = |i: usize| -> Option<Key> {
        if aligned {
            Some(wait.pending_scope_subscription_parents[i])
        } else {
            None
        }
    };
    // Hash-based membership + per-scope open-child counts derived once, so the
    // fixpoint is O(n log n) instead of rescanning every open entry per step.
    let handler_scope_set: BTreeSet<Key> = remaining_handler_scopes.into_iter().collect();
    let mut index_of: BTreeMap<Key, usize> = BTreeMap::new();
    for (i, k) in subs.iter().enumerate() {
        index_of.entry(*k).or_insert(i);
    }
    let mut open_children: BTreeMap<Key, usize> = BTreeMap::new();
    for i in 0..subs.len() {
        if let Some(p) = parent_of(i) {
            *open_children.entry(p).or_default() += 1;
        }
    }
    let eligible = |k: &Key, open_children: &BTreeMap<Key, usize>| {
        !handler_scope_set.contains(k) && open_children.get(k).copied().unwrap_or(0) == 0
    };
    // Lowest-index eligible entry first — the same retirement order as the
    // former "first eligible position" scan (eligibility only ever grows).
    let mut ready: std::collections::BTreeSet<usize> = (0..subs.len())
        .filter(|&i| eligible(&subs[i], &open_children))
        .collect();
    let mut done = vec![false; subs.len()];
    let mut drained = Vec::new();
    while let Some(i) = ready.pop_first() {
        if done[i] {
            continue;
        }
        done[i] = true;
        drained.push(subs[i]);
        if let Some(p) = parent_of(i) {
            if let Some(n) = open_children.get_mut(&p) {
                *n = n.saturating_sub(1);
            }
            if let Some(&pi) = index_of.get(&p) {
                if !done[pi] && eligible(&p, &open_children) {
                    ready.insert(pi);
                }
            }
        }
    }
    let open = subs.len() - drained.len();
    (drained, open)
}

/// The gathering half of split-gateway routing (#1983): evaluates every
/// outgoing flow's condition (in execution order) into the dense
/// [`gateway_route::Guard`] view the pure kernel decides over. Returns the
/// guards and each position's evaluation error message (if any).
///
/// Conditions are NOT side-effect free: FEEL's `random number()` / `uuid()`
/// advance the command's shared random stream. So the scan keeps the lazy
/// routing loop's stopping points and returns only the evaluated prefix: it
/// stops after the first condition error, and — when `stop_on_holds`
/// (exclusive routing) — after the first holding condition. Neither kernel's
/// decision depends on guards past those points (a hold / error wins outright),
/// so deciding over the prefix is exact.
fn gather_route_guards(
    flows: &[(usize, crate::model::SequenceFlow)],
    variables: &BTreeMap<String, Value>,
    stop_on_holds: bool,
) -> (Vec<gateway_route::Guard>, Vec<Option<String>>) {
    let mut guards = Vec::with_capacity(flows.len());
    let mut errors = Vec::with_capacity(flows.len());
    for (_, flow) in flows {
        let (guard, error) = if flow.is_default {
            (gateway_route::Guard::Default, None)
        } else {
            match &flow.condition {
                None => (gateway_route::Guard::Unconditional, None),
                Some(condition) => match condition.eval(variables) {
                    Ok(true) => (gateway_route::Guard::Holds, None),
                    Ok(false) => (gateway_route::Guard::Fails, None),
                    Err(err) => (gateway_route::Guard::Errors, Some(err.0)),
                },
            }
        };
        let stop = match guard {
            gateway_route::Guard::Errors => true,
            gateway_route::Guard::Holds => stop_on_holds,
            _ => false,
        };
        guards.push(guard);
        errors.push(error);
        if stop {
            break;
        }
    }
    (guards, errors)
}

/// The [`RoutingFailure`] for the condition at kernel position `pos`.
fn route_condition_failure(
    gateway: &str,
    element_id: &str,
    flows: &[(usize, crate::model::SequenceFlow)],
    errors: &[Option<String>],
    pos: usize,
) -> RoutingFailure {
    let expression = flows
        .get(pos)
        .and_then(|(_, f)| f.condition.as_ref())
        .map(|c| c.expression.as_str())
        .unwrap_or_default();
    let err = errors.get(pos).cloned().flatten().unwrap_or_default();
    RoutingFailure::condition(gateway, element_id, expression, &err)
}

/// The step a multi-instance body queues once it is activated (#1539, #2108):
/// an empty loop completes the body; a sequential loop activates its first
/// child directly (Zeebe's `activateChildInstance`); a parallel loop goes
/// through one batch hop (Zeebe's `ProcessInstanceBatch ACTIVATE`) before its
/// first child, and each child then queues its next sibling after its own
/// behaviour (`activate_mi_child`), reproducing Zeebe's FIFO interleaving.
fn first_mi_step(
    instance_key: Key,
    element_id: String,
    body_key: Key,
    total: usize,
    sequential: bool,
) -> Step {
    match mi_start::mi_start(total, sequential) {
        mi_start::MiStart::Complete => Step::CompleteMiBody {
            instance_key,
            body_key,
        },
        mi_start::MiStart::FirstChild => Step::ActivateMiChild {
            instance_key,
            element_id,
            body_key,
            index: 0,
        },
        mi_start::MiStart::Batch => Step::ActivateMiBatch {
            instance_key,
            element_id,
            body_key,
        },
    }
}
