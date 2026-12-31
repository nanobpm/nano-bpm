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
use crate::model::{ElementId, ElementKind, IncomingFlow, SequenceFlow, Value};
use crate::state::{self, Key, ProcessInstanceState, State};

mod ack_outcome;
mod adhoc;
mod adhoc_completion;
mod adhoc_tool_boundary;
mod agent_behavior;
mod agent_instance;
mod api;
mod boundary;
mod boundary_canceling_gate;
mod call_activity;
mod command;
pub(crate) mod command_authz;
mod compensation_escalation;
mod compensation_order;
pub(crate) mod compensation_target;
pub(crate) mod completion_step;
mod debug;
pub(crate) mod definition_suspension;
mod deploy;
pub(crate) mod distribution_guard;
pub use deploy::InstallReceipt;
pub(crate) mod drain_watch;
pub(crate) mod equal_write;
mod event_gateway_trigger;
mod event_subprocess;
pub mod exporting_phase;
pub mod exporting_record;
mod expression;
mod fanout;
mod fanout_budget;
mod flow_scope;
pub(crate) mod gateway_route;
mod incidents;
pub mod install_stage;
mod jobs;
pub(crate) mod join_bookkeeping;
pub(crate) mod join_guard;
mod lifecycle;
mod limits;
pub(crate) mod listener_error;
pub(crate) mod listener_order;
mod listeners;
mod memory;
pub(crate) mod message_start_lock;
mod mi_start;
mod migration;
mod modify;
mod multi_instance;
mod publication_decision;
mod resolve;
pub mod resource_deletion;
mod scope_plan;
mod setup;
mod signal_output_chunk;
mod signal_output_stage;
pub use setup::{PendingDistribution, Replay};
pub(crate) mod spill_index;
pub(crate) mod start_admission;
pub(crate) mod start_dispatch;
mod start_message_guard;
mod step_budget;
mod step_guard;
pub(crate) mod stranded_completion;
mod stranded_repair;
mod stranded_watch;
pub use stranded_watch::STRANDED_AUDIT_BUDGET;
pub(crate) mod timer_cycle;
mod timers_catch;
#[cfg(any(test, kani))]
mod token_flow;
mod user_task;
/// The capability (#4906) under which element lifecycle records carry the
/// instant they happened, the element instance's `startDate`/`endDate`. The
/// previous release writes the records without it, so replicas would journal
/// different events. A replicated partition activates it only through the
/// generic one-way latch (#4237). A host no other binary replicates runs it
/// without the latch ([`Engine::set_element_lifecycle_instants`]).
pub const ELEMENT_LIFECYCLE_INSTANTS_CAPABILITY: &str = "element-lifecycle-instants-v1";

pub use adhoc::{
    adhoc_inner_instance_id, ADHOC_CANCELLED_END_LISTENERS_CAPABILITY,
    ADHOC_COMPLETION_WAIT_CAPABILITY, ADHOC_INNER_INSTANCE_ID_POSTFIX,
};
use api::job_activatable;
pub use api::{ActivatedJob, ActivationHold, ActivationIdentity, ColdTopology, NoColdTopology};
use call_activity::MAX_CALL_ACTIVITY_DEPTH;
use command::{job_backoff_elapsed, PendingCorrelationAck, PendingTimerFire};
pub use command::{
    message_already_exists_deadline, message_already_exists_key,
    message_already_exists_remaining_ttl, message_retry_mismatch_field,
};
use command::{
    MESSAGE_DEADLINE_MARKER, MESSAGE_KEY_MARKER, MESSAGE_REMAINING_TTL_MARKER,
    MESSAGE_RETRY_MISMATCH_FIELD, MESSAGE_RETRY_MISMATCH_MARKER,
};
pub use compensation_escalation::EVENT_SUBPROCESS_ENCLOSING_COMPENSATION_CAPABILITY;
use debug::Paused;
pub use debug::{BreakCondition, DebugSession};
use event_subprocess::sorted_referenced_vars;
pub use fanout::{
    ENTRY_OUTPUT_AMPLIFICATION, LEGACY_FANOUT_BYTE_BUDGET, MAX_FANOUT_EMITTED_BYTES_PER_COMMAND,
    SCOPE_TEARDOWN_STAGE_CLEANUP_CAPABILITY, UNBOUNDED_FANOUT_BYTE_BUDGET,
};
pub use fanout_budget::MAX_FANOUT_PER_COMMAND;
pub(crate) use incidents::IoMappingFailure;
pub use jobs::LEASE_DIGEST_WORKER;
use lifecycle::{gate_activated, opens_start_chain, RoutingFailure};
pub use limits::{
    check_business_id, limit_error_message, BUSINESS_ID_MAX_CHARS, MAX_ERROR_MESSAGE_LEN,
    MAX_JOB_TYPE_LENGTH, MAX_MULTI_INSTANCE_CARDINALITY,
};
pub use listeners::LISTENER_JOB_ERROR_REJECTION_CAPABILITY;
#[cfg(feature = "serde")]
pub use memory::EngineSnapshot;
pub use memory::{
    snapshot_format_version, PRE_ADHOC_CONTAINER_OUTPUTS_SNAPSHOT_FORMAT_VERSION,
    PRE_ADHOC_SCRIPT_TOOLS_SNAPSHOT_FORMAT_VERSION,
    PRE_BOUNDARY_CANCELING_LISTENERS_SNAPSHOT_FORMAT_VERSION,
    PRE_CAPABILITY_ACTIVATION_SNAPSHOT_FORMAT_VERSION,
    PRE_CONFIG_DISTRIBUTION_SNAPSHOT_FORMAT_VERSION,
    PRE_ENFORCEMENT_POLICY_SNAPSHOT_FORMAT_VERSION,
    PRE_ENFORCEMENT_POLICY_V2_SNAPSHOT_FORMAT_VERSION,
    PRE_FANOUT_CONTINUATION_SNAPSHOT_FORMAT_VERSION, PRE_FANOUT_TEARDOWN_SNAPSHOT_FORMAT_VERSION,
    PRE_IDENTITY_REVISION_SNAPSHOT_FORMAT_VERSION,
    PRE_SCOPE_TEARDOWN_STAGES_SNAPSHOT_FORMAT_VERSION,
    PRE_SIGNAL_OUTPUT_STAGING_SNAPSHOT_FORMAT_VERSION,
    PRE_START_DISPATCH_ACK_SNAPSHOT_FORMAT_VERSION, SNAPSHOT_FORMAT_VERSION,
};
pub use modify::ADHOC_TERMINATED_TOOL_RELEASE_CAPABILITY;
use resolve::rearm_repetitions;
pub use step_budget::{BudgetScope, MAX_ACTIVATIONS_PER_COMMAND};
pub(crate) use timers_catch::{event_gateway_race_index, is_intermediate_catch};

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

/// An instance end as the engine saw it (#4716): the outcome and the root
/// variables the terminal instance drops from hot state.
#[derive(Clone, Debug, PartialEq)]
pub struct EndedInstance {
    pub instance_key: Key,
    /// The instances that called it, nearest first, as far as they were
    /// resident: deleting the history of any of them deletes this one's too.
    pub ancestors: Vec<Key>,
    /// `true` when it completed, `false` when it was terminated.
    pub completed: bool,
    /// `None` when the payload was spilled off heap at the end.
    pub variables: Option<std::sync::Arc<BTreeMap<String, Value>>>,
}

/// An embeddable BPMN engine instance.
///
/// Holds all state in memory. It is `Send` and contains no threads, locks or I/O,
/// so it can be owned by a single actor/task on a server, wrapped behind an FFI
/// boundary on mobile, or compiled to wasm.
#[derive(Debug, Default)]
pub struct Engine {
    state: State,
    /// Maintained variable-spill candidate set (#3214). Host-side
    /// bookkeeping derived from `state`; never snapshotted.
    spill_index: spill_index::SpillIndex,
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
    /// Leader-local candidate index of the stranded-completion sweep (#3216):
    /// dirty marks from every applied instance event. Never snapshotted.
    stranded_watch: stranded_watch::StrandedWatch,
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
    /// Test-only probe (#3010): the number of map / index entries every
    /// probed read examined (fed by every scan probe). Unlike the scan
    /// counters, a whole-map scan adds the map's size here, so a cost ratchet
    /// over it turns red on any `O(backlog)` read. Never snapshotted; always 0
    /// in production builds.
    #[cfg(test)]
    pub(crate) entries_examined: std::cell::Cell<usize>,
    /// Test-only fault injection (#3010): when set, instance completion and
    /// every [`Engine::instance_resources`] read also scan the whole job map,
    /// so the cost ratchets can prove they turn red on a full-backlog scan.
    #[cfg(test)]
    pub(crate) inject_backlog_scan: std::cell::Cell<bool>,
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
    /// When `true`, every instance end records the root variables it is about
    /// to drop in [`Engine::ended_vars`] (#4716), so a host that keeps no read
    /// model of this partition can still answer an awaited completion. Pure
    /// host-side bookkeeping: never in a snapshot, never affects determinism.
    track_ended_vars: bool,
    /// Instances ended since the last
    /// [`take_ended_vars`](Engine::take_ended_vars).
    ended_vars: Vec<EndedInstance>,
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
    /// Per-command scratch (#3611): the `(instance, element)` completions
    /// whose output mappings a `SignalOutputCommitted` of this command
    /// already applied, consumed by the completion so they apply once.
    preapplied_signal_outputs: std::collections::BTreeSet<(Key, ElementId)>,
    /// Per-command scratch (#3611): the variable records each
    /// `SignalOutputCommitted` of this command applied, by subscription, so
    /// conditional re-evaluation sees them as written.
    committed_signal_outputs: BTreeMap<Key, Vec<Event>>,
    /// The staged signal output plans retained across a staging's commands
    /// (#4064), by recipient subscription. Never persisted: a cold engine
    /// rebuilds a plan once from the pinned environment.
    signal_output_plan_cache: BTreeMap<Key, signal_output_stage::CachedStagePlan>,
    /// Test probe (#4064): how many staged output plans were fully built.
    #[cfg(test)]
    pub(crate) signal_output_plan_builds: std::cell::Cell<usize>,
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
    /// The byte-bounded `BroadcastSignal` chunk being delivered one
    /// recipient at a time (#2584): the fixpoint loop admits its next
    /// recipient at quiescence while the command's measured output is below
    /// the budget. Per-command scratch: cleared by every `plan_command_at`.
    pending_signal_delivery: Option<Box<fanout::PendingSignalDelivery>>,
    /// `(instance_key, element_instance_key)` of the containers whose
    /// `ElementTerminating` a scope-teardown continuation cleared during
    /// this command had already journaled (#3559 review), so the trigger it
    /// clears for does not journal it twice. Per-command scratch: cleared
    /// by every `clear_command_scratch`.
    announced_terminating: BTreeSet<(Key, Key)>,
    /// Open conditional subscriptions grouped by instance, built lazily while a
    /// byte-bounded signal chunk drains (r4908279999), so each recipient's
    /// conditional re-evaluation visits only its own instance's subscriptions
    /// plus any minted after the index (keys are monotonic), never all of them.
    /// Lives for one broadcast's continuation chain: kept across its
    /// `ContinueFanout` commands, dropped by any other command's plan and by
    /// every rejected command (`discard_rejected_command_state`).
    conditional_index: Option<Box<timers_catch::ConditionalIndex>>,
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
    /// Per-command scratch for deferred-start drains (#3645): the measured
    /// `(log length, bytes)` prefix of the command log, so every release in
    /// every quiescent pass serializes only the newly appended suffix
    /// (r4982436137), and the dead entries dropped so far, so one command's
    /// releases share one record cap (r4982436183). Reset by `run_with`.
    deferred_drain_memo: (usize, u64),
    deferred_drain_drops: usize,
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
    /// Set while planning a [`Command::InstallDeployment`] (#2387): the
    /// command journals its install records alone, so the gate-opening
    /// backlog scan and its activation latch wait for the next command.
    /// Per-command scratch, cleared on every exit.
    defer_gate_follow_ons: bool,
    /// #3209: whether a command that leaves a draining process definition
    /// with no live instance finalizes its deletion inline (Zeebe
    /// `finalizeDeletionIfDraining`). True for an in-memory engine, where
    /// every instance is resident. A host that spills instances out of
    /// memory (the storage journal) turns it off: resident state cannot
    /// prove a definition has no cold instance, so the host proposes the
    /// live-gated [`crate::Command::FinalizeResourceDeletion`] instead. A
    /// host setting, never replicated state: every replica of a log runs
    /// the same host.
    inline_drain_finalize: bool,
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
    /// The CURRENT replicated envelope's `boundary-canceling-listeners-v1`
    /// bit (#3464), as last passed to
    /// [`Engine::set_boundary_canceling_listeners`]. `true` for a standalone
    /// engine; a Raft host sets it from every entry, `false` while any member
    /// lacks the capability. Drives the one-time
    /// [`Event::BoundaryCancelingListenersActivated`] latch; the RUNTIME
    /// decision reads only the durable latch once it is recorded.
    boundary_canceling_listeners_envelope: bool,
    /// Element activations each instance has run in the current drain
    /// (#2301): the collector half of the [`step_budget`] kernel, charged by
    /// every activation body and reset by each `run_with`. Transient, never
    /// persisted: derived from the step sequence, so replicas agree.
    activations_this_run: BTreeMap<Key, u32>,
    /// Per-drain cache mapping each instance to the top-level ancestor of its
    /// call tree (#2370), whose counter in `activations_this_run` it shares.
    /// Transient like the counts; reset by each `run_with`.
    budget_roots: BTreeMap<Key, Key>,
    /// The budget root every message-start instance created during this
    /// drain shares (#2391; see [`step_budget::message_start_root`]).
    /// Transient like `budget_roots`; reset by each `run_with`.
    message_start_budget_root: Option<Key>,
    /// The budget semantics the next command is applied under (#2370):
    /// [`BudgetScope::CallTree`] unless a replicated entry stamped by a
    /// pre-#2370 leader says otherwise. Host-set per command from the Raft
    /// entry, never persisted.
    budget_scope: step_budget::BudgetScope,
    /// The input bounds the next command is applied under (#2390; see
    /// [`crate::model::InputBounds`]): `Bounded` unless a replicated entry
    /// written before every member supported them says otherwise. Host-set
    /// per command from the Raft entry, never persisted.
    input_bounds: crate::model::InputBounds,
    /// The per-command fan-out bound the next command is applied under
    /// (#2578; see [`fanout_budget`]): [`fanout_budget::MAX_FANOUT_PER_COMMAND`]
    /// unless a replicated entry written by a pre-#2578 leader says otherwise
    /// (`usize::MAX`, unbounded). Host-set per command from the Raft entry,
    /// never persisted.
    fanout_cap: usize,
    /// Test-only upper bound on [`Self::fanout_cap`] (#2578); `usize::MAX`
    /// in production. Host-local, never persisted.
    fanout_cap_ceiling: usize,
    /// Test-only upper bound on a bounded [`Self::fanout_byte_budget`]
    /// (#3558); `u64::MAX` in production. Host-local, never persisted.
    fanout_byte_budget_ceiling: u64,
    /// The emitted-bytes budget one fan-out chunk is sized under (#2584;
    /// see [`fanout::MAX_FANOUT_EMITTED_BYTES_PER_COMMAND`]): a
    /// `BroadcastSignal` chunk takes only as many recipients as their
    /// payload copies fit, so a large payload broadcast to many catches is
    /// split across journal frames instead of overflowing one. `u64::MAX`
    /// (unbounded) for an entry a pre-#2584 leader wrote. Host-set per
    /// command from the Raft entry, never persisted.
    fanout_byte_budget: u64,
    /// Whether a byte-bounded broadcast chunk tears an interrupting
    /// recipient's oversized call-activity descendants down through their own
    /// chunked-cancel continuations before delivering it (#3049; see
    /// [`fanout_budget::plan_recipient_teardown`]). Off by default: a host
    /// enables it per command only once every replica applies it alike.
    /// Host-set, never persisted.
    fanout_teardown_continuations: bool,
    /// Whether a same-instance scope teardown stages its containers'
    /// `ElementTerminating` announcements within the fan-out byte budget
    /// (#3698) instead of journaling them all in the starting command (the
    /// previous release's emission). On by default; a replicated host sets
    /// it per command from the entry's leader-decided mark, so an unmarked
    /// entry keeps the previous emission on every replica. Host-set, never
    /// persisted.
    scope_teardown_stages: bool,
    /// Whether a scope teardown clears its spent announcement stages
    /// incrementally (#4055) although the partition did not activate
    /// [`SCOPE_TEARDOWN_STAGE_CLEANUP_CAPABILITY`]. On by default; a
    /// replicated host turns it off, so its replicas switch only on the
    /// generic latch. Host-set, never persisted.
    scope_teardown_stage_cleanup: bool,
    /// Whether every ad-hoc container waits for its running tools before it
    /// completes (#4779) although the partition did not activate
    /// [`ADHOC_COMPLETION_WAIT_CAPABILITY`]. On by default; a replicated host
    /// turns it off, so its replicas switch only on the generic latch.
    /// Host-set, never persisted.
    adhoc_completion_waits: bool,
    /// Whether a modification releases the ad-hoc tools it terminates (#4761)
    /// although the partition did not activate
    /// [`ADHOC_TERMINATED_TOOL_RELEASE_CAPABILITY`]. On by default; a
    /// replicated host turns it off, so its replicas switch only on the
    /// generic latch. Host-set, never persisted.
    adhoc_terminated_tool_release: bool,
    /// Whether a compensation throw without an `activityRef` in an event
    /// sub-process also compensates the enclosing scope (#4798) although the
    /// partition did not activate
    /// [`EVENT_SUBPROCESS_ENCLOSING_COMPENSATION_CAPABILITY`]. On by default; a
    /// replicated host turns it off, so its replicas switch only on the
    /// generic latch. Host-set, never persisted.
    event_subprocess_enclosing_compensation: bool,
    /// Whether a BPMN error thrown from a listener job is rejected (#4839)
    /// although the partition did not activate
    /// [`LISTENER_JOB_ERROR_REJECTION_CAPABILITY`]. On by default; a
    /// replicated host turns it off, so its replicas switch only on the
    /// generic latch. Host-set, never persisted.
    listener_job_error_rejection: bool,
    /// Whether an ad-hoc container that cancels its remaining instances runs
    /// its `end` listeners (#4853) although the partition did not activate
    /// [`ADHOC_CANCELLED_END_LISTENERS_CAPABILITY`]. On by default; a
    /// replicated host turns it off, so its replicas switch only on the
    /// generic latch. Host-set, never persisted.
    adhoc_cancelled_end_listeners: bool,
    /// Whether element lifecycle records carry their instant (#4906) although
    /// the partition did not activate
    /// [`ELEMENT_LIFECYCLE_INSTANTS_CAPABILITY`]. On by default; a replicated
    /// host turns it off, so its replicas switch only on the generic latch.
    /// Host-set, never persisted.
    element_lifecycle_instants: bool,
    /// Whether a byte-bounded broadcast may stage an oversized signal
    /// recipient's output across commands (#3611) instead of delivering it
    /// whole in one command (the previous release's emission). On by
    /// default; a replicated host sets it per command from the entry's
    /// leader-decided mark (#4052), so an unmarked entry never journals a
    /// `SignalOutputStaged` a pre-#3611 replica cannot decode. Ignored once
    /// `State::signal_output_staging_latched`. Host-set, never persisted.
    signal_output_staging: bool,
    /// Whether the next command runs the #632 ad-hoc tool-boundary semantics
    /// (`CLUSTER_VERSION` 8): an interrupting boundary on a tool takes over
    /// the tool's execution path (releasing the tool and re-driving the
    /// agent), leaf tools arm their own boundaries, and a tool's boundaries
    /// disarm on completion. `false` keeps the previous release's behaviour
    /// bit-for-bit, so a replicated entry a pre-#632 leader wrote (or one
    /// written before every member supports the semantics) replays
    /// identically on every replica. `true` unless a Raft entry says
    /// otherwise; host-set per command, never persisted.
    adhoc_tool_boundaries: bool,
    /// Whether commands run the #2906 ad-hoc script-tool semantics: a
    /// deployment may carry an inline-FEEL script-task tool, and a job result
    /// of an ad-hoc tool lands in the tool's own scope (the stand-in for
    /// Zeebe's `AD_HOC_SUB_PROCESS_INNER_INSTANCE`), so `outputElement` reads
    /// it. `false` keeps the previous release's behaviour bit-for-bit (a
    /// script-tool deployment is rejected, a tool's job result routes to the
    /// container's flow scope), so a replicated entry written before every
    /// member supports the semantics applies identically on every replica.
    /// `true` unless a Raft entry says otherwise; host-set per command, never
    /// persisted.
    adhoc_script_tools: bool,
    /// Whether an all-duplicate deployment names the definition it reused
    /// on its `DeploymentCreated` (#3080, `CLUSTER_VERSION` 13). `false`
    /// emits the previous release's record bit-for-bit, so a replicated
    /// entry written before every member supports it journals identically on
    /// every replica. `true` unless a Raft entry says otherwise; host-set per
    /// command, never persisted.
    deployment_reused_definition: bool,
    /// Whether an ad-hoc sub-process applies its own `zeebe:output` mappings
    /// when it completes (#4222, `CLUSTER_VERSION` 22). `false` runs the
    /// previous release's completion bit-for-bit (only the output collection
    /// leaves the container), so a replicated entry written before every
    /// member supports it journals identically on every replica. `true`
    /// unless a Raft entry says otherwise; host-set per command, never
    /// persisted.
    adhoc_container_outputs: bool,
    /// Whether the CURRENT command was applied under a replicated envelope
    /// that enables `adhoc-container-outputs-v1` (#4222): the first such
    /// command records [`Event::AdhocContainerOutputsActivated`], the
    /// partition's one-way latch. Host-set per command, never persisted.
    adhoc_container_outputs_envelope: bool,
    /// The capabilities the CURRENT command's replicated envelope activates
    /// (#4237): the first command applied under it records
    /// [`Event::CapabilitiesActivated`] for those not yet activated.
    /// Host-set per command, never persisted.
    capability_activation_envelope: Vec<String>,
    /// Whether configuration commands run the PREVIOUS release's semantics
    /// instead of the #3606 ordered distribution (#3733): `true` emits the
    /// previous release's records bit-for-bit (revision `0`, last-writer-wins
    /// copies), so an entry written before every member supports the
    /// ordering journals identically on every replica. Inverted so the
    /// derived `Default` is the current semantics. `false` unless a Raft
    /// entry says otherwise; host-set per command, never persisted.
    legacy_config_distribution: bool,
    /// Whether a `UserTaskAssigned` event records its `assigned_at` instant
    /// (#3278, the usage ledger's task-user timestamp). `false` keeps the
    /// previous release's event bytes (`assigned_at` omitted, i.e. `0`), so a
    /// replicated entry written before every member supports it journals
    /// identically on every replica. `true` unless a Raft entry says
    /// otherwise; host-set per command, never persisted.
    usage_assigned_at: bool,
    /// Whether jobs resolve their priority as Camunda does before the
    /// partition's activation latch is recorded (#4663). `true` unless the
    /// Raft apply loop says otherwise; never persisted.
    camunda_job_priority: bool,
    /// The per-instance activation budget (#2301). Always
    /// [`step_budget::MAX_ACTIVATIONS_PER_COMMAND`] outside tests: a host
    /// setting would let replicas of one partition diverge.
    activation_budget: u32,
    /// The CURRENT replicated envelope's `message-correlation-ack-v2` bit
    /// (#2037), as last passed to [`Engine::set_message_correlation_ack_v2`].
    /// Drives the one-time [`Event::MessageCorrelationAckV2Activated`]
    /// record; the v2 ack output itself is gated on the durable latch only.
    message_correlation_ack_v2_envelope: bool,
    /// The CURRENT replicated envelope's `subscription-process-id-v1` bit
    /// (#3927), as last passed to [`Engine::set_subscription_process_id`].
    /// A routed opening carries the process id only under this bit or the
    /// durable [`crate::state::State::subscription_process_id_latched`].
    subscription_process_id_envelope: bool,
    /// Whether this engine records the enforcement-policy fence inline
    /// (#3597), see [`Engine::set_enforcement_policy_fence_inline`].
    enforcement_policy_fence_inline: bool,
    /// The CURRENT replicated envelope's `start-dispatch-ack-v1` bit (#2404),
    /// as last passed to [`Engine::set_start_dispatch_ack`]. Drives the
    /// one-time [`Event::StartDispatchAckActivated`] record; the
    /// acknowledgement protocol itself is gated on the durable latch only.
    start_dispatch_ack_envelope: bool,
    /// The CURRENT envelope's start-admission stamp (#2277), as last passed
    /// to [`Engine::set_start_admission_shed`]: while set, engine-internal
    /// starts are withheld as [`start_admission::decide`] rules. Transient
    /// (never snapshotted); the host re-arms it before every apply.
    start_admission_shed: bool,
    /// Start of the log window the drain sweeps (`complete_drained_subprocesses`,
    /// `complete_finished_instances`) derive their touched-instance set from.
    /// `0` for a whole command; advanced to the fire point each time the
    /// fixpoint loop fires the next timer of a batch (#1712), because every
    /// instance touched before that point already swept to a fixpoint at
    /// quiescence, and any later state change to it emits an event carrying
    /// its key into the new window. Keeps an N-timer batch linear instead of
    /// rescanning the growing prefix after every fire. Per-command scratch.
    sweep_from: usize,
    /// Drain candidates of the current sweep window and the child counts of
    /// the instance last swept (#3075), so a per-recipient sweep of a large
    /// instance visits what the recipient changed, not the whole instance.
    /// Per-command scratch.
    drain_watch: drain_watch::DrainWatch,
    /// The plan of each pending staged scope teardown, by its subscription
    /// key (#4799). Derived from the state, never journaled or snapshotted.
    scope_plans: scope_plan::ScopePlans,
    /// Test-only: derive every chunk's plan afresh, to compare the events.
    #[cfg(test)]
    scope_plans_disabled: bool,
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
    /// Create the job of execution listener `index` again, after the incident
    /// of a BPMN error thrown from it was resolved (#4839). See
    /// [`Engine::mint_execution_listener_job`].
    MintExecutionListenerJob {
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
        event_type: crate::model::ListenerEventType,
        index: usize,
        scope: Key,
    },
    /// Re-mint the listener job of a user task's task-listener chain whose
    /// `type` / `retries` expression raised an incident (#1398), or which
    /// threw a BPMN error (#4839).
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
    /// Interrupt the activity `element_instance_key`/`element_id` via the
    /// interrupting timer boundary `boundary_element_id` and take its flow —
    /// queued when the `canceling` task-listener chain the boundary deferred on
    /// drains (#3277). Handled in the drain loop (it needs the log and queue).
    InterruptViaBoundary {
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
        boundary_element_id: String,
    },
    /// Activate one ad-hoc "tool" child: instantiate `element_id` inside the
    /// container's scope, seeded with the agent's `variables`, and mark it active
    /// in the container. Created for each activate-element instruction an ad-hoc
    /// agent job returns (ADR 0023 seam 2).
    ActivateAdHocTool {
        instance_key: Key,
        container_key: Key,
        element_id: String,
        variables: BTreeMap<String, Value>,
        /// The execution path the tool continues (#633); `None` starts one.
        path_root: Option<Key>,
    },
    /// Trigger the compensation of an activated ad-hoc compensation throw tool
    /// (#633). Queued behind its activation, so its `#innerInstance` (where
    /// the handlers run) is live and holds the path's variables.
    AdHocCompensationThrow {
        instance_key: Key,
        element_instance_key: Key,
        element_id: String,
        activity_ref: Option<String>,
        inner_key: Key,
        path_root: Key,
    },
    /// Drop an interrupted ad-hoc tool from its container's active set (#632).
    /// Queued by an interrupting tool boundary whose inner flows continue the
    /// execution path, AFTER the replacement tools' [`Step::ActivateAdHocTool`]s,
    /// so the path is never momentarily empty: a sibling completing in the same
    /// command (a broadcast signal) cannot see the container drained and
    /// re-emit the agent job before the replacement work is counted.
    ReleaseAdHocTool {
        instance_key: Key,
        container_key: Key,
        child_key: Key,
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
    /// `DeleteResource` named a key that is no deployed process definition,
    /// decision requirements graph, form or generic resource (#1954).
    ResourceNotFound { resource_key: Key },
    /// `DeleteResource` named a process definition that still has live
    /// (active, suspended or terminating) instances (#1954; Camunda 8.8
    /// refuses to delete a definition while instances of it are running).
    ResourceHasLiveInstances {
        resource_key: Key,
        live_instances: usize,
    },
    /// A new instance of `resource_key` was refused because a cross-partition
    /// deletion fence is held on it (#2279). Retryable: the deletion either
    /// completes (the definition is then gone) or is rejected and lifts the
    /// fence.
    ResourceDeletionInProgress { resource_key: Key },
    /// #3209: a per-partition copy of a deletion this partition is still
    /// draining (instances of the definition are live here). Deterministic:
    /// the deployment partition's release outbox keeps the copy owed, and
    /// re-delivers it, until this partition has finalized the deletion.
    ResourceDeletionDraining { resource_key: Key },
    /// `EvaluateDecision` referenced a decision (by id or key) that was never
    /// deployed. `reference` describes it (`id 'x'` / `key 123`).
    DecisionNotFound { reference: String },
    /// An identity command (ADR 0071, #2701) was rejected, as Camunda's
    /// identity processor rejects it: `kind` is the rejection class
    /// (`InvalidArgument`, `NotFound` or `AlreadyExists`) and `message`
    /// Camunda's reason.
    IdentityRejected {
        kind: crate::identity::RejectionKind,
        message: String,
    },
    /// A client command was refused by the engine authorization check
    /// (ADR 0071 slice E, #2828) under the replicated enforcement policy:
    /// Camunda's rejection type (`FORBIDDEN` 403, or `NOT_FOUND` 404 for a
    /// tenant check that hides existence) and reason.
    AuthorizationRejected {
        kind: crate::identity::authz::AuthorizationRejectionType,
        message: String,
    },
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
    /// `CreateGlobalTaskListener` named an id that already exists (#3277).
    GlobalTaskListenerAlreadyExists { id: String },
    /// `UpdateGlobalTaskListener` / `DeleteGlobalTaskListener` named an id
    /// that does not exist (#3277).
    GlobalTaskListenerNotFound { id: String },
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
    /// A staged `InstallDeployment` batch would grow its unit past
    /// [`install_stage::MAX_STAGED_INSTALL_BYTES`] (#2387): the unit's
    /// `Commit` re-emits every staged record into one atomic journal frame,
    /// which could not then be persisted or replayed. Nothing is staged.
    StagedInstallTooLarge {
        staged_bytes: u64,
        carried_bytes: u64,
        limit: u64,
    },
    /// `CompleteJob`/`FailJob` referenced a job that has never been activated. A
    /// job must be activated at least once before it can be completed or failed.
    JobNotActivated { job_key: Key },
    /// `ThrowJobError` addressed a listener job, which cannot throw a BPMN
    /// error (#4839; 409, INVALID_STATE). `job_kind` is Camunda's name of it.
    JobKindCannotThrowError {
        job_key: Key,
        job_kind: &'static str,
        job_type: String,
        instance_key: Key,
    },
    /// `CompleteJob` tried to assign a business id to a child (call-activity)
    /// process instance; only root instances accept one (409, INVALID_STATE).
    BusinessIdOnChildInstance { instance_key: Key },
    /// A command carried a business id outside the spec's `BusinessId` range
    /// (1..=[`BUSINESS_ID_MAX_CHARS`] characters) — 400. Enforced in the
    /// engine so every surface (REST, Falcon, wasm) shares one check.
    BusinessIdInvalid { chars: usize },
    /// A command carried a value nested deeper than
    /// [`crate::model::MAX_STORED_VALUE_DEPTH`] — 400. Such a value would be
    /// journaled and then fail to decode on replay (#2390).
    ValueTooDeep { max: usize },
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
    /// The partition's journal is FENCED (#2447): a write it could not journal
    /// left live state ahead of the durable log, so the partition is out of
    /// service until it is rebuilt from disk. Nothing was applied. Environmental
    /// and retryable (503): a healthy replica, or this one once rebuilt, takes
    /// the command.
    PartitionFenced { partition: u64 },
    /// A routed start named a process this partition has no installed
    /// definition for and no deletion tombstone of: the deployment has not
    /// reached this partition yet (#1954). Retryable (503) and deterministic
    /// (not environmental): every replica rejects it alike, the delivery is not
    /// recorded, and the sender re-delivers.
    DefinitionNotYetInstalled { process_id: String },
    /// A routed start dispatch whose sender requires the `start-dispatch-ack-v1`
    /// receipt protocol (#2404) reached a partition whose own latch is not
    /// active: recording it unpinned would let the dedup entry be evicted while
    /// the sender still re-drives it, minting a duplicate instance. Retryable
    /// (503) and deterministic: the delivery is not recorded and the sender
    /// re-drives it until this partition activates the protocol.
    StartDispatchAckPending { delivery_key: Key },
    /// A routed start dispatch reached a partition that sheds engine-internal
    /// starts under disk pressure (#2277). Retryable (503) and deterministic
    /// (the shed stamp is part of the replicated entry): nothing is recorded,
    /// and the sender re-drives the delivery until pressure clears.
    StartAdmissionShed { delivery_key: Key },
}

impl std::fmt::Display for EngineError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            EngineError::JobLeaseMismatch { job_key } => write!(f, "job {job_key} requires the current activation lease token"),
            EngineError::JobUpdateInvalid { job_key, reason } => write!(f, "invalid update for job {job_key}: {reason}"),
            EngineError::AgentInstanceAlreadyExists { element_instance_key, agent_instance_key } => write!(f, "element instance {element_instance_key} is already associated with agent instance {agent_instance_key}"),
            EngineError::AgentInstanceActiveWriter { agent_instance_key, element_instance_key } => write!(f, "agent instance {agent_instance_key} still has an active writer on element instance {element_instance_key}"),
            EngineError::AgentHistoryInvalid { reason } => write!(f, "invalid agent history: {reason}"),
            EngineError::StagedInstallTooLarge {
                staged_bytes,
                carried_bytes,
                limit,
            } => write!(
                f,
                "staged deployment install unit too large: {staged_bytes} staged + {carried_bytes} \
                 carried bytes exceeds the {limit}-byte atomic journal frame budget"
            ),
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
            EngineError::ResourceNotFound { resource_key } => write!(
                f,
                "Expected to delete resource but no resource found with key `{resource_key}`"
            ),
            EngineError::ResourceHasLiveInstances {
                resource_key,
                live_instances,
            } => write!(
                f,
                "Expected to delete process definition with key `{resource_key}` but there \
                 are still {live_instances} running instance(s) of it"
            ),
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
            EngineError::IdentityRejected { message, .. } => write!(f, "{message}"),
            EngineError::AuthorizationRejected { message, .. } => write!(f, "{message}"),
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
            EngineError::GlobalTaskListenerAlreadyExists { id } => {
                write!(f, "a global listener with id '{id}' already exists")
            }
            EngineError::GlobalTaskListenerNotFound { id } => {
                write!(f, "no global listener with id '{id}'")
            }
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
            EngineError::JobKindCannotThrowError {
                job_key,
                job_kind,
                job_type,
                instance_key,
            } => write!(
                f,
                "Cannot throw BPMN error from {job_kind} job with key '{job_key}', type '{job_type}' and processInstanceKey '{instance_key}'"
            ),
            EngineError::BusinessIdOnChildInstance { instance_key } => write!(
                f,
                "cannot assign a business id to process instance {instance_key}: it is a child process instance; a business id can only be assigned to root process instances"
            ),
            EngineError::BusinessIdInvalid { chars } => write!(
                f,
                "invalid business id: must be 1 to {BUSINESS_ID_MAX_CHARS} characters, got {chars}"
            ),
            EngineError::ValueTooDeep { max } => write!(
                f,
                "invalid variables: a value nests deeper than the maximum of {max} levels"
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
            EngineError::PartitionFenced { partition } => {
                write!(
                    f,
                    "partition {partition} is fenced: its journal refused a write, so it \
                     is out of service until rebuilt from disk; retry"
                )
            }
            EngineError::InstanceUnavailable { instance_key } => {
                write!(
                    f,
                    "process instance {instance_key} is temporarily unavailable \
                     (its off-heap state could not be read); retry"
                )
            }
            EngineError::ResourceDeletionInProgress { resource_key } => {
                write!(
                    f,
                    "process definition {resource_key} is being deleted; retry"
                )
            }
            EngineError::ResourceDeletionDraining { resource_key } => {
                write!(
                    f,
                    "process definition {resource_key} is deleted once its running \
                     instances on this partition end"
                )
            }
            EngineError::StartAdmissionShed { delivery_key } => {
                write!(
                    f,
                    "start dispatch {delivery_key} shed: this partition is under disk \
                     pressure and admits no new process instances; retry"
                )
            }
            EngineError::StartDispatchAckPending { delivery_key } => {
                write!(
                    f,
                    "start dispatch {delivery_key} requires the start-dispatch-ack \
                     protocol, not yet active on this partition; retry"
                )
            }
            EngineError::DefinitionNotYetInstalled { process_id } => {
                write!(
                    f,
                    "process {process_id} is not yet installed on this partition; retry"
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
            // A fenced journal (#2447) is local to THIS replica's storage.
            EngineError::PartitionFenced { .. } => true,
            // A rejected identity command is decided from replicated state.
            EngineError::IdentityRejected { .. } => false,
            // So is an authorization rejection (identity state + policy).
            EngineError::AuthorizationRejected { .. } => false,
            // Everything else is a deterministic function of the command and the
            // replicated state: every replica that has applied the same log
            // prefix reaches the same verdict, so the rejection itself is
            // replicated truth.
            EngineError::ProcessNotFound { .. }
            | EngineError::DefinitionNotYetInstalled { .. }
            | EngineError::ResourceDeletionInProgress { .. }
            | EngineError::ResourceDeletionDraining { .. }
            | EngineError::StartDispatchAckPending { .. }
            | EngineError::StartAdmissionShed { .. }
            | EngineError::ProcessDefinitionSuspended { .. }
            | EngineError::DecisionNotFound { .. }
            | EngineError::ResourceNotFound { .. }
            | EngineError::ResourceHasLiveInstances { .. }
            | EngineError::ClusterVariableAlreadyExists { .. }
            | EngineError::MessageAlreadyExists { .. }
            | EngineError::MessageRetryMismatch { .. }
            | EngineError::ClusterVariableNotFound { .. }
            | EngineError::GlobalTaskListenerAlreadyExists { .. }
            | EngineError::GlobalTaskListenerNotFound { .. }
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
            | EngineError::StagedInstallTooLarge { .. }
            | EngineError::JobNotActivated { .. }
            | EngineError::JobKindCannotThrowError { .. }
            | EngineError::BusinessIdOnChildInstance { .. }
            | EngineError::BusinessIdInvalid { .. }
            | EngineError::ValueTooDeep { .. }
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

#[cfg(test)]
mod tests;
