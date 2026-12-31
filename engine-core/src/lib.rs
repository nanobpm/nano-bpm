//! # nanobpmn-engine-core
//!
//! A minimal, embeddable BPMN execution core.
//!
//! The architecture is deliberately modelled on **Camunda 8 (Zeebe)** rather than
//! Camunda 7's Process Virtual Machine, but with all of the distributed-systems
//! machinery removed (no Raft, no partitions, no exporters, no gRPC, no RocksDB).
//! What remains is the part that makes the engine correct and testable:
//!
//! * **Single writer.** All state changes flow through one sequential loop
//!   ([`Engine::apply_command`]). There are no threads, no locks and no
//!   optimistic-locking retries — an entire class of concurrency bugs simply
//!   cannot occur.
//! * **command → event → applier.** A [`Command`] is *decided* by a pure
//!   processor that reads state and produces [`Event`]s plus follow-up work. The
//!   [`state::apply`] function is the **only** code that mutates state. This makes
//!   the engine deterministic: feed the same commands, get the same events.
//! * **Event-sourced & replayable.** Events carry enough information to rebuild
//!   state, so persistence is a caller concern — append the event log anywhere
//!   (in-memory, WAL, `redb`, SQLite) and replay to recover.
//! * **Zero dependencies, `std`-only.** The crate compiles unchanged for servers,
//!   for iOS/Android (embed via FFI, e.g. UniFFI) and for `wasm32`.
//!
//! ## The element lifecycle
//!
//! Every BPMN element instance walks the same state machine, mirroring Zeebe:
//!
//! ```text
//! ACTIVATING -> ACTIVATED -> COMPLETING -> COMPLETED --(take outgoing flow)--> ACTIVATING(next)
//! ```
//!
//! Pass-through elements (start/end events) traverse it in one burst. A
//! [`ElementKind::ServiceTask`] rests in `ACTIVATED` after creating a job and only
//! advances to `COMPLETING` when a [`Command::CompleteJob`] arrives — this is how
//! asynchronous work is modelled without any background thread.
//!
//! ## Example
//!
//! ```
//! use nanobpmn_engine_core::{Command, Engine, ProcessBuilder};
//!
//! let mut engine = Engine::new();
//!
//! let process = ProcessBuilder::new("order")
//!     .start_event("start")
//!     .service_task("charge", "payment")
//!     .end_event("end")
//!     .connect("start", "charge")
//!     .connect("charge", "end")
//!     .build()
//!     .unwrap();
//!
//! engine.apply_command(Command::DeployProcess(process)).unwrap();
//! let events = engine
//!     .apply_command(Command::create_instance("order"))
//!     .unwrap();
//!
//! // The instance is parked on the service task, waiting for its job.
//! let instance_key = events
//!     .iter()
//!     .find_map(|e| e.instance_key())
//!     .unwrap();
//! assert!(!engine.is_completed(instance_key));
//!
//! // A worker activates the job (locking it for 30s of logical time), does the
//! // work, and completes it by key; the token resumes and the instance finishes.
//! let jobs = engine.activate_jobs("payment", "worker-1", 10, 30_000, 0);
//! engine.apply_command(Command::complete_job(jobs[0].key)).unwrap();
//! assert!(engine.is_completed(instance_key));
//! ```

mod agent;
mod caller;
mod cluster_vars;
mod command;
#[cfg(feature = "serde")]
pub mod digest;
mod engine;
mod event;
mod global_listeners;
pub mod identity;
mod json;
mod model;
pub mod model_capability;
mod problem;
mod read_query;
pub mod shared_map;
mod state;
mod temporal;

pub mod bpmn;
pub mod dmn;
// FEEL evaluates untrusted expressions over untrusted data: every operation
// is checked/saturating and every index is a `get`, so no input can panic it
// (#2301). Enforced here so a new unchecked site fails clippy.
#[deny(clippy::arithmetic_side_effects, clippy::indexing_slicing)]
pub mod feel;

pub mod xml;

mod validate;

#[cfg(feature = "ffi")]
pub mod ffi;

/// The `engine-core` crate version, used as a coarse build-identity fingerprint
/// (e.g. stamped into the persisted snapshot envelope header). Distinct from
/// [`SNAPSHOT_FORMAT_VERSION`], which versions the serialized payload shape.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

pub use agent::{
    AgentDefinition, AgentHistoryCommitStatus, AgentHistoryContent, AgentHistoryContentType,
    AgentHistoryIntent, AgentHistoryMetrics, AgentHistoryRecord, AgentHistoryRole,
    AgentHistoryToolCall, AgentHistoryTurn, AgentInstance, AgentInstanceIntent,
    AgentInstanceLimits, AgentInstanceMetrics, AgentInstanceMetricsDelta, AgentInstanceStatus,
    AgentLimitKind, AgentTool, AgentType, AGENT_LIMIT_UNLIMITED,
};
pub use cluster_vars::{
    ClusterVariable, ClusterVariableKind, ClusterVariableState, ScopedRevisions, DEFAULT_TENANT,
};
pub use command::JobActivationOptions;
pub use command::JobAttribution;
#[cfg(feature = "serde")]
pub use command::{form_id_of, form_version_tag_of};
pub use command::{
    ActivateElementInstruction, AncestorScopeInstruction, Command, DecisionReference,
    DeploymentBundle, FormResource, GenericResource, MoveInstruction, MoveSource,
    UserTaskChangeset, VariableInstruction,
};
pub use command::{OrphanIncidentStamp, OrphanKind};
pub use engine::resource_deletion::{fence_frame_command, DeletedResourceKind, ReleaseOutboxEntry};
#[cfg(feature = "serde")]
pub use engine::EngineSnapshot;
pub use engine::STRANDED_AUDIT_BUDGET;
pub use engine::{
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
pub use global_listeners::{
    GlobalListenerSource, GlobalTaskListener, GlobalTaskListenerEventType, GlobalTaskListenerState,
    DEFAULT_GLOBAL_LISTENER_RETRIES,
};
mod lease;
pub use caller::CallerClaims;
pub use engine::exporting_phase::{
    aggregate as aggregate_exporting_phases, applies as exporting_phase_applies,
    compaction_watermark as exporting_compaction_watermark, next_hold as next_exporting_hold,
    AggregatedExportingPhase, ExportingPhase,
};
pub use engine::exporting_record::{
    adopt_engine_revision as adopt_exporting_engine_revision, finish_reseeds,
    record_phase as record_exporting_phase, FinishRoute, PhaseRecord, RecordedPhase, ReseedFinish,
};
pub use engine::install_stage::{
    InstallFragment, InstallStage, MAX_ATOMIC_FRAME_BYTES, MAX_STAGED_INSTALL_BYTES,
};
pub use engine::EndedInstance;
pub use engine::InstallReceipt;
pub use engine::{adhoc_inner_instance_id, PendingDistribution, ADHOC_INNER_INSTANCE_ID_POSTFIX};
pub use engine::{
    check_business_id, message_already_exists_deadline, message_already_exists_key,
    message_already_exists_remaining_ttl, message_retry_mismatch_field, ActivatedJob,
    ActivationHold, ActivationIdentity, Engine, EngineError, BUSINESS_ID_MAX_CHARS,
};
pub use engine::{
    limit_error_message, BudgetScope, ADHOC_CANCELLED_END_LISTENERS_CAPABILITY,
    ADHOC_COMPLETION_WAIT_CAPABILITY, ADHOC_TERMINATED_TOOL_RELEASE_CAPABILITY,
    ELEMENT_LIFECYCLE_INSTANTS_CAPABILITY, ENTRY_OUTPUT_AMPLIFICATION,
    EVENT_SUBPROCESS_ENCLOSING_COMPENSATION_CAPABILITY, LEGACY_FANOUT_BYTE_BUDGET,
    LISTENER_JOB_ERROR_REJECTION_CAPABILITY, MAX_ACTIVATIONS_PER_COMMAND, MAX_ERROR_MESSAGE_LEN,
    MAX_FANOUT_EMITTED_BYTES_PER_COMMAND, MAX_FANOUT_PER_COMMAND, MAX_JOB_TYPE_LENGTH,
    MAX_MULTI_INSTANCE_CARDINALITY, SCOPE_TEARDOWN_STAGE_CLEANUP_CAPABILITY,
    UNBOUNDED_FANOUT_BYTE_BUDGET,
};
pub use engine::{BreakCondition, DebugSession, Replay};
pub use engine::{ColdTopology, NoColdTopology};
#[cfg(feature = "serde")]
pub use event::decode_event_json;
pub use event::Event;
pub use event::EventDecodeError;
pub use event::Record;
#[cfg(feature = "serde")]
pub use event::{
    decode_record_json, encode_record_json, event_api_json, may_be_loss_lifecycle_json,
};
pub use event::{
    DistributionTarget, MessageStartCorrelation, MigratedChildInstance,
    MigratedCompensationSubscription, MigratedElementInstance, MigratedSubscription,
    MigratedSubscriptionTrigger, SubscriptionMigrationAction,
};
pub use feel::FeelError;
#[cfg(feature = "serde")]
pub use model::value_from_json;
pub use model::{
    tool_name_of, tool_properties_of, AdHocActivateElement, AdHocImplementationType,
    AdHocJobResult, AdHocSubProcessDef, AdHocTool, AdHocToolKind, BindingType, BuildError,
    Condition, Element, ElementId, ElementKind, EventSubProcessTrigger, ExecutionListener,
    IncomingFlow, InputBounds, IoMapping, LinkedResource, ListenerEventType, Mapping,
    MultiInstance, ProcessBuilder, ProcessDefinition, SequenceFlow, TaskListener,
    TaskListenerEventType, TaskListenerJobResult, TimerDef, TimerDefKind, UserTaskCorrections,
    UserTaskProps, Value, MAX_STORED_VALUE_DEPTH, TOOL_NAME_PROPERTY, TOOL_PROPERTY_PREFIX,
};
pub use problem::{EngineProblem, ProblemKind};
pub use read_query::ReadQuery;
pub use state::staged_output;
pub use state::{
    activation_order, compose_key, local_of, partition_of, restore_instance_snapshot, stable_hash,
    subscription_partition, AwaitingAck, BufferedMessage, CarriedRow, ConditionalSubscription,
    DeployedProcess, DeployedResource, FanoutContinuation, Incident, IncidentKind, IncidentState,
    InstanceMigrationRecord, InstanceSnapshot, IoMappingRedrive, Job, JobKind, JobSettlement,
    JobSettlementOutcome, JobState, JobTerminalEnd, JoinKey, Key, MessageStartSubscription,
    MessageSubscription, MessageSubscriptionKind, MessageSubscriptionState, MigratedIdentity,
    ProcessInstance, ProcessInstanceState, SecretProvenance, SignalSubscription, StartTimer, State,
    Timer, TimerKind, TimerState, UserTask, UserTaskState, VariablesLostTombstone,
    DEFAULT_JOB_PRIORITY, DEFAULT_JOB_RETRIES, LOCAL_BITS, LOCAL_MASK, MAX_PARTITION_ID,
    PARTITION_BITS, ROUTED_DELIVERY_LEDGER_CAP, SETTLED_JOB_LEDGER_CAP, SETTLED_TOKENS_PER_JOB_CAP,
};
pub use state::{
    coverage_bound, json_str_len, OversizedUsagePage, UsageBucket, UsageLedger, UsageRecord,
    UsageTotals, COVERAGE_UNKNOWN, USAGE_BUCKET_MS, USAGE_METRICS_CAPABILITY,
};
pub use state::{EndedElement, EndedElements, RaftEntryId, ENDED_ELEMENTS_CAP};
