//! Per-partition Raft (stage 3): every partition is a Raft group with a movable
//! leader; a command commits when a quorum of the replica set has the log entry,
//! then applies to the engine. This module wires [openraft] over our existing
//! durable [`Journal`] (the state machine) and — in a later milestone — the
//! Falcon protocol (the network).
//!
//! # Milestone status (RF=1, single voter)
//!
//! This first slice proves the integration end to end for a single-node Raft
//! group: a [`ReplicatedCommand`] flows through `client_write` → the replicated
//! log → [`RaftStateMachine::apply`], which applies it to the partition's
//! [`Journal`] and awaits its durable [`Commit`]. With one voter the quorum is
//! itself, so commit is immediate and the network layer is never exercised.
//!
//! Deliberately **additive**: this does not yet replace the server's
//! [`DeepthiHandle`](crate::deepthi::DeepthiHandle) write path.
//!
//! # Milestone B: crash-durable log (done)
//!
//! [`bootstrap_single_durable`](RaftPartition::bootstrap_single_durable) backs the
//! Raft log with [`RaftLogStore`](crate::raft_logstore::RaftLogStore), an
//! `fsync`-on-append disk log. By the Raft model the **log is the source of
//! truth**: a client-acked command is durable once it is in that log, and a
//! restart replays the durable log back through the (volatile) state machine to
//! reconstruct engine state — so the engine [`Journal`] itself can stay
//! in-memory. [`bootstrap_single`](RaftPartition::bootstrap_single) keeps the
//! original in-memory [`MemLogStore`] for tests that don't need durability.
//!
//! # Milestone C: multi-voter network (done)
//!
//! [`bootstrap_member`](RaftPartition::bootstrap_member) +
//! [`initialize`](RaftPartition::initialize) form an RF>1 group whose replicas
//! exchange AppendEntries/Vote/InstallSnapshot through a
//! [`RaftTransport`](crate::raft_net::RaftTransport) (see [`crate::raft_net`]).
//! The transport is pluggable: the in-process
//! [`LocalCluster`](crate::raft_net::LocalCluster) proves replication + commit
//! across a real 3-voter group, and a falcon-backed carrier mounts the
//! same network onto the cluster WebSocket once the server hosts the Raft groups.
//!
//! # Remaining
//!
//! Leader routing: host the Raft groups in the server, carry the
//! [`RaftTransport`](crate::raft_net::RaftTransport) over the Falcon protocol, and
//! route client writes to the partition leader — replacing the additive
//! [`DeepthiHandle`](crate::deepthi::DeepthiHandle) write path.

// This Raft subsystem (raft / raft_logstore / raft_net) is built up across
// stage-3 milestones and is deliberately *additive*: it is fully exercised by
// its own unit tests but not yet mounted on the server's production write path
// (that lands with leader routing). Until then, several public items are unused
// in a plain `cargo build`, so dead-code is allowed at the module level.
#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::io::Write as _;
use std::ops::RangeBounds;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use nano_server_storage::digest::{ChainDigest, EntryDigest, entry_digest_of};
use nanobpmn_engine_core::{Command, Event};
use openraft::error::{ClientWriteError, RaftError};
use openraft::storage::{
    LogFlushed, LogState, RaftLogReader, RaftLogStorage, RaftStateMachine, Snapshot,
};
use openraft::{
    BasicNode, Config, Entry, EntryPayload, ErrorSubject, ErrorVerb, LogId, Membership,
    OptionalSend, RaftSnapshotBuilder, SnapshotMeta, StorageError, StorageIOError,
    StoredMembership, Vote,
};
use serde::{Deserialize, Serialize};

use crate::deepthi::{DeepthiHandle, LifecycleExclusive, LifecycleShared, SnapshotPublishGuard};
use crate::journal::Journal;
use crate::raft_net::{NullTransport, PartitionNetwork, RaftTransport, SnapshotSendProgress};

/// Raft node id. We key the cluster by the topology's `node_id` (a `u32`),
/// widened to openraft's expected `u64`.
pub type NodeId = u64;

openraft::declare_raft_types!(
    /// The Raft type configuration for a nanobpmn partition group.
    pub RaftConfig:
        D = ReplicatedBatch,
        R = ReplicatedResponse,
        SnapshotData = SnapshotFile,
);

/// The unit replicated through the Raft log: an engine [`Command`] plus the
/// wall-clock `now` the leader stamped it with. Carrying `now` keeps `apply`
/// deterministic across replicas (the engine's time-dependent logic replays
/// identically), so re-applying the log on any replica yields identical state.
///
/// `operation_reference` is the caller's Camunda `operationReference` (#1556):
/// command-envelope metadata the engine stamps on EVERY record the command
/// produces ([`Journal::apply_command_ref_at`](nano_server_storage::journal::Journal::apply_command_ref_at)).
/// Additive on the wire: absent decodes as `None`. A pre-#1556 entry carried
/// the reference NESTED inside the job-mutation / incident-resolution command
/// body (`{"UpdateJobRetries":{…,"operation_reference":N}}`); deserialization
/// promotes that legacy nested value to this envelope field (outer wins) so a
/// retained historical entry re-applied after upgrade keeps its reference.
#[derive(Clone, Debug, Deserialize)]
#[serde(try_from = "ReplicatedCommandWire")]
pub struct ReplicatedCommand {
    pub command: Command,
    pub now: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_reference: Option<i64>,
    /// The command's authenticated caller (#2700, ADR 0071): the claims the
    /// gateway built from the admitted principal, replicated next to the
    /// `operation_reference` so every replica records the same
    /// [`Event::CallerAttributed`](nanobpmn_engine_core::Event::CallerAttributed)
    /// lead record. Additive on the wire: absent (every pre-#2700 entry, and
    /// every engine-generated command) decodes as `None`; omitted when `None`
    /// so an unattributed entry stays byte-identical. The leader keeps it only
    /// while every group member advertises
    /// [`FEATURE_CALLER_ATTRIBUTION`](nano_falcon_protocol::cluster_join::FEATURE_CALLER_ATTRIBUTION)
    /// (an older replica would apply it unattributed and its digest chain
    /// would diverge), and an attributed entry is stamped
    /// [`CLUSTER_VERSION_CALLER_ATTRIBUTION`] so an older binary refuses it on
    /// log reload instead of replaying it unattributed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller: Option<nanobpmn_engine_core::CallerClaims>,
    /// Authoritative live deadlines of soft-activated jobs this command may
    /// terminate by cascade (#1570), resolved on the proposing leader before
    /// entering the Raft log. Additive on the wire: absent decodes as empty,
    /// and omitted when empty so the common path stays byte-identical.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub terminal_deadlines: std::collections::BTreeMap<nanobpmn_engine_core::Key, u64>,
    /// Whether this command may deliver a buffered message to a REMOTE
    /// instance, ack-paced (#1949). Decided once by the proposing leader —
    /// `true` only while every member advertises
    /// [`FEATURE_MESSAGE_CORRELATION_ACK`](nano_falcon_protocol::cluster_join::FEATURE_MESSAGE_CORRELATION_ACK)
    /// — and applied identically on every replica, so a rolling upgrade keeps
    /// the pre-#1949 local-only behaviour everywhere until the group is fully
    /// upgraded. Additive: absent decodes as `false` (the legacy behaviour a
    /// pre-#1949 entry was applied with), omitted when `false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub remote_buffered_delivery: bool,
    /// Whether every member advertises
    /// [`FEATURE_EVENT_GATEWAY_RUNTIME`](nano_falcon_protocol::cluster_join::FEATURE_EVENT_GATEWAY_RUNTIME)
    /// (#2004), decided once by the proposing leader and applied identically
    /// on every replica: the first event-based gateway activation it enables
    /// records the replicated `event-gateway-runtime-v1` latch, before which
    /// the legacy #1676 race runs everywhere. Additive: absent decodes as
    /// `false` (the legacy behaviour), omitted when `false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub event_gateway_runtime: bool,
    /// Whether every member advertises
    /// [`FEATURE_BOUNDARY_CANCELING_LISTENERS`](nano_falcon_protocol::cluster_join::FEATURE_BOUNDARY_CANCELING_LISTENERS)
    /// (#3464), decided once by the proposing leader and applied identically
    /// on every replica: the first interrupting timer boundary it lets defer
    /// behind `canceling` task listeners records the replicated
    /// `boundary-canceling-listeners-v1` latch, before which the boundary
    /// interrupts synchronously everywhere. Additive: absent decodes as
    /// `false` (the previous behaviour), omitted when `false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub boundary_canceling_listeners: bool,
    /// Whether this command may record the one-way
    /// `message-correlation-ack-v2` latch (#2037). Decided once by the
    /// proposing leader — `true` only while every cluster member advertises
    /// [`FEATURE_MESSAGE_CORRELATION_ACK_V2`](nano_falcon_protocol::cluster_join::FEATURE_MESSAGE_CORRELATION_ACK_V2)
    /// — and applied identically on every replica. Additive: absent decodes
    /// as `false`, omitted when `false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub message_correlation_ack_v2: bool,
    /// Whether this command may record the one-way `start-dispatch-ack-v1`
    /// latch (#2404): the rolling-upgrade boundary of the durable
    /// start-dispatch acknowledgement protocol, committed through this log.
    /// Decided once by the proposing leader — `true` only while every cluster
    /// member advertises
    /// [`FEATURE_START_DISPATCH_ACK`](nano_falcon_protocol::cluster_join::FEATURE_START_DISPATCH_ACK)
    /// — and applied identically on every replica. Additive: absent decodes
    /// as `false`, omitted when `false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub start_dispatch_ack: bool,
    /// Whether this entry is applied under the #2390 input bounds
    /// ([`InputBounds::Bounded`](nanobpmn_engine_core::InputBounds)).
    /// Decided once by the proposing leader — `true` only while every cluster
    /// member advertises
    /// [`FEATURE_STORED_VALUE_BOUNDS`](nano_falcon_protocol::cluster_join::FEATURE_STORED_VALUE_BOUNDS)
    /// — and applied as written on every replica; an entry carrying it never
    /// ships to a peer without the capability. Additive: absent (every entry a
    /// previous release wrote) decodes as `false` and applies with the
    /// previous release's limits; omitted when `false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stored_value_bounds: bool,
    /// Whether this entry is applied under the #2608 shared DMN evaluation
    /// budget ([`InputBounds::SharedEvalBudget`](nanobpmn_engine_core::InputBounds)).
    /// Decided once by the proposing leader — `true` only while every
    /// cluster member advertises
    /// [`FEATURE_STORED_VALUE_BOUNDS_V2`](nano_falcon_protocol::cluster_join::FEATURE_STORED_VALUE_BOUNDS_V2),
    /// and only on an entry also marked [`Self::stored_value_bounds`] — and
    /// applied as written on every replica; an entry carrying it never ships
    /// to a peer without the capability. v0.18.0 already applies
    /// `stored_value_bounds` entries, so the #2608 limits need this second
    /// mark to keep a mixed-version cluster from diverging. Additive: absent
    /// decodes as `false`; omitted when `false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stored_value_bounds_v2: bool,
    /// Whether this entry is applied under the #2578 per-command fan-out cap
    /// ([`MAX_FANOUT_PER_COMMAND`](nanobpmn_engine_core::MAX_FANOUT_PER_COMMAND)).
    /// Decided once by the proposing leader — `true` only while every cluster
    /// member advertises
    /// [`FEATURE_FANOUT_BOUNDS`](nano_falcon_protocol::cluster_join::FEATURE_FANOUT_BOUNDS)
    /// — and applied as written on every replica. Additive: absent (every
    /// entry a previous release wrote) decodes as `false` and applies
    /// unbounded, as that release did; omitted when `false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub fanout_bounds: bool,
    /// The proposing leader's disk-pressure start-admission decision (#2277):
    /// `true` withholds the engine-internal starts of this command (message
    /// starts dropped, timer starts held armed, routed start dispatches
    /// refused retryably; see `nanobpmn_engine_core::Engine::set_start_admission_shed`)
    /// while it still advances existing instances. Decided ONCE before the
    /// Raft log — only for a command that can start an instance on the
    /// engine's initiative, only while every member advertises
    /// [`FEATURE_START_ADMISSION_SHED`](nano_falcon_protocol::cluster_join::FEATURE_START_ADMISSION_SHED)
    /// — and applied as written on every replica, so all replicas withhold
    /// the same starts whatever their own disk. Additive: absent decodes as
    /// `false` (admit), omitted when `false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub start_admission_shed: bool,
    /// Whether this entry runs the #632 ad-hoc tool-boundary semantics
    /// ([`Engine::set_adhoc_tool_boundaries`](nanobpmn_engine_core::Engine::set_adhoc_tool_boundaries)):
    /// an interrupting boundary on an ad-hoc tool takes over the tool's
    /// execution path and re-drives the agent, where the previous release
    /// left the dead tool in the container's active set. Decided once by the
    /// proposing leader — `true` only while every member advertises
    /// [`FEATURE_ADHOC_TOOL_BOUNDARIES`](nano_falcon_protocol::cluster_join::FEATURE_ADHOC_TOOL_BOUNDARIES)
    /// — and applied as written on every replica; a marked entry is stamped
    /// [`CLUSTER_VERSION_ADHOC_TOOL_BOUNDARIES`] so an older binary refuses it
    /// on log reload. Additive: absent (every entry a previous release wrote)
    /// decodes as `false` and applies exactly as that release did; omitted
    /// when `false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub adhoc_tool_boundaries: bool,
    /// Whether this entry runs the #2906 ad-hoc script-tool semantics
    /// ([`Engine::set_adhoc_script_tools`](nanobpmn_engine_core::Engine::set_adhoc_script_tools)):
    /// a deployment may carry an inline-FEEL script-task tool, and an ad-hoc
    /// tool's job result lands in the tool's own scope, where the previous
    /// release routed it to the container's flow scope. Decided once by the
    /// proposing leader — `true` only while every member of the group and
    /// cluster advertises
    /// [`FEATURE_ADHOC_SCRIPT_TOOLS`](nano_falcon_protocol::cluster_join::FEATURE_ADHOC_SCRIPT_TOOLS)
    /// — and applied as written on every replica; a marked entry is stamped
    /// [`CLUSTER_VERSION_ADHOC_SCRIPT_TOOLS`] so an older binary refuses it on
    /// log reload. Additive: absent decodes as `false` and applies exactly as
    /// the previous release did; omitted when `false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub adhoc_script_tools: bool,
    /// Whether this entry is applied under the #2584 emitted-bytes bound on
    /// fan-out chunks ([`fanout_byte_budget_for`]): a `BroadcastSignal`
    /// chunk takes only as many recipients as their payload copies fit, so a
    /// large payload broadcast to many catches spans several journal frames.
    /// Decided once by the proposing leader — `true` only while every member
    /// advertises
    /// [`FEATURE_FANOUT_BYTE_BOUNDS`](nano_falcon_protocol::cluster_join::FEATURE_FANOUT_BYTE_BOUNDS)
    /// — and applied as written on every replica; a marked entry is stamped
    /// [`CLUSTER_VERSION_FANOUT_BYTE_BOUNDS`] so an older binary refuses it
    /// on log reload. Additive: absent decodes as `false` and applies
    /// unbounded in bytes, as the previous release did; omitted when `false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub fanout_byte_bounds: bool,
    /// Whether this entry is applied with the #3049 fan-out teardown
    /// continuations
    /// ([`Engine::set_fanout_teardown_continuations`](nanobpmn_engine_core::Engine::set_fanout_teardown_continuations)):
    /// a byte-bounded `BroadcastSignal` chunk tears an interrupting
    /// recipient's oversized call-activity descendants down through
    /// chunked-cancel continuations before delivering it. Decided once by the
    /// proposing leader — `true` only while every member advertises
    /// [`FEATURE_FANOUT_TEARDOWN_CONTINUATIONS`](nano_falcon_protocol::cluster_join::FEATURE_FANOUT_TEARDOWN_CONTINUATIONS)
    /// — and applied as written on every replica; a marked entry is stamped
    /// [`CLUSTER_VERSION_FANOUT_TEARDOWN_CONTINUATIONS`] so an older binary
    /// refuses it on log reload. Additive: absent decodes as `false` and
    /// tears down inline, as the previous release did; omitted when `false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub fanout_teardown_continuations: bool,
    /// Whether this entry names the reused definition on an all-duplicate
    /// deployment's `DeploymentCreated` (#3080,
    /// [`Engine::set_deployment_reused_definition`](nanobpmn_engine_core::Engine::set_deployment_reused_definition)),
    /// where the previous release journals the record without it. Decided
    /// once by the proposing leader — `true` only while every member
    /// advertises
    /// [`FEATURE_DEPLOYMENT_REUSED_DEFINITION`](nano_falcon_protocol::cluster_join::FEATURE_DEPLOYMENT_REUSED_DEFINITION)
    /// — and applied as written on every replica; a marked entry is stamped
    /// [`CLUSTER_VERSION_DEPLOYMENT_REUSED_DEFINITION`] so an older binary
    /// refuses it on log reload. Additive: absent decodes as `false` and
    /// journals exactly as the previous release did; omitted when `false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub deployment_reused_definition: bool,
    /// Whether this configuration entry (a cluster-variable /
    /// global-task-listener create, update or delete) runs the #3606
    /// ordered-distribution semantics (#3733,
    /// [`Engine::set_config_distribution`](nanobpmn_engine_core::Engine::set_config_distribution)):
    /// an authoritative write is revisioned and records a pending
    /// distribution, and a copy is applied only when newer. Decided once by
    /// the proposing leader — `true` only while every member advertises
    /// [`FEATURE_CONFIG_DISTRIBUTION`](nano_falcon_protocol::cluster_join::FEATURE_CONFIG_DISTRIBUTION)
    /// — and applied as written on every replica; a marked entry is stamped
    /// [`CLUSTER_VERSION_CONFIG_DISTRIBUTION`] so an older binary refuses it
    /// on log reload. Additive: absent (an older leader's entry, or a
    /// retained legacy one) decodes as `false` and journals exactly the
    /// previous release's records; omitted when `false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub config_distribution: bool,
    /// Whether this command's routed openings may carry the canonical
    /// subscription's process id (#3927,
    /// [`Engine::set_subscription_process_id`](nanobpmn_engine_core::Engine::set_subscription_process_id)).
    /// Decided once by the proposing leader — `true` only while every member
    /// advertises
    /// [`FEATURE_SUBSCRIPTION_PROCESS_ID_ENVELOPE`](nano_falcon_protocol::cluster_join::FEATURE_SUBSCRIPTION_PROCESS_ID_ENVELOPE)
    /// — and applied as written on every replica. Never set while a binary
    /// that would drop it on decode is a member: such a binary re-encodes its
    /// log without the field, so the committed bytes would diverge (upgrade
    /// harness). Additive: absent decodes as `false`, omitted when `false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub subscription_process_id: bool,
    /// Whether this entry stamps `UserTaskAssigned::assigned_at` (#3278, the
    /// usage ledger's task-user timestamp; see
    /// [`Engine::set_usage_assigned_at`](nanobpmn_engine_core::Engine::set_usage_assigned_at)).
    /// Decided once by the proposing leader — `true` only while every member
    /// of the group and cluster advertises
    /// [`FEATURE_USAGE_METRICS`](nano_falcon_protocol::cluster_join::FEATURE_USAGE_METRICS)
    /// — and applied as written on every replica, so a mixed-version group
    /// journals the legacy timestamp-free assignment on every replica and its
    /// digest chains agree. A marked entry is stamped
    /// [`CLUSTER_VERSION_USAGE_ASSIGNED_AT`] so an older binary refuses it on
    /// log reload. Additive: absent decodes as `false`; omitted when `false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub usage_assigned_at: bool,
    /// Whether a scope teardown this entry starts stages its containers'
    /// `ElementTerminating` announcements within the fan-out byte budget
    /// (#3698,
    /// [`Engine::set_scope_teardown_stages`](nanobpmn_engine_core::Engine::set_scope_teardown_stages)).
    /// Decided once by the proposing leader — `true` only on an entry also
    /// marked `fanout_teardown_continuations`, while every member advertises
    /// [`FEATURE_SCOPE_TEARDOWN_STAGES`](nano_falcon_protocol::cluster_join::FEATURE_SCOPE_TEARDOWN_STAGES)
    /// — and applied as written on every replica; a marked entry is stamped
    /// [`CLUSTER_VERSION_SCOPE_TEARDOWN_STAGES`] so an older binary refuses
    /// it on log reload. Additive: absent decodes as `false` and announces
    /// every container at once, as the previous release did; omitted when
    /// `false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub scope_teardown_stages: bool,
    /// Whether a policy-bearing entry carries the #3455 policy stamp
    /// [`CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY_V2`] (#3597). Not a wire
    /// field of its own: it IS the stamp, decided once by the proposing
    /// leader — `true` only once the partition's replicated downgrade fence
    /// (`EnforcementPolicyFenced`) is applied, which every member then
    /// holds and which peer admission keys on a fence-capable (hence `-v3`)
    /// peer — and recovered from the stamp on decode. Until then a
    /// policy-bearing entry keeps the stamp v0.24.1 reads, so a rolling
    /// upgrade of an enforcing cluster keeps its quorum. Meaningless (and
    /// ignored) on an entry without the policy.
    #[serde(skip)]
    pub enforcement_policy_fenced: bool,
    /// Replicated entry format version (#2284), DERIVED from the command by
    /// [`entry_version_for`] — never chosen by a caller. `1` (absent on the
    /// wire) is the legacy format, byte-identical to pre-#2284 entries.
    /// [`ENTRY_VERSION_DEPLOYMENT_INSTALL`] marks an entry carrying a
    /// [`Command::InstallDeployment`]: deployments now reach every partition
    /// through its own log, and the version is the explicit upgrade boundary.
    /// A version this build does not know, or one that disagrees with its
    /// command, is rejected at decode time (fail closed), never applied with
    /// its semantics guessed. No capability gate or latch.
    #[serde(
        default = "legacy_entry_version",
        skip_serializing_if = "is_legacy_entry_version"
    )]
    pub entry_version: u32,
    /// The activation-budget semantics this entry is applied under (#2370),
    /// stamped by the proposing leader and applied as written on every
    /// replica: the upgrade boundary of the shared call-tree budget.
    ///
    /// The stamp is carried by the command's KEY on the wire, not by an
    /// additive field: a [`BUDGET_SEMANTICS_PER_INSTANCE`] entry carries its
    /// command under `command` (byte-identical to every pre-#2370 entry), a
    /// [`BUDGET_SEMANTICS_CALL_TREE`] entry under [`CALL_TREE_COMMAND_KEY`].
    /// A previous-release decoder ignores unknown fields but REQUIRES
    /// `command`, so it rejects a call-tree entry (fail closed) instead of
    /// silently applying it with per-instance budgets. Old and new members can
    /// therefore never apply the same entry under different semantics. No
    /// capability gate or latch.
    pub budget_semantics: u32,
}

/// Wire key of the command in a [`BUDGET_SEMANTICS_CALL_TREE`] entry (#2370).
/// Deliberately NOT `command`: decoders that predate the call-tree budget
/// require `command` and so fail closed on these entries.
pub const CALL_TREE_COMMAND_KEY: &str = "call_tree_command";

/// Borrowed serialization shape of a [`ReplicatedCommand`]: field order and
/// skip rules match the historical derived encoding, so a per-instance entry
/// is byte-identical to a pre-#2370 one.
#[derive(Serialize)]
struct ReplicatedCommandWireOut<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    command: Option<&'a Command>,
    #[serde(skip_serializing_if = "Option::is_none")]
    call_tree_command: Option<&'a Command>,
    now: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    operation_reference: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    caller: Option<&'a nanobpmn_engine_core::CallerClaims>,
    #[serde(skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    terminal_deadlines: &'a std::collections::BTreeMap<nanobpmn_engine_core::Key, u64>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    remote_buffered_delivery: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    event_gateway_runtime: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    boundary_canceling_listeners: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    message_correlation_ack_v2: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    start_dispatch_ack: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    stored_value_bounds: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    stored_value_bounds_v2: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    fanout_bounds: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    start_admission_shed: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    adhoc_tool_boundaries: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    adhoc_script_tools: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    fanout_byte_bounds: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    fanout_teardown_continuations: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    deployment_reused_definition: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    config_distribution: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    subscription_process_id: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    usage_assigned_at: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    scope_teardown_stages: bool,
    #[serde(skip_serializing_if = "is_base_cluster_version")]
    cluster_version: u32,
    #[serde(skip_serializing_if = "is_legacy_entry_version")]
    entry_version: u32,
}

impl Serialize for ReplicatedCommand {
    /// Fails (rather than writing a guessed shape) on a budget stamp this
    /// build does not know.
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::Error as _;
        let (command, call_tree_command) = match budget_scope_for(self.budget_semantics) {
            Some(nanobpmn_engine_core::BudgetScope::Instance) => (Some(&self.command), None),
            Some(nanobpmn_engine_core::BudgetScope::CallTree) => (None, Some(&self.command)),
            None => {
                return Err(S::Error::custom(format!(
                    "unsupported budget semantics {}",
                    self.budget_semantics
                )));
            }
        };
        ReplicatedCommandWireOut {
            command,
            call_tree_command,
            now: self.now,
            operation_reference: self.operation_reference,
            caller: self.caller.as_ref(),
            terminal_deadlines: &self.terminal_deadlines,
            remote_buffered_delivery: self.remote_buffered_delivery,
            event_gateway_runtime: self.event_gateway_runtime,
            boundary_canceling_listeners: self.boundary_canceling_listeners,
            message_correlation_ack_v2: self.message_correlation_ack_v2,
            start_dispatch_ack: self.start_dispatch_ack,
            stored_value_bounds: self.stored_value_bounds,
            stored_value_bounds_v2: self.stored_value_bounds_v2,
            fanout_bounds: self.fanout_bounds,
            start_admission_shed: self.start_admission_shed,
            adhoc_tool_boundaries: self.adhoc_tool_boundaries,
            adhoc_script_tools: self.adhoc_script_tools,
            fanout_byte_bounds: self.fanout_byte_bounds,
            fanout_teardown_continuations: self.fanout_teardown_continuations,
            deployment_reused_definition: self.deployment_reused_definition,
            config_distribution: self.config_distribution,
            subscription_process_id: self.subscription_process_id,
            usage_assigned_at: self.usage_assigned_at,
            scope_teardown_stages: self.scope_teardown_stages,
            cluster_version: self.cluster_version_latches().stamp(),
            entry_version: self.entry_version,
        }
        .serialize(serializer)
    }
}

/// Budget semantics of a pre-#2370 entry: one activation budget per process
/// instance per drain.
pub const BUDGET_SEMANTICS_PER_INSTANCE: u32 = 1;
/// #2370: one activation budget per call tree per drain.
pub const BUDGET_SEMANTICS_CALL_TREE: u32 = 2;
/// The budget semantics this build's leader stamps into every entry.
pub const BUDGET_SEMANTICS_CURRENT: u32 = BUDGET_SEMANTICS_CALL_TREE;

/// The engine budget scope a stamped `budget_semantics` selects (#2370), or
/// `None` for a value this build does not know. The single mapping used both
/// to validate a decoded entry and to apply it, so the two cannot drift.
pub fn budget_scope_for(budget_semantics: u32) -> Option<nanobpmn_engine_core::BudgetScope> {
    match budget_semantics {
        BUDGET_SEMANTICS_PER_INSTANCE => Some(nanobpmn_engine_core::BudgetScope::Instance),
        BUDGET_SEMANTICS_CALL_TREE => Some(nanobpmn_engine_core::BudgetScope::CallTree),
        _ => None,
    }
}

/// The legacy replicated entry format.
pub const ENTRY_VERSION_LEGACY: u32 = 1;
/// The entry format carrying a [`Command::InstallDeployment`] (#2284).
pub const ENTRY_VERSION_DEPLOYMENT_INSTALL: u32 = 2;
/// The entry format carrying a STAGED [`Command::InstallDeployment`] batch
/// (#2387, a `stage` other than `Publish`). A replica predating staged
/// publication would ignore the stage and publish the batch at once, so it
/// must reject the entry instead (fail closed on the unknown version) rather
/// than diverge from its upgraded peers.
pub const ENTRY_VERSION_STAGED_INSTALL: u32 = 3;
/// The entry format carrying a MARKER-PUBLISHED staged
/// [`Command::InstallDeployment`] batch (#2423, a `Marked*` stage). A
/// replica predating the durable commit marker cannot publish the unit, so
/// it rejects the entry (unknown version) instead of diverging.
pub const ENTRY_VERSION_MARKED_INSTALL: u32 = 4;
/// The entry format carrying a [`Command::InstallDeployment`] batch with a
/// record FRAGMENT (#2420). A replica predating fragmentation would drop the
/// fragment and stage an empty batch, so it rejects the entry (unknown
/// version) instead of diverging.
pub const ENTRY_VERSION_FRAGMENT_INSTALL: u32 = 5;

fn legacy_entry_version() -> u32 {
    ENTRY_VERSION_LEGACY
}

fn is_legacy_entry_version(version: &u32) -> bool {
    *version == ENTRY_VERSION_LEGACY
}

/// The entry format version `command` is replicated under (#2284): the single
/// derivation used both when building an entry and when validating a decoded
/// one, so the two cannot drift.
pub fn entry_version_for(command: &Command) -> u32 {
    match command {
        Command::InstallDeployment {
            fragment: Some(_), ..
        } => ENTRY_VERSION_FRAGMENT_INSTALL,
        Command::InstallDeployment { stage, .. } if stage.is_marked() => {
            ENTRY_VERSION_MARKED_INSTALL
        }
        Command::InstallDeployment { stage, .. } if !stage.is_publish() => {
            ENTRY_VERSION_STAGED_INSTALL
        }
        Command::InstallDeployment { .. } => ENTRY_VERSION_DEPLOYMENT_INSTALL,
        _ => ENTRY_VERSION_LEGACY,
    }
}

/// Extra serialized size of `"call_tree_command"` over `"command"` (#2370).
const CALL_TREE_COMMAND_KEY_EXTRA_BYTES: u64 = 10;

/// Serialized size of `,"entry_version":2` (#2284).
const ENTRY_VERSION_FIELD_BYTES: u64 = 18;

/// Serialized-size estimate of one `terminal_deadlines` entry: a JSON
/// `"<key>":<deadline>,` pair with both numbers at full `u64` width (#1856
/// review). Deliberately an upper bound so batch accounting never undercounts.
const TERMINAL_DEADLINE_ENTRY_BYTES: u64 = 44;

/// Fixed overhead of a non-empty map: `,"terminal_deadlines":{}`.
const TERMINAL_DEADLINES_FIELD_BYTES: u64 = 24;

/// Serialized size of `,"remote_buffered_delivery":true` (#1949).
const REMOTE_BUFFERED_DELIVERY_FIELD_BYTES: u64 = 32;

/// Serialized size of `,"event_gateway_runtime":true` (#2004).
const EVENT_GATEWAY_RUNTIME_FIELD_BYTES: u64 = 29;
/// Serialized size of `,"boundary_canceling_listeners":true,"cluster_version":18`
/// (#3464): the mark plus the cluster version it implies, an upper bound
/// whatever other latch is also set.
const BOUNDARY_CANCELING_LISTENERS_FIELD_BYTES: u64 = 57;
/// Serialized size of `,"message_correlation_ack_v2":true` (#2037).
const MESSAGE_CORRELATION_ACK_V2_FIELD_BYTES: u64 = 34;
/// Serialized size of `,"start_dispatch_ack":true,"cluster_version":1`
/// (#2404): the latch flag plus the cluster version it implies.
const START_DISPATCH_ACK_FIELD_BYTES: u64 = 46;
/// Serialized size of `,"stored_value_bounds":true` (#2390).
const STORED_VALUE_BOUNDS_FIELD_BYTES: u64 = 27;
/// Serialized size of `,"fanout_bounds":true,"cluster_version":5` (#2578):
/// the mark plus the cluster version it implies, an upper bound whatever
/// other latch is also set.
const FANOUT_BOUNDS_FIELD_BYTES: u64 = 41;
/// Serialized size of `,"start_admission_shed":true` (#2277).
const START_ADMISSION_SHED_FIELD_BYTES: u64 = 28;

/// The cluster version of the pre-#2404 protocol: no one-way upgrade latch
/// that this field fences has been committed. Absent on the wire.
pub const CLUSTER_VERSION_BASE: u32 = 0;
/// The cluster version of an entry applied under the committed
/// `start-dispatch-ack-v1` transition (#2404).
pub const CLUSTER_VERSION_START_DISPATCH_ACK: u32 = 1;
/// The cluster version of an entry marked for the #2390 stored-value input
/// bounds. v0.17.0 supports at most [`CLUSTER_VERSION_START_DISPATCH_ACK`]
/// and ignores the unknown `stored_value_bounds` flag, so without this stamp
/// a v0.17.0 binary restarted over a committed-but-unapplied marked entry
/// would replay it under legacy semantics and diverge. Stamping it past that
/// release makes the old decoder fail closed instead.
pub const CLUSTER_VERSION_STORED_VALUE_BOUNDS: u32 = 2;
/// Serialized size of `,"cluster_version":2` when the bounds mark is the
/// only latch that stamps a version (#2390).
const STORED_VALUE_BOUNDS_CLUSTER_VERSION_FIELD_BYTES: u64 = 20;
/// The cluster version of an entry stamped with the #2277 disk-pressure
/// start admission. A binary supporting at most
/// [`CLUSTER_VERSION_STORED_VALUE_BOUNDS`] ignores the unknown
/// `start_admission_shed` flag, so without this stamp it could reload a
/// committed-but-unapplied stamped entry from its own log and start the
/// instances every upgraded replica withholds. Stamping it past that
/// release makes the old decoder fail closed instead (the outbound
/// capability gate protects only replication, not local log recovery).
pub const CLUSTER_VERSION_START_ADMISSION_SHED: u32 = 3;
/// Serialized size of `,"cluster_version":3` when the start-admission stamp
/// is the only latch that stamps a version (#2277).
const START_ADMISSION_SHED_CLUSTER_VERSION_FIELD_BYTES: u64 = 20;
/// Serialized size of `,"stored_value_bounds_v2":true` (#2608). The entry
/// is always also marked `stored_value_bounds`, whose charge already counts
/// the one-digit cluster version.
const STORED_VALUE_BOUNDS_V2_FIELD_BYTES: u64 = 30;
/// The cluster version of an entry marked for the #2608 shared DMN
/// evaluation budget. v0.18.0 supports at most
/// [`CLUSTER_VERSION_STORED_VALUE_BOUNDS`] and ignores the unknown
/// `stored_value_bounds_v2` flag, so without this stamp it would replay a
/// committed-but-unapplied v2 entry under v1 semantics and diverge. Stamping
/// past that release — and past [`CLUSTER_VERSION_START_ADMISSION_SHED`],
/// whose binaries ignore the flag too — makes an old decoder fail closed.
pub const CLUSTER_VERSION_STORED_VALUE_BOUNDS_V2: u32 = 4;
/// The newest committed cluster version this build can apply (#2404).
///
/// Once a cluster-version transition commits, rolling back to an older binary
/// is a downgrade, which nano-bpm does not support: the upgrade boundary is
/// one-way. This build therefore fails closed on an entry stamped with a
/// higher version instead of silently ignoring the unknown latch flag(s) it
/// implies; because Raft log entries are decoded when a node reloads its log,
/// such a node refuses to start with [`cluster_version_error`]'s message.
/// A future one-way latch bumps this and [`ClusterVersionLatches::stamp`] together.
pub const SUPPORTED_CLUSTER_VERSION: u32 = CLUSTER_VERSION_SCOPE_TEARDOWN_STAGES;
/// The cluster version of an entry marked for the #2578 fan-out bounds.
/// A binary supporting at most [`CLUSTER_VERSION_STORED_VALUE_BOUNDS_V2`]
/// ignores the unknown `fanout_bounds` flag, so without this stamp it could
/// reload a committed-but-unapplied marked entry and replay it unbounded and
/// diverge. Stamping it past that release makes the old decoder fail closed
/// instead.
pub const CLUSTER_VERSION_FANOUT_BOUNDS: u32 = 5;
/// The cluster version of an entry carrying its command's caller (#2700).
/// A binary supporting at most [`CLUSTER_VERSION_FANOUT_BOUNDS`] ignores the
/// unknown `caller` member and would journal the command without its
/// `CallerAttributed` lead record, so its Raft entry digest chain would
/// diverge. Stamping it past that release makes the old decoder fail closed
/// on log reload (the outbound capability gate protects only replication).
pub const CLUSTER_VERSION_CALLER_ATTRIBUTION: u32 = 6;
/// The cluster version of an entry carrying the replicated authorization
/// enforcement policy (#2827, ADR 0071 rule 4): an
/// `IdentityCommand::SetEnforcementPolicy`, or an install whose records carry
/// an `IdentityRecord::EnforcementPolicySet` (derived by
/// `Command::carries_enforcement_policy`). This is the `CLUSTER_VERSION`
/// cutover the policy is versioned through: a binary supporting at most
/// [`CLUSTER_VERSION_CALLER_ATTRIBUTION`] refuses the entry on log reload, so
/// once the policy is committed the cluster can only roll forward and a
/// downgraded node refuses to start on that log.
pub const CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY: u32 = 7;
/// The cluster version of an entry marked for the #632 ad-hoc tool-boundary
/// semantics (`adhoc_tool_boundaries`). A binary supporting at most
/// [`CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY`] ignores the unknown flag and
/// would route an interrupting boundary on an ad-hoc tool the previous way
/// (the dead tool stays in the container's active set) where upgraded
/// replicas release it and re-drive the agent. Stamping it past that release
/// makes the old decoder fail closed on log reload (the outbound capability
/// gate protects only replication). Same pattern as ADR 0071's policy cutover.
pub const CLUSTER_VERSION_ADHOC_TOOL_BOUNDARIES: u32 = 8;
/// The cluster version of an entry carrying identity revisions (#2803): a
/// stamped `Command::Identity`, or an install whose records (or fragment)
/// carry them (derived by `Command::carries_identity_revision`). A binary
/// supporting at most [`CLUSTER_VERSION_FANOUT_BYTE_BOUNDS`] would drop
/// the unknown revision fields when reloading a committed-but-unapplied
/// entry and emit different events and digest inputs; the stamp makes it
/// fail closed on log reload instead (the peer capability gate protects only
/// replication).
pub const CLUSTER_VERSION_IDENTITY_REVISION: u32 = 11;
/// Serialized size of `,"cluster_version":11` (#2803): charged whenever an
/// entry carries identity revisions, an upper bound whatever other latch is
/// set.
const IDENTITY_REVISION_CLUSTER_VERSION_FIELD_BYTES: u64 = 21;
/// The cluster version of an entry marked for the #2906 ad-hoc script-tool
/// semantics (`adhoc_script_tools`). A binary supporting at most
/// [`CLUSTER_VERSION_IDENTITY_REVISION`] ignores the unknown flag and would
/// route an ad-hoc tool's job result to the container's flow scope where
/// upgraded replicas land it in the tool's own scope (and cannot decode a
/// script-task tool definition). Stamping it past that release makes the old
/// decoder fail closed on log reload; the outbound capability gate protects
/// replication.
pub const CLUSTER_VERSION_ADHOC_SCRIPT_TOOLS: u32 = 12;
/// The cluster version of an entry marked for the #3080 reused-definition
/// record (`deployment_reused_definition`). A binary supporting at most
/// [`CLUSTER_VERSION_ADHOC_SCRIPT_TOOLS`] ignores the unknown flag and would
/// journal an identical redeployment's `DeploymentCreated` without the
/// reused definition where upgraded replicas name it, so the entry digest
/// chains would diverge. Stamping it past that release makes the old decoder
/// fail closed on log reload; the outbound capability gate protects
/// replication.
pub const CLUSTER_VERSION_DEPLOYMENT_REUSED_DEFINITION: u32 = 13;
/// The cluster version of an entry marked for the #3464 boundary
/// `canceling`-listener deferral (`boundary_canceling_listeners`). A binary
/// supporting at most [`CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY_V2`]
/// ignores the unknown flag and would interrupt a timer boundary
/// synchronously where upgraded replicas defer it behind the resting user
/// tasks' `canceling` listeners, so its journal would diverge after a
/// rollback that reloads a locally persisted entry. Stamping it past that
/// release makes the old decoder fail closed on log reload; the outbound
/// capability gate protects replication only.
pub const CLUSTER_VERSION_BOUNDARY_CANCELING_LISTENERS: u32 = 18;
/// The cluster version of an entry carrying a configuration distribution
/// (#3606, derived by `Command::carries_distribution_revision`): a
/// revisioned distributed cluster-variable / global-listener copy, or a
/// distribution acknowledgement. A binary supporting at most
/// [`CLUSTER_VERSION_BOUNDARY_CANCELING_LISTENERS`] would drop the unknown
/// `revision` when reloading a committed-but-unapplied copy and apply it
/// last-writer-wins (silently losing the ordering), so the stamp makes it
/// fail closed on log reload instead; the outbound capability gate protects
/// only replication. Content-derived, so a legacy entry keeps its stamp.
pub const CLUSTER_VERSION_CONFIG_DISTRIBUTION: u32 = 19;
/// Serialized size of `,"cluster_version":19` (#3606): charged whenever an
/// entry carries a distribution, an upper bound whatever other latch is set.
const CONFIG_DISTRIBUTION_CLUSTER_VERSION_FIELD_BYTES: u64 = 21;
/// Serialized size of `,"subscription_process_id":true` (#3927).
const SUBSCRIPTION_PROCESS_ID_FIELD_BYTES: u64 = 31;
/// Serialized size of `,"config_distribution":true` (#3733); the cluster
/// version it implies is charged with [`CONFIG_DISTRIBUTION_CLUSTER_VERSION_FIELD_BYTES`].
const CONFIG_DISTRIBUTION_FIELD_BYTES: u64 = 27;
/// The cluster version of an entry marked for the #3698 staged scope-teardown
/// announcements (`scope_teardown_stages`). A binary supporting at most
/// [`CLUSTER_VERSION_CONFIG_DISTRIBUTION`] ignores the unknown flag and would
/// journal every container's `ElementTerminating` in the starting command
/// where upgraded replicas stage them within the byte budget, so its journal
/// would diverge. Stamping it past that release makes the old decoder fail
/// closed on log reload; the outbound capability gate protects replication.
pub const CLUSTER_VERSION_SCOPE_TEARDOWN_STAGES: u32 = 20;
/// Serialized size of `,"scope_teardown_stages":true,"cluster_version":20`
/// (#3698): the mark plus the cluster version it implies, an upper bound
/// whatever other latch is also set.
const SCOPE_TEARDOWN_STAGES_FIELD_BYTES: u64 = 50;
/// Serialized size of `,"deployment_reused_definition":true,"cluster_version":13`
/// (#3080): the mark plus the cluster version it implies, an upper bound
/// whatever other latch is also set.
const DEPLOYMENT_REUSED_DEFINITION_FIELD_BYTES: u64 = 57;
/// The cluster version of an entry carrying the replicated authorization
/// enforcement policy, from the release that ENFORCES it per command (#3455).
/// Releases v0.21 through v0.24.1 support at most
/// [`CLUSTER_VERSION_ADHOC_SCRIPT_TOOLS`] and accept the previous policy stamp
/// ([`CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY`]); the pre-enforcement ones
/// among them decode the policy but run no per-command check. Stamping every
/// policy-bearing entry past them makes a node downgraded onto such a log fail
/// closed on log reload instead of applying attributed commands unchecked.
/// Policy-bearing entries committed under the previous stamp still decode
/// here (see [`ClusterVersionLatches::accepts`]).
pub const CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY_V2: u32 = 17;
/// Serialized size of `,"adhoc_script_tools":true,"cluster_version":12`
/// (#2906): the mark plus the cluster version it implies, an upper bound
/// whatever other latch is also set.
const ADHOC_SCRIPT_TOOLS_FIELD_BYTES: u64 = 47;
/// The cluster version of an entry marked `usage_assigned_at` (#3278). A
/// binary supporting at most [`CLUSTER_VERSION_DEPLOYMENT_REUSED_DEFINITION`] ignores
/// the unknown flag and would journal a reloaded committed-but-unapplied
/// assignment without its `assigned_at`, so its event digest would diverge
/// from its upgraded peers'. Stamping it past that release makes the old
/// decoder fail closed on log reload; the outbound capability gate protects
/// replication.
pub const CLUSTER_VERSION_USAGE_ASSIGNED_AT: u32 = 14;
/// Serialized size of `,"usage_assigned_at":true,"cluster_version":14`
/// (#3278): the mark plus the cluster version it implies, an upper bound
/// whatever other latch is also set.
const USAGE_ASSIGNED_AT_FIELD_BYTES: u64 = 46;
/// The cluster version of an entry marked for the #3049 fan-out teardown
/// continuations (`fanout_teardown_continuations`). A binary supporting at
/// most [`CLUSTER_VERSION_USAGE_ASSIGNED_AT`] ignores the unknown flag and
/// would tear an interrupting signal recipient's call-activity descendants
/// down inline in the chunk where upgraded replicas split the teardown into
/// chunked-cancel continuations, so its journal would diverge. Stamping it
/// past that release makes the old decoder fail closed on log reload; the
/// outbound capability gate protects replication.
pub const CLUSTER_VERSION_FANOUT_TEARDOWN_CONTINUATIONS: u32 = 15;
/// Serialized size of
/// `,"fanout_teardown_continuations":true,"cluster_version":15` (#3049): the
/// mark plus the cluster version it implies, an upper bound whatever other
/// latch is also set.
const FANOUT_TEARDOWN_CONTINUATIONS_FIELD_BYTES: u64 = 58;
/// The cluster version of a synchronous message correlation (#3454, derived
/// by `Command::carries_synchronous_correlation`). A binary supporting at most
/// [`CLUSTER_VERSION_FANOUT_TEARDOWN_CONTINUATIONS`] ignores the unknown
/// `synchronous_correlation` field and would authorize a committed-but-
/// unapplied correlation as a publication (`MESSAGE:CREATE`) instead of
/// against the matched process, executing a correlation upgraded replicas
/// refuse. Stamping it past that release makes the old decoder fail closed on
/// log reload; the outbound capability gate protects only replication.
pub const CLUSTER_VERSION_MESSAGE_CORRELATION_AUTHZ: u32 = 16;
/// Serialized size of `,"cluster_version":16` (#3454): charged whenever an
/// entry is a synchronous correlation, an upper bound whatever other latch is
/// set.
const MESSAGE_CORRELATION_AUTHZ_CLUSTER_VERSION_FIELD_BYTES: u64 = 21;
/// Serialized size of `,"adhoc_tool_boundaries":true,"cluster_version":8`
/// (#632): the mark plus the cluster version it implies, an upper bound
/// whatever other latch is also set.
const ADHOC_TOOL_BOUNDARIES_FIELD_BYTES: u64 = 49;
/// The cluster version of an entry carrying a process definition with an
/// `ElementKind::ReceiveTask` (#2751, derived by
/// `Command::carries_receive_task`): a deploy command or an install whose
/// records hold one. A binary supporting at most
/// [`CLUSTER_VERSION_ADHOC_TOOL_BOUNDARIES`] cannot deserialize the variant,
/// so it fails closed on log reload either way: those releases decode the
/// command before checking the version and refuse with an unknown-variant
/// decode error. From this release on the version is checked first, so a
/// later stamp is refused with the operator-readable cluster-version error.
/// Content-derived like the enforcement-policy cutover, so it cannot drift
/// from what the entry carries.
pub const CLUSTER_VERSION_RECEIVE_TASK: u32 = 9;
/// Serialized size of `,"cluster_version":9` (#2751): charged whenever an
/// entry carries a receive task, an upper bound whatever other latch is set.
const RECEIVE_TASK_CLUSTER_VERSION_FIELD_BYTES: u64 = 20;
/// The cluster version of an entry marked for the #2584 emitted-bytes bound
/// on fan-out chunks (`fanout_byte_bounds`). A binary supporting at most
/// [`CLUSTER_VERSION_RECEIVE_TASK`] ignores the unknown flag and
/// would deliver a large-payload broadcast in one chunk where upgraded
/// replicas split it, so its journal would diverge. Stamping it past that
/// release makes the old decoder fail closed on log reload.
pub const CLUSTER_VERSION_FANOUT_BYTE_BOUNDS: u32 = 10;
/// Serialized size of `,"fanout_byte_bounds":true,"cluster_version":10`
/// (#2584): the mark plus the cluster version it implies, an upper bound
/// whatever other latch is also set.
const FANOUT_BYTE_BOUNDS_FIELD_BYTES: u64 = 47;
/// Serialized size of `,"cluster_version":17` (#2827, #3455): charged
/// whenever an entry carries the policy, an upper bound whatever other latch
/// is set.
const AUTHZ_ENFORCEMENT_POLICY_CLUSTER_VERSION_FIELD_BYTES: u64 = 21;
/// Serialized size of `,"cluster_version":6` plus `,"caller":` (#2700): the
/// fixed part of an attributed entry's charge; the claims are measured.
const CALLER_FIELD_BYTES: u64 = 20 + 10;

fn is_base_cluster_version(version: &u32) -> bool {
    *version == CLUSTER_VERSION_BASE
}

/// The one-way latch flags that decide an entry's cluster version (#2404),
/// by name: built once per entry, then used both to stamp it on encode and to
/// validate (and report) the stamp on decode, so the writer and the reader
/// cannot disagree on which flag is which.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ClusterVersionLatches {
    pub start_dispatch_ack: bool,
    pub stored_value_bounds: bool,
    pub start_admission_shed: bool,
    pub stored_value_bounds_v2: bool,
    pub fanout_bounds: bool,
    pub caller_attributed: bool,
    pub enforcement_policy: bool,
    pub adhoc_tool_boundaries: bool,
    pub identity_revision: bool,
    pub adhoc_script_tools: bool,
    pub receive_task: bool,
    pub fanout_byte_bounds: bool,
    pub fanout_teardown_continuations: bool,
    pub deployment_reused_definition: bool,
    pub usage_assigned_at: bool,
    pub synchronous_correlation: bool,
    pub boundary_canceling_listeners: bool,
    pub enforcement_policy_fenced: bool,
    pub distribution_revision: bool,
    pub scope_teardown_stages: bool,
}

impl ClusterVersionLatches {
    /// The cluster version an entry with these latches is stamped with: the
    /// single derivation used when encoding an entry and when validating a
    /// decoded one, so the stamp cannot drift from the flags.
    pub fn stamp(&self) -> u32 {
        if self.scope_teardown_stages {
            // #3698: newer than every latch, so a release that predates the
            // staged announcements refuses a marked entry whatever else it
            // carries.
            CLUSTER_VERSION_SCOPE_TEARDOWN_STAGES
        } else if self.distribution_revision {
            // #3606: a configuration distribution outranks every latch,
            // the boundary deferral and the policy included.
            CLUSTER_VERSION_CONFIG_DISTRIBUTION
        } else if self.boundary_canceling_listeners {
            // #3464: newer than the #3455 policy stamp, so a release that
            // enforces the policy but predates the boundary deferral still
            // refuses a marked entry, policy-bearing or not.
            CLUSTER_VERSION_BOUNDARY_CANCELING_LISTENERS
        } else if self.enforcement_policy && self.enforcement_policy_fenced {
            // #3455: past every release that does not read this stamp, so it
            // refuses the entry on reload. #3597: only once the downgrade
            // fence is applied; until then the pre-#3455 stamp a v0.24.1
            // voter reads, so a rolling upgrade keeps its quorum.
            CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY_V2
        } else {
            self.pre_enforcement_stamp()
        }
    }

    /// The stamp releases before #3455 wrote for a policy-bearing entry
    /// (and this one writes until the #3597 transition), accepted on reload
    /// whatever the entry's fence flag; `None` when the entry carries no
    /// policy (or is stamped past the policy by a newer latch).
    pub fn legacy_stamp(&self) -> Option<u32> {
        (self.enforcement_policy
            && !self.boundary_canceling_listeners
            && !self.distribution_revision
            && !self.scope_teardown_stages)
            .then(|| self.pre_enforcement_stamp())
    }

    /// The #3455 stamp of a policy-bearing entry, accepted on reload whatever
    /// the entry's fence flag (a #3455 release writes it unconditionally);
    /// `None` when the entry carries no policy (or a newer latch stamps it).
    pub fn fenced_stamp(&self) -> Option<u32> {
        (self.enforcement_policy
            && !self.boundary_canceling_listeners
            && !self.distribution_revision
            && !self.scope_teardown_stages)
            .then_some(CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY_V2)
    }

    /// Whether a decoded entry's `found` stamp is legal for these latches:
    /// [`Self::stamp`], [`Self::legacy_stamp`] or [`Self::fenced_stamp`].
    /// The single validation rule.
    pub fn accepts(&self, found: u32) -> bool {
        found == self.stamp()
            || self.legacy_stamp() == Some(found)
            || self.fenced_stamp() == Some(found)
    }

    /// Whether a decoded entry's `found` stamp records the #3597 fence: the
    /// inverse of [`Self::stamp`] for the fence flag.
    pub fn stamp_records_fence(&self, found: u32) -> bool {
        self.fenced_stamp() == Some(found)
    }

    /// The stamp releases before #3455 wrote: the policy ranks between the
    /// caller attribution and the ad-hoc tool boundaries. Still written for
    /// every entry without the policy.
    fn pre_enforcement_stamp(&self) -> u32 {
        if self.synchronous_correlation {
            CLUSTER_VERSION_MESSAGE_CORRELATION_AUTHZ
        } else if self.fanout_teardown_continuations {
            CLUSTER_VERSION_FANOUT_TEARDOWN_CONTINUATIONS
        } else if self.usage_assigned_at {
            CLUSTER_VERSION_USAGE_ASSIGNED_AT
        } else if self.deployment_reused_definition {
            CLUSTER_VERSION_DEPLOYMENT_REUSED_DEFINITION
        } else if self.adhoc_script_tools {
            CLUSTER_VERSION_ADHOC_SCRIPT_TOOLS
        } else if self.identity_revision {
            CLUSTER_VERSION_IDENTITY_REVISION
        } else if self.fanout_byte_bounds {
            CLUSTER_VERSION_FANOUT_BYTE_BOUNDS
        } else if self.receive_task {
            CLUSTER_VERSION_RECEIVE_TASK
        } else if self.adhoc_tool_boundaries {
            CLUSTER_VERSION_ADHOC_TOOL_BOUNDARIES
        } else if self.enforcement_policy {
            CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY
        } else if self.caller_attributed {
            CLUSTER_VERSION_CALLER_ATTRIBUTION
        } else if self.fanout_bounds {
            CLUSTER_VERSION_FANOUT_BOUNDS
        } else if self.stored_value_bounds_v2 {
            CLUSTER_VERSION_STORED_VALUE_BOUNDS_V2
        } else if self.start_admission_shed {
            CLUSTER_VERSION_START_ADMISSION_SHED
        } else if self.stored_value_bounds {
            CLUSTER_VERSION_STORED_VALUE_BOUNDS
        } else if self.start_dispatch_ack {
            CLUSTER_VERSION_START_DISPATCH_ACK
        } else {
            CLUSTER_VERSION_BASE
        }
    }
}

/// The envelope-carried half of an entry's [`ClusterVersionLatches`]: the
/// flags the writer holds on [`ReplicatedCommand`] and the reader takes from
/// the wire. The command-derived half is never passed in; it is recomputed
/// from the command by [`ClusterVersionLatches::derive`] on both sides (#3903).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EnvelopeLatchFlags {
    pub start_dispatch_ack: bool,
    pub stored_value_bounds: bool,
    pub start_admission_shed: bool,
    pub stored_value_bounds_v2: bool,
    pub fanout_bounds: bool,
    pub caller_attributed: bool,
    pub adhoc_tool_boundaries: bool,
    pub adhoc_script_tools: bool,
    pub fanout_byte_bounds: bool,
    pub fanout_teardown_continuations: bool,
    pub deployment_reused_definition: bool,
    pub usage_assigned_at: bool,
    pub boundary_canceling_listeners: bool,
    pub enforcement_policy_fenced: bool,
    pub config_distribution: bool,
    pub scope_teardown_stages: bool,
}

impl ClusterVersionLatches {
    /// The single constructor of an entry's latches, used by the encoder and
    /// the decoder alike (#3903): envelope flags are copied through, and the
    /// command-derived latches are computed from `command` here only, so the
    /// two sides cannot source a latch differently.
    pub fn derive(command: &Command, flags: EnvelopeLatchFlags) -> Self {
        let EnvelopeLatchFlags {
            start_dispatch_ack,
            stored_value_bounds,
            start_admission_shed,
            stored_value_bounds_v2,
            fanout_bounds,
            caller_attributed,
            adhoc_tool_boundaries,
            adhoc_script_tools,
            fanout_byte_bounds,
            fanout_teardown_continuations,
            deployment_reused_definition,
            usage_assigned_at,
            boundary_canceling_listeners,
            enforcement_policy_fenced,
            config_distribution,
            scope_teardown_stages,
        } = flags;
        ClusterVersionLatches {
            start_dispatch_ack,
            stored_value_bounds,
            start_admission_shed,
            stored_value_bounds_v2,
            fanout_bounds,
            caller_attributed,
            adhoc_tool_boundaries,
            adhoc_script_tools,
            fanout_byte_bounds,
            fanout_teardown_continuations,
            deployment_reused_definition,
            usage_assigned_at,
            boundary_canceling_listeners,
            enforcement_policy_fenced,
            enforcement_policy: command.carries_enforcement_policy(),
            identity_revision: command.carries_identity_revision(),
            receive_task: command.carries_receive_task(),
            synchronous_correlation: command.carries_synchronous_correlation(),
            // #3733: a marked configuration entry runs the ordered
            // semantics, which a previous-release binary cannot reproduce.
            distribution_revision: config_distribution || command.carries_distribution_revision(),
            scope_teardown_stages,
        }
    }
}

/// The fail-closed decode error for a committed cluster version this build
/// does not support (#2404).
pub fn cluster_version_error(found: u32) -> String {
    format!(
        "replicated entry carries committed cluster version {found}, but this binary supports \
         at most {SUPPORTED_CLUSTER_VERSION}: the cluster has been upgraded past this release \
         and downgrading is not supported; start a binary at least as new as the one that \
         committed the transition"
    )
}

impl ReplicatedCommand {
    /// This entry's cluster-version latches, by name (#2404).
    fn cluster_version_latches(&self) -> ClusterVersionLatches {
        ClusterVersionLatches::derive(&self.command, self.envelope_latch_flags())
    }

    /// The envelope half of this entry's latches, as written to the wire.
    fn envelope_latch_flags(&self) -> EnvelopeLatchFlags {
        EnvelopeLatchFlags {
            start_dispatch_ack: self.start_dispatch_ack,
            stored_value_bounds: self.stored_value_bounds,
            start_admission_shed: self.start_admission_shed,
            stored_value_bounds_v2: self.stored_value_bounds_v2,
            fanout_bounds: self.fanout_bounds,
            caller_attributed: self.caller.is_some(),
            adhoc_tool_boundaries: self.adhoc_tool_boundaries,
            adhoc_script_tools: self.adhoc_script_tools,
            fanout_byte_bounds: self.fanout_byte_bounds,
            fanout_teardown_continuations: self.fanout_teardown_continuations,
            deployment_reused_definition: self.deployment_reused_definition,
            usage_assigned_at: self.usage_assigned_at,
            boundary_canceling_listeners: self.boundary_canceling_listeners,
            enforcement_policy_fenced: self.enforcement_policy_fenced,
            config_distribution: self.config_distribution,
            scope_teardown_stages: self.scope_teardown_stages,
        }
    }

    /// Approximate serialized size of the whole replicated item — the command
    /// AND its envelope metadata. The single size estimate the propose batcher
    /// uses for `NANOBPMN_RAFT_MAX_ENTRY_BYTES` accounting, so a cascade that
    /// stamps every soft job of a large instance tree is counted (#1856 review).
    pub fn approx_bytes(&self) -> u64 {
        let stamps = match self.terminal_deadlines.len() as u64 {
            0 => 0,
            n => TERMINAL_DEADLINES_FIELD_BYTES + n * TERMINAL_DEADLINE_ENTRY_BYTES,
        };
        let remote = if self.remote_buffered_delivery {
            REMOTE_BUFFERED_DELIVERY_FIELD_BYTES
        } else {
            0
        };
        let gateway = if self.event_gateway_runtime {
            EVENT_GATEWAY_RUNTIME_FIELD_BYTES
        } else {
            0
        };
        let boundary_listeners = if self.boundary_canceling_listeners {
            BOUNDARY_CANCELING_LISTENERS_FIELD_BYTES
        } else {
            0
        };
        let ack_v2 = if self.message_correlation_ack_v2 {
            MESSAGE_CORRELATION_ACK_V2_FIELD_BYTES
        } else {
            0
        };
        let start_ack = if self.start_dispatch_ack {
            START_DISPATCH_ACK_FIELD_BYTES
        } else {
            0
        };
        let bounds = if self.stored_value_bounds && self.start_dispatch_ack {
            // The start-ack charge already counts a one-digit version.
            STORED_VALUE_BOUNDS_FIELD_BYTES
        } else if self.stored_value_bounds {
            STORED_VALUE_BOUNDS_FIELD_BYTES + STORED_VALUE_BOUNDS_CLUSTER_VERSION_FIELD_BYTES
        } else {
            0
        };
        let bounds_v2 = if self.stored_value_bounds_v2 {
            STORED_VALUE_BOUNDS_V2_FIELD_BYTES
        } else {
            0
        };
        let fanout = if self.fanout_bounds {
            FANOUT_BOUNDS_FIELD_BYTES
        } else {
            0
        };
        let shed =
            if self.start_admission_shed && (self.start_dispatch_ack || self.stored_value_bounds) {
                // An earlier latch already charged a one-digit version.
                START_ADMISSION_SHED_FIELD_BYTES
            } else if self.start_admission_shed {
                START_ADMISSION_SHED_FIELD_BYTES + START_ADMISSION_SHED_CLUSTER_VERSION_FIELD_BYTES
            } else {
                0
            };
        let version = if is_legacy_entry_version(&self.entry_version) {
            0
        } else {
            ENTRY_VERSION_FIELD_BYTES
        };
        let budget = if self.budget_semantics == BUDGET_SEMANTICS_PER_INSTANCE {
            0
        } else {
            CALL_TREE_COMMAND_KEY_EXTRA_BYTES
        };
        let policy = if self.command.carries_enforcement_policy() {
            AUTHZ_ENFORCEMENT_POLICY_CLUSTER_VERSION_FIELD_BYTES
        } else {
            0
        };
        let caller = self.caller.as_ref().map_or(0, |caller| {
            CALLER_FIELD_BYTES + serde_json::to_vec(caller).map_or(0, |bytes| bytes.len() as u64)
        });
        let adhoc_boundaries = if self.adhoc_tool_boundaries {
            ADHOC_TOOL_BOUNDARIES_FIELD_BYTES
        } else {
            0
        };
        let identity_revision = if self.command.carries_identity_revision() {
            IDENTITY_REVISION_CLUSTER_VERSION_FIELD_BYTES
        } else {
            0
        };
        let subscription_carried = if self.subscription_process_id {
            SUBSCRIPTION_PROCESS_ID_FIELD_BYTES
        } else {
            0
        };
        let config_mark = if self.config_distribution {
            CONFIG_DISTRIBUTION_FIELD_BYTES
        } else {
            0
        };
        let distribution = if self.cluster_version_latches().distribution_revision {
            CONFIG_DISTRIBUTION_CLUSTER_VERSION_FIELD_BYTES
        } else {
            0
        };
        let adhoc_script = if self.adhoc_script_tools {
            ADHOC_SCRIPT_TOOLS_FIELD_BYTES
        } else {
            0
        };
        let receive_task = if self.command.carries_receive_task() {
            RECEIVE_TASK_CLUSTER_VERSION_FIELD_BYTES
        } else {
            0
        };
        let byte_bounds = if self.fanout_byte_bounds {
            FANOUT_BYTE_BOUNDS_FIELD_BYTES
        } else {
            0
        };
        let teardown = if self.fanout_teardown_continuations {
            FANOUT_TEARDOWN_CONTINUATIONS_FIELD_BYTES
        } else {
            0
        };
        let reused_definition = if self.deployment_reused_definition {
            DEPLOYMENT_REUSED_DEFINITION_FIELD_BYTES
        } else {
            0
        };
        let usage_assigned_at = if self.usage_assigned_at {
            USAGE_ASSIGNED_AT_FIELD_BYTES
        } else {
            0
        };
        let scope_stages = if self.scope_teardown_stages {
            SCOPE_TEARDOWN_STAGES_FIELD_BYTES
        } else {
            0
        };
        let sync_correlation = if self.command.carries_synchronous_correlation() {
            MESSAGE_CORRELATION_AUTHZ_CLUSTER_VERSION_FIELD_BYTES
        } else {
            0
        };
        self.command.approx_bytes()
            + subscription_carried
            + scope_stages
            + distribution
            + config_mark
            + sync_correlation
            + teardown
            + reused_definition
            + usage_assigned_at
            + adhoc_script
            + identity_revision
            + byte_bounds
            + receive_task
            + adhoc_boundaries
            + caller
            + policy
            + stamps
            + remote
            + gateway
            + boundary_listeners
            + ack_v2
            + start_ack
            + bounds
            + bounds_v2
            + fanout
            + shed
            + version
            + budget
    }

    /// Drops the envelope deadline stamps (#1856 review): emitted only while
    /// every member advertises
    /// [`FEATURE_TERMINAL_DEADLINES`](nano_falcon_protocol::cluster_join::FEATURE_TERMINAL_DEADLINES),
    /// because a pre-#1570 replica would silently ignore them and record
    /// `deadline: None` where upgraded replicas record `Some`.
    fn strip_terminal_deadlines(&mut self) {
        self.terminal_deadlines.clear();
    }

    /// Drops the caller (#2700): replicated only while every group member
    /// advertises
    /// [`FEATURE_CALLER_ATTRIBUTION`](nano_falcon_protocol::cluster_join::FEATURE_CALLER_ATTRIBUTION).
    fn strip_caller(&mut self) {
        self.caller = None;
    }

    /// Whether this item needs
    /// [`FEATURE_CANCEL_SUSPENDED_INSTANCE`](nano_falcon_protocol::cluster_join::FEATURE_CANCEL_SUSPENDED_INSTANCE)
    /// on every member (#1863).
    fn terminates_suspended(&self) -> bool {
        matches!(
            self.command,
            Command::CancelInstance {
                terminate_suspended: true,
                ..
            }
        )
    }

    /// Downgrades a SUSPENDED-terminating cancel to the legacy cancel (#1863):
    /// while any member lacks the capability, the leader keeps the pre-#1863
    /// behaviour (a SUSPENDED root is rejected and left SUSPENDED) on EVERY
    /// replica, decided before proposing and carried in the entry.
    fn strip_terminate_suspended(&mut self) {
        if let Command::CancelInstance {
            terminate_suspended,
            ..
        } = &mut self.command
        {
            *terminate_suspended = false;
        }
    }

    /// Enables ack-paced remote buffered delivery for this command (#1949):
    /// called by the propose batcher only once every member advertises
    /// [`FEATURE_MESSAGE_CORRELATION_ACK`](nano_falcon_protocol::cluster_join::FEATURE_MESSAGE_CORRELATION_ACK).
    fn enable_remote_buffered_delivery(&mut self) {
        self.remote_buffered_delivery = true;
    }

    /// Enables the #2004 event-gateway runtime for this command: called by
    /// the propose batcher only once every member advertises
    /// [`FEATURE_EVENT_GATEWAY_RUNTIME`](nano_falcon_protocol::cluster_join::FEATURE_EVENT_GATEWAY_RUNTIME).
    fn enable_event_gateway_runtime(&mut self) {
        self.event_gateway_runtime = true;
    }

    /// Enables the #3464 boundary `canceling`-listener deferral for this
    /// command: called by the propose batcher only once every member
    /// advertises
    /// [`FEATURE_BOUNDARY_CANCELING_LISTENERS`](nano_falcon_protocol::cluster_join::FEATURE_BOUNDARY_CANCELING_LISTENERS).
    fn enable_boundary_canceling_listeners(&mut self) {
        self.boundary_canceling_listeners = true;
    }

    /// Enables the `message-correlation-ack-v2` latch for this command
    /// (#2037): called by the propose batcher only once every member
    /// advertises
    /// [`FEATURE_MESSAGE_CORRELATION_ACK_V2`](nano_falcon_protocol::cluster_join::FEATURE_MESSAGE_CORRELATION_ACK_V2).
    fn enable_message_correlation_ack_v2(&mut self) {
        self.message_correlation_ack_v2 = true;
    }

    /// Enables the `start-dispatch-ack-v1` latch for this command (#2404):
    /// called by the propose batcher only once every member advertises
    /// [`FEATURE_START_DISPATCH_ACK`](nano_falcon_protocol::cluster_join::FEATURE_START_DISPATCH_ACK).
    fn enable_start_dispatch_ack(&mut self) {
        self.start_dispatch_ack = true;
    }

    /// Marks this command for the #2390 input bounds: called by the propose
    /// batcher only once every member advertises
    /// [`FEATURE_STORED_VALUE_BOUNDS`](nano_falcon_protocol::cluster_join::FEATURE_STORED_VALUE_BOUNDS).
    fn enable_stored_value_bounds(&mut self) {
        self.stored_value_bounds = true;
    }

    /// Marks this command for the #2608 shared DMN evaluation budget: called
    /// by the propose batcher only once every member advertises
    /// [`FEATURE_STORED_VALUE_BOUNDS_V2`](nano_falcon_protocol::cluster_join::FEATURE_STORED_VALUE_BOUNDS_V2).
    /// The v2 bounds extend v1, so an entry not marked for v1 is left as is.
    fn enable_stored_value_bounds_v2(&mut self) {
        if self.stored_value_bounds {
            self.stored_value_bounds_v2 = true;
        }
    }

    /// Marks this command for the #2578 fan-out bounds: called by the propose
    /// batcher only once every member advertises
    /// [`FEATURE_FANOUT_BOUNDS`](nano_falcon_protocol::cluster_join::FEATURE_FANOUT_BOUNDS).
    fn enable_fanout_bounds(&mut self) {
        self.fanout_bounds = true;
    }

    /// Marks this command for the #632 ad-hoc tool-boundary semantics: called
    /// by the propose batcher only once every member advertises
    /// [`FEATURE_ADHOC_TOOL_BOUNDARIES`](nano_falcon_protocol::cluster_join::FEATURE_ADHOC_TOOL_BOUNDARIES).
    fn enable_adhoc_tool_boundaries(&mut self) {
        self.adhoc_tool_boundaries = true;
    }

    /// Marks this command for the #2906 ad-hoc script-tool semantics: called
    /// by the propose batcher only once every member advertises
    /// [`FEATURE_ADHOC_SCRIPT_TOOLS`](nano_falcon_protocol::cluster_join::FEATURE_ADHOC_SCRIPT_TOOLS).
    fn enable_adhoc_script_tools(&mut self) {
        self.adhoc_script_tools = true;
    }

    /// Marks this command for the #2584 emitted-bytes bound on fan-out
    /// chunks: called by the propose batcher only once every member
    /// advertises
    /// [`FEATURE_FANOUT_BYTE_BOUNDS`](nano_falcon_protocol::cluster_join::FEATURE_FANOUT_BYTE_BOUNDS).
    fn enable_fanout_byte_bounds(&mut self) {
        self.fanout_byte_bounds = true;
    }

    /// Marks this command for the #3049 fan-out teardown continuations:
    /// called by the propose batcher only once every member advertises
    /// [`FEATURE_FANOUT_TEARDOWN_CONTINUATIONS`](nano_falcon_protocol::cluster_join::FEATURE_FANOUT_TEARDOWN_CONTINUATIONS).
    fn enable_fanout_teardown_continuations(&mut self) {
        self.fanout_teardown_continuations = true;
    }

    /// Marks this command for the #3698 staged scope-teardown announcements:
    /// called by the propose batcher only once every member advertises
    /// [`FEATURE_SCOPE_TEARDOWN_STAGES`](nano_falcon_protocol::cluster_join::FEATURE_SCOPE_TEARDOWN_STAGES).
    /// Only an entry already marked for the #3049 teardown continuations is
    /// marked (an unsplit teardown never stages), so every other entry's
    /// stamp is unchanged.
    fn enable_scope_teardown_stages(&mut self) {
        if self.fanout_teardown_continuations {
            self.scope_teardown_stages = true;
        }
    }

    /// Marks this command for the #3080 reused-definition record: called by
    /// the propose batcher only once every member advertises
    /// [`FEATURE_DEPLOYMENT_REUSED_DEFINITION`](nano_falcon_protocol::cluster_join::FEATURE_DEPLOYMENT_REUSED_DEFINITION).
    fn enable_deployment_reused_definition(&mut self) {
        self.deployment_reused_definition = true;
    }

    /// Marks a configuration command for the #3606 ordered-distribution
    /// semantics (#3733): called by the propose batcher only once every
    /// member advertises
    /// [`FEATURE_CONFIG_DISTRIBUTION`](nano_falcon_protocol::cluster_join::FEATURE_CONFIG_DISTRIBUTION).
    /// Every other command is left unmarked, so its stamp is unchanged.
    fn enable_config_distribution(&mut self) {
        if self.command.is_config_lifecycle() {
            self.config_distribution = true;
        }
    }

    /// Marks this command to let routed openings carry the canonical
    /// subscription's process id (#3927): called by the propose batcher only
    /// once every member advertises
    /// [`FEATURE_SUBSCRIPTION_PROCESS_ID_ENVELOPE`](nano_falcon_protocol::cluster_join::FEATURE_SUBSCRIPTION_PROCESS_ID_ENVELOPE).
    fn enable_subscription_process_id(&mut self) {
        self.subscription_process_id = true;
    }

    /// Marks this command to stamp `UserTaskAssigned::assigned_at` (#3278):
    /// called by the propose batcher only once every member advertises
    /// [`FEATURE_USAGE_METRICS`](nano_falcon_protocol::cluster_join::FEATURE_USAGE_METRICS).
    fn enable_usage_assigned_at(&mut self) {
        self.usage_assigned_at = true;
    }

    /// Stamps a policy-bearing entry with the #3455 policy stamp (#3597):
    /// called by the propose batcher only once the partition's replicated
    /// `EnforcementPolicyFenced` state is applied (#3597 review).
    fn enable_enforcement_policy_fenced(&mut self) {
        self.enforcement_policy_fenced = true;
    }

    /// The engine fan-out emitted-bytes budget this entry is applied under
    /// (#2584): the single mapping from the wire mark, used by every apply
    /// path.
    pub fn fanout_byte_budget(&self) -> u64 {
        fanout_byte_budget_for(self.fanout_byte_bounds)
    }

    /// The engine fan-out cap this entry is applied under (#2578): the single
    /// mapping from the wire mark, used by every apply path.
    pub fn fanout_cap(&self) -> usize {
        fanout_cap_for(self.fanout_bounds)
    }

    /// Stamps the disk-pressure start-admission decision (#2277) when this
    /// command can start an instance on the engine's initiative: called by
    /// the propose batcher only while this node is degraded and every member
    /// advertises
    /// [`FEATURE_START_ADMISSION_SHED`](nano_falcon_protocol::cluster_join::FEATURE_START_ADMISSION_SHED).
    /// Any other command keeps its byte-identical legacy entry.
    fn shed_engine_starts(&mut self) {
        if nanobpmn_engine_core::Engine::command_may_start_instances(&self.command) {
            self.start_admission_shed = true;
        }
    }

    /// The engine input bounds this entry is applied under (#2390, #2608):
    /// the single mapping from the wire marks, used by every apply path.
    pub fn input_bounds(&self) -> nanobpmn_engine_core::InputBounds {
        input_bounds_for(self.stored_value_bounds, self.stored_value_bounds_v2)
    }
}

/// Raw wire shape of a [`ReplicatedCommand`], used to lift the legacy nested
/// `operation_reference` out of the command body (see the type docs).
#[derive(Deserialize)]
struct ReplicatedCommandWire {
    /// A per-instance-budget entry's command (#2370). Held raw and decoded
    /// only after the cluster-version check (#2751), so an entry from a newer
    /// cluster carrying a command variant this build does not know is refused
    /// with the cluster-version error, not an unknown-variant decode error.
    #[serde(default)]
    command: Option<serde_json::Value>,
    /// A call-tree-budget entry's command (#2370, [`CALL_TREE_COMMAND_KEY`]).
    #[serde(default)]
    call_tree_command: Option<serde_json::Value>,
    now: u64,
    #[serde(default)]
    operation_reference: Option<i64>,
    #[serde(default)]
    caller: Option<nanobpmn_engine_core::CallerClaims>,
    #[serde(default)]
    terminal_deadlines: std::collections::BTreeMap<nanobpmn_engine_core::Key, u64>,
    #[serde(default)]
    remote_buffered_delivery: bool,
    #[serde(default)]
    event_gateway_runtime: bool,
    #[serde(default)]
    boundary_canceling_listeners: bool,
    #[serde(default)]
    message_correlation_ack_v2: bool,
    #[serde(default)]
    start_dispatch_ack: bool,
    #[serde(default)]
    stored_value_bounds: bool,
    #[serde(default)]
    stored_value_bounds_v2: bool,
    #[serde(default)]
    fanout_bounds: bool,
    #[serde(default)]
    start_admission_shed: bool,
    #[serde(default)]
    adhoc_tool_boundaries: bool,
    #[serde(default)]
    adhoc_script_tools: bool,
    #[serde(default)]
    fanout_byte_bounds: bool,
    #[serde(default)]
    fanout_teardown_continuations: bool,
    #[serde(default)]
    deployment_reused_definition: bool,
    #[serde(default)]
    config_distribution: bool,
    #[serde(default)]
    subscription_process_id: bool,
    #[serde(default)]
    usage_assigned_at: bool,
    #[serde(default)]
    scope_teardown_stages: bool,
    /// Committed cluster version (#2404); absent decodes as the base version.
    #[serde(default)]
    cluster_version: u32,
    #[serde(default = "legacy_entry_version")]
    entry_version: u32,
}

/// A [`Command`] plus any legacy (pre-#1556) `operation_reference` that was
/// nested inside its variant body. Deserialized via a JSON value so the nested
/// key can be inspected for EVERY variant (fail-safe: any variant that ever
/// carried the field is promoted, not just a hand-maintained list).
struct LegacyCommand {
    command: Command,
    nested_reference: Option<i64>,
}

impl<'de> Deserialize<'de> for LegacyCommand {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error as _;
        let mut value = serde_json::Value::deserialize(deserializer)?;
        let nested_reference = match value
            .as_object_mut()
            .and_then(|tagged| tagged.values_mut().next())
            .and_then(serde_json::Value::as_object_mut)
            .and_then(|body| body.remove("operation_reference"))
        {
            None | Some(serde_json::Value::Null) => None,
            Some(v) => Some(serde_json::from_value::<i64>(v).map_err(D::Error::custom)?),
        };
        let command = serde_json::from_value(value).map_err(D::Error::custom)?;
        Ok(Self {
            command,
            nested_reference,
        })
    }
}

impl TryFrom<ReplicatedCommandWire> for ReplicatedCommand {
    type Error = String;

    /// Fails closed on an entry format this build does not know, or one whose
    /// version disagrees with its command (#2284).
    fn try_from(wire: ReplicatedCommandWire) -> Result<Self, String> {
        // #2370: the command's key IS the budget stamp; exactly one is legal.
        let (raw_command, budget_semantics) = match (wire.command, wire.call_tree_command) {
            (Some(c), None) => (c, BUDGET_SEMANTICS_PER_INSTANCE),
            (None, Some(c)) => (c, BUDGET_SEMANTICS_CALL_TREE),
            (None, None) => {
                return Err(format!(
                    "replicated entry carries neither `command` nor `{CALL_TREE_COMMAND_KEY}`"
                ));
            }
            (Some(_), Some(_)) => {
                return Err(format!(
                    "replicated entry carries both `command` and `{CALL_TREE_COMMAND_KEY}`"
                ));
            }
        };
        // #2404: a cluster version past this build means the cluster was
        // upgraded beyond it; refuse (downgrade unsupported) rather than
        // ignore the latch flags this build does not know.
        if wire.cluster_version > SUPPORTED_CLUSTER_VERSION {
            return Err(cluster_version_error(wire.cluster_version));
        }
        let legacy_command: LegacyCommand =
            serde_json::from_value(raw_command).map_err(|e| e.to_string())?;
        // #2608: the v2 bounds extend v1; a v2 mark without v1 is a shape
        // no leader writes, so refuse it rather than guess its semantics.
        if wire.stored_value_bounds_v2 && !wire.stored_value_bounds {
            return Err("replicated entry carries `stored_value_bounds_v2` without \
                        `stored_value_bounds`"
                .to_string());
        }
        let latches = ClusterVersionLatches::derive(
            &legacy_command.command,
            EnvelopeLatchFlags {
                start_dispatch_ack: wire.start_dispatch_ack,
                stored_value_bounds: wire.stored_value_bounds,
                start_admission_shed: wire.start_admission_shed,
                stored_value_bounds_v2: wire.stored_value_bounds_v2,
                fanout_bounds: wire.fanout_bounds,
                caller_attributed: wire.caller.is_some(),
                adhoc_tool_boundaries: wire.adhoc_tool_boundaries,
                adhoc_script_tools: wire.adhoc_script_tools,
                fanout_byte_bounds: wire.fanout_byte_bounds,
                fanout_teardown_continuations: wire.fanout_teardown_continuations,
                deployment_reused_definition: wire.deployment_reused_definition,
                usage_assigned_at: wire.usage_assigned_at,
                boundary_canceling_listeners: wire.boundary_canceling_listeners,
                // Recovered from the stamp below, so it does not decide it.
                enforcement_policy_fenced: false,
                config_distribution: wire.config_distribution,
                scope_teardown_stages: wire.scope_teardown_stages,
            },
        );
        if !latches.accepts(wire.cluster_version) {
            let expected_cluster_version = latches.stamp();
            return Err(format!(
                "replicated entry cluster version {} does not match its latch flags \
                 (expected {expected_cluster_version})",
                wire.cluster_version
            ));
        }
        let enforcement_policy_fenced = latches.stamp_records_fence(wire.cluster_version);
        let nested_reference = legacy_command.nested_reference;
        let command = legacy_command.command;
        let expected = entry_version_for(&command);
        if wire.entry_version != expected {
            return Err(format!(
                "replicated entry version {} does not match its `{}` command (expected {expected}; \
                 this build supports versions {ENTRY_VERSION_LEGACY}..={ENTRY_VERSION_FRAGMENT_INSTALL})",
                wire.entry_version,
                command.kind()
            ));
        }
        Ok(Self {
            command,
            now: wire.now,
            operation_reference: wire.operation_reference.or(nested_reference),
            caller: wire.caller,
            terminal_deadlines: wire.terminal_deadlines,
            remote_buffered_delivery: wire.remote_buffered_delivery,
            event_gateway_runtime: wire.event_gateway_runtime,
            boundary_canceling_listeners: wire.boundary_canceling_listeners,
            message_correlation_ack_v2: wire.message_correlation_ack_v2,
            start_dispatch_ack: wire.start_dispatch_ack,
            stored_value_bounds: wire.stored_value_bounds,
            stored_value_bounds_v2: wire.stored_value_bounds_v2,
            fanout_bounds: wire.fanout_bounds,
            start_admission_shed: wire.start_admission_shed,
            adhoc_tool_boundaries: wire.adhoc_tool_boundaries,
            adhoc_script_tools: wire.adhoc_script_tools,
            fanout_byte_bounds: wire.fanout_byte_bounds,
            fanout_teardown_continuations: wire.fanout_teardown_continuations,
            deployment_reused_definition: wire.deployment_reused_definition,
            config_distribution: wire.config_distribution,
            subscription_process_id: wire.subscription_process_id,
            usage_assigned_at: wire.usage_assigned_at,
            scope_teardown_stages: wire.scope_teardown_stages,
            enforcement_policy_fenced,
            entry_version: wire.entry_version,
            budget_semantics,
        })
    }
}

impl ReplicatedCommand {
    /// A replicated command without an `operationReference`.
    pub fn new(command: Command, now: u64) -> Self {
        Self {
            entry_version: entry_version_for(&command),
            command,
            now,
            operation_reference: None,
            caller: None,
            terminal_deadlines: std::collections::BTreeMap::new(),
            remote_buffered_delivery: false,
            event_gateway_runtime: false,
            boundary_canceling_listeners: false,
            message_correlation_ack_v2: false,
            start_dispatch_ack: false,
            stored_value_bounds: false,
            stored_value_bounds_v2: false,
            fanout_bounds: false,
            start_admission_shed: false,
            adhoc_tool_boundaries: false,
            adhoc_script_tools: false,
            fanout_byte_bounds: false,
            fanout_teardown_continuations: false,
            deployment_reused_definition: false,
            config_distribution: false,
            subscription_process_id: false,
            usage_assigned_at: false,
            scope_teardown_stages: false,
            enforcement_policy_fenced: false,
            budget_semantics: BUDGET_SEMANTICS_CURRENT,
        }
    }
}

/// The engine fan-out cap a replicated entry's `fanout_bounds` mark selects
/// (#2578): the cap when marked, else unbounded, exactly as the previous
/// release ran it.
pub fn fanout_cap_for(fanout_bounds: bool) -> usize {
    if fanout_bounds {
        nanobpmn_engine_core::MAX_FANOUT_PER_COMMAND
    } else {
        usize::MAX
    }
}

/// The engine fan-out emitted-bytes budget a replicated entry's
/// `fanout_byte_bounds` mark selects (#2584): the budget when marked, else
/// unbounded, exactly as the previous release ran it.
pub fn fanout_byte_budget_for(fanout_byte_bounds: bool) -> u64 {
    if fanout_byte_bounds {
        nanobpmn_engine_core::MAX_FANOUT_EMITTED_BYTES_PER_COMMAND
    } else {
        nanobpmn_engine_core::LEGACY_FANOUT_BYTE_BUDGET
    }
}

/// The engine input bounds a replicated entry's marks select (#2390,
/// #2608): unmarked entries (every pre-v0.18.0 release's) keep the legacy
/// limits on every replica, and `stored_value_bounds`-only entries (what
/// v0.18.0 writes and applies) keep its limits.
pub fn input_bounds_for(
    stored_value_bounds: bool,
    stored_value_bounds_v2: bool,
) -> nanobpmn_engine_core::InputBounds {
    if stored_value_bounds && stored_value_bounds_v2 {
        nanobpmn_engine_core::InputBounds::SharedEvalBudget
    } else if stored_value_bounds {
        nanobpmn_engine_core::InputBounds::Bounded
    } else {
        nanobpmn_engine_core::InputBounds::Legacy
    }
}

/// Process-global net-live count of [`ReplicatedBatch`] instances. Every batch
/// carries a [`BatchLiveGuard`] that increments this on construction (leader
/// propose), deserialization (receive path — via serde's `default` for the
/// skipped field) and clone, and decrements it on drop. Published to
/// `nanobpm_raft_live_batches`.
///
/// This is the **replication-window occupancy** gauge. At idle it plateaus at
/// roughly `retained_log_streams × KEEP_LOGS` (openraft retains the recent,
/// non-purged tail of each replicated log in memory to catch up lagging
/// replicas without a fresh snapshot install). That retention lives *outside*
/// [`RaftLogStore`](crate::raft_logstore::RaftLogStore) (which demotes its own
/// copies to disk), so it is invisible to `nanobpm_raft_log_ram_bytes`. This
/// gauge (with [`LIVE_BATCH_BYTES`]) makes the retention legible: a bounded,
/// throughput-proportional plateau — **accounted replication state, not a
/// leak**.
pub static LIVE_BATCHES: AtomicI64 = AtomicI64::new(0);

/// Process-global net-live sum of the exact serialized byte size of every live
/// [`ReplicatedBatch`], published to `nanobpm_raft_live_batch_bytes`. Each
/// guard carries its batch's size (computed once, zero-alloc, via
/// [`serialized_len`]) and adds/subtracts it here on construct/clone/drop, so
/// this is the true resident byte footprint of the live batch population
/// regardless of *which* structure (ours or openraft's) retains them. This is
/// the byte magnitude of the replication-window retention counted by
/// [`LIVE_BATCHES`]; under fat coalesced payloads it dominates resident heap yet
/// stays bounded by the keep window.
pub static LIVE_BATCH_BYTES: AtomicI64 = AtomicI64::new(0);

/// The current net-live [`ReplicatedBatch`] count (see [`LIVE_BATCHES`]).
pub fn live_batches() -> i64 {
    LIVE_BATCHES.load(Ordering::Relaxed)
}

/// The current net-live [`ReplicatedBatch`] byte footprint (see
/// [`LIVE_BATCH_BYTES`]).
pub fn live_batch_bytes() -> i64 {
    LIVE_BATCH_BYTES.load(Ordering::Relaxed)
}

/// The exact JSON-serialized byte length of `value`, computed without
/// allocating an output buffer (a counting [`std::io::Write`] sink). Used to
/// size a batch's payload for [`LIVE_BATCH_BYTES`] once, at construction /
/// deserialization.
fn serialized_len<T: Serialize>(value: &T) -> u64 {
    #[derive(Default)]
    struct Counter(u64);
    impl std::io::Write for Counter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0 += buf.len() as u64;
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut c = Counter::default();
    // Serialization of a well-formed value never fails against an infallible
    // writer; fall back to 0 rather than panic on the metrics path.
    match serde_json::to_writer(&mut c, value) {
        Ok(()) => c.0,
        Err(_) => 0,
    }
}

/// RAII guard that keeps [`LIVE_BATCHES`]/[`LIVE_BATCH_BYTES`] in step with the
/// count and byte footprint of live [`ReplicatedBatch`] values. `bytes` is this
/// batch's serialized size, so `Clone` re-adds it and `Drop` subtracts exactly
/// the same amount.
#[derive(Debug)]
pub struct BatchLiveGuard {
    bytes: u64,
}

impl BatchLiveGuard {
    fn with_bytes(bytes: u64) -> Self {
        LIVE_BATCHES.fetch_add(1, Ordering::Relaxed);
        LIVE_BATCH_BYTES.fetch_add(bytes as i64, Ordering::Relaxed);
        BatchLiveGuard { bytes }
    }
}

impl Default for BatchLiveGuard {
    // Constructs a zero-byte guard; real construction/deserialization paths size
    // the guard explicitly (`ReplicatedBatch::new`/its `Deserialize` impl).
    fn default() -> Self {
        Self::with_bytes(0)
    }
}

impl Clone for BatchLiveGuard {
    // A cloned batch is a distinct live value with the same footprint, so its
    // guard must re-register both count and bytes (the derived clone would copy
    // the fields without counting, driving the gauges negative on drop).
    fn clone(&self) -> Self {
        Self::with_bytes(self.bytes)
    }
}

impl Drop for BatchLiveGuard {
    fn drop(&mut self) {
        LIVE_BATCHES.fetch_sub(1, Ordering::Relaxed);
        LIVE_BATCH_BYTES.fetch_sub(self.bytes as i64, Ordering::Relaxed);
    }
}

/// A **batch** of commands replicated as a single Raft log entry. Coalescing
/// many concurrently-proposed commands into one entry amortizes openraft's
/// per-entry overhead (one append + one replication round-trip + one apply
/// round-trip + one engine-actor hop for the whole batch) across all of them —
/// the dominant write-path cost under load. A batch of one (the default for a
/// lone proposer, e.g. tests or deploy) is byte-for-byte the prior behavior.
#[derive(Clone, Debug, Serialize)]
pub struct ReplicatedBatch {
    pub items: Vec<ReplicatedCommand>,
    /// The proposing leader's chain digest (ADR 0066 slice 5, #1664), which
    /// followers compare with their own at the same index. Additive on the
    /// wire: absent (a pre-#1664 proposer, or a leader with no digest yet)
    /// decodes as `None` and is not compared, and a pre-#1664 follower ignores
    /// the unknown field — so mixed-version clusters keep replicating.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digest: Option<DigestClaim>,
    /// Digest **cutover** marker (#1692): every replica re-bases its chain
    /// digest at THIS entry's index, so replicas whose chains started at
    /// different indices (upgraded in place during a rolling upgrade) share
    /// one comparable base from here on. The leader stamps it on its first
    /// proposal once the whole group advertises the digest capability.
    /// Additive on the wire: absent decodes as `false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub digest_cutover: bool,
    /// Live-count/-bytes guard (see [`LIVE_BATCHES`]/[`LIVE_BATCH_BYTES`]).
    /// Skipped on the wire (reconstructed on deserialize), so the replicated
    /// bytes are unchanged.
    #[serde(skip)]
    _live: BatchLiveGuard,
}

// Manual `Deserialize` (rather than derive + `#[serde(skip)]`/`default`) so the
// receive / log-read-back path — where openraft's retained copies are born —
// sizes the guard from the just-deserialized `items`, keeping
// `LIVE_BATCH_BYTES` exact regardless of which structure retains the batch.
impl<'de> serde::Deserialize<'de> for ReplicatedBatch {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(serde::Deserialize)]
        struct Wire {
            items: Vec<ReplicatedCommand>,
            #[serde(default)]
            digest: Option<DigestClaim>,
            #[serde(default)]
            digest_cutover: bool,
        }
        let Wire {
            items,
            digest,
            digest_cutover,
        } = Wire::deserialize(deserializer)?;
        Ok(ReplicatedBatch::new(items)
            .with_digest(digest)
            .with_digest_cutover(digest_cutover))
    }
}

impl ReplicatedBatch {
    /// Build a batch from its commands, sizing the live-bytes guard once.
    pub fn new(items: Vec<ReplicatedCommand>) -> Self {
        let bytes = serialized_len(&items);
        Self {
            items,
            digest: None,
            digest_cutover: false,
            _live: BatchLiveGuard::with_bytes(bytes),
        }
    }

    /// Stamps the proposing leader's chain digest claim (#1664).
    pub fn with_digest(mut self, digest: Option<DigestClaim>) -> Self {
        self.digest = digest;
        self
    }

    /// Marks this entry as the digest cutover (#1692): every replica re-bases
    /// its chain at this entry's index.
    pub fn with_digest_cutover(mut self, cutover: bool) -> Self {
        self.digest_cutover = cutover;
        self
    }

    /// A single-command batch (the convenience path for `propose`).
    pub fn single(command: Command, now: u64) -> Self {
        Self::new(vec![ReplicatedCommand::new(command, now)])
    }
}

/// The per-command outcome within a committed batch: the events the command
/// produced (so the caller can drive read-model export, routing and completion
/// exactly as the direct engine path does), or — when the engine *rejected* the
/// command (e.g. a complete on a non-existent job) — the mapped `(http_status,
/// message)`. A rejected command is still consumed on every replica (as a no-op)
/// so replicas stay in lockstep; only the leader surfaces the rejection.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ReplicatedItem {
    pub events: Vec<Event>,
    #[serde(default)]
    pub error: Option<(u16, String)>,
    /// The rejection class of `error` (its ProblemDetail title, e.g.
    /// `ALREADY_EXISTS`), so a caller never has to re-derive it from the
    /// status, which 409 shares between `ALREADY_EXISTS` and `INVALID_STATE`
    /// (#2702). `None` on success and from older nodes.
    #[serde(default)]
    pub error_title: Option<String>,
    /// For a successfully applied `DeployBundle`: the requested resources'
    /// metadata, resolved in the SAME engine turn as the apply (#2244), so a
    /// concurrent redeploy can never interleave between the apply and the
    /// read-back. `None` for every other command.
    #[serde(default)]
    pub deployment: Option<crate::deploy_resolution::DeploymentResolution>,
}

/// Why a [`RaftPartition::propose_result`] failed before the command could be
/// replicated. The propose path runs an openraft `client_write`, whose typed
/// error distinguishes a *leadership* failure (this node is not — or is no
/// longer — the leader, so the write must be retried against the new leader)
/// from a genuine internal fault. The batcher used to stringify that error,
/// collapsing both into an opaque message the HTTP layer could only map to a
/// 500; preserving the distinction lets a transient election surface as the
/// retryable 503 the mutation funnels document. #1306.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProposeError {
    /// The propose was rejected because this node is not the partition's
    /// current leader (openraft `ForwardToLeader`), or leadership was lost
    /// while the batched `client_write` was in flight. Retryable: the caller
    /// should re-resolve the leader and retry.
    Leader,
    /// Any other propose failure (storage fault, batcher teardown, arity
    /// mismatch, …). Not a leadership race; surfaced as an internal error.
    Other(String),
    /// Refused by bounded command admission (#4020): the proposing lane was
    /// saturated, or the command outlived its queue deadline before it was
    /// proposed. The command never entered the log, so it is safe to retry;
    /// surfaced as a retryable `503 RESOURCE_EXHAUSTED`.
    Overloaded,
}

impl std::fmt::Display for ProposeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ProposeError::Leader => write!(f, "partition leader unavailable; retry"),
            ProposeError::Other(msg) => write!(f, "raft propose failed: {msg}"),
            ProposeError::Overloaded => {
                f.write_str(nano_server_runtime::command_admission::OVERLOADED_DETAIL)
            }
        }
    }
}

impl std::error::Error for ProposeError {}

impl ProposeError {
    /// The HTTP status a failed proposal answers with: `503` for the
    /// retryable leadership race and admission overload (#4020), `500` for
    /// anything else.
    pub fn status(&self) -> u16 {
        match self {
            ProposeError::Leader | ProposeError::Overloaded => 503,
            ProposeError::Other(_) => 500,
        }
    }

    /// Classifies an openraft `client_write` error, preserving the leadership
    /// distinction the batcher would otherwise stringify away.
    fn from_client_write(e: RaftError<NodeId, ClientWriteError<NodeId, BasicNode>>) -> Self {
        if e.forward_to_leader().is_some() {
            ProposeError::Leader
        } else {
            ProposeError::Other(e.to_string())
        }
    }
}

/// The result handed back to the `client_write` caller on the leader: one
/// [`ReplicatedItem`] per command in the proposed batch, in submission order.
/// Only meaningful on the applying leader; followers discard it.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ReplicatedResponse {
    pub items: Vec<ReplicatedItem>,
}

/// Maps an engine rejection to the `(http_status, message)` the client sees.
///
/// Delegates to the ONE shared mapping, [`EngineError::problem`]
/// (`engine-core/src/problem.rs`), which the wasm `TestEngine` also uses — so
/// the server and wasm cannot drift (#1937).
///
/// [`EngineError::problem`]: nanobpmn_engine_core::EngineError::problem
pub fn engine_error_status(e: &nanobpmn_engine_core::EngineError) -> (u16, String) {
    let p = e.problem();
    (p.status, p.detail)
}

/// Maps an engine rejection to the `(http_status, message)` the client sees,
/// applying any **command-specific** status contract on top of the shared
/// [`engine_error_status`] mapping.
///
/// A handful of engine errors are status-polymorphic across endpoints, so a
/// command-agnostic mapping cannot serve every caller. `AdHocUnknownElement` is
/// the canonical case: for `ActivateAdHocActivities` an unknown container or
/// element id is "not found" (404), but for `CompleteJob` (an agentic ad-hoc
/// completion whose `JobResult` referenced an unknown activation target) it is
/// invalid data (400). The non-Raft direct paths encode these per-endpoint (see
/// `complete_job_impl`), so the replicated path must key on the command kind
/// ([`Command::kind`]) too — otherwise the same rejection on a replicated
/// `CompleteJob` is mis-reported as `Status404_TheJobWithTheGivenKeyWasNotFound`,
/// falsely claiming the job is missing. #1308.
pub fn engine_error_status_for(kind: &str, e: &nanobpmn_engine_core::EngineError) -> (u16, String) {
    // The per-command overrides live in the shared engine-core mapping
    // (`EngineError::problem_for`, #1981), not here.
    let p = e.problem_for(kind);
    (p.status, p.detail)
}

/// The [`ReplicatedItem`] of a command the engine rejected: its mapped
/// status and message plus the rejection class, all from one
/// [`EngineError::problem_for`](nanobpmn_engine_core::EngineError::problem_for).
pub fn rejected_item(kind: &str, e: &nanobpmn_engine_core::EngineError) -> ReplicatedItem {
    let p = e.problem_for(kind);
    ReplicatedItem {
        events: Vec::new(),
        error: Some((p.status, p.detail)),
        error_title: Some(p.kind.title().to_string()),
        deployment: None,
    }
}

/// In-memory Raft log store (v2 `RaftLogStorage`). Holds the log entries, the
/// persisted vote, and the committed marker in memory.
///
/// NOTE (milestone A): in-memory means the *replicated log* is volatile — only
/// the applied engine state is durable (via the state machine's `Commit`). A
/// later milestone swaps this for a `Journal`-backed store so the log itself is
/// crash-durable; the trait seam here is exactly that swap point.
#[derive(Clone, Default)]
pub struct MemLogStore {
    inner: Arc<Mutex<MemLogInner>>,
}

#[derive(Default)]
struct MemLogInner {
    log: BTreeMap<u64, Entry<RaftConfig>>,
    last_purged: Option<LogId<NodeId>>,
    committed: Option<LogId<NodeId>>,
    vote: Option<Vote<NodeId>>,
}

/// Normalize an openraft log-entry range request into an inclusive `lo..=hi`,
/// or `None` when the request is empty.
///
/// openraft 0.9.24 can hand the log reader a **degenerate** range (`start >
/// end`, or an exclusive end of `0`) during a promoted single-voter group's
/// rejoin/snapshot-send race: the leader keeps applying at full rate while it
/// retries an `InstallSnapshot` to the returning member, and the apply loop's
/// `(last_applied, committed]` window can momentarily invert. Passing such a
/// range straight to [`BTreeMap::range`] **panics** ("range start is greater
/// than range end in BTreeMap"). That panic used to abort the whole node (every
/// partition it hosts) under the old fatal-panic build; even now it would
/// needlessly unwind this partition's raft task. Clamping to an empty result
/// here keeps a single partition's storage read total, so a transient openraft
/// edge case can never destabilize the process.
pub(crate) fn clamp_log_range<RB: RangeBounds<u64>>(
    range: &RB,
) -> Option<std::ops::RangeInclusive<u64>> {
    use std::ops::Bound;
    let lo = match range.start_bound() {
        Bound::Included(&i) => i,
        Bound::Excluded(&i) => i.checked_add(1)?,
        Bound::Unbounded => u64::MIN,
    };
    let hi = match range.end_bound() {
        Bound::Included(&i) => i,
        Bound::Excluded(&i) => i.checked_sub(1)?, // exclusive end of 0 => empty
        Bound::Unbounded => u64::MAX,
    };
    if lo <= hi { Some(lo..=hi) } else { None }
}

impl RaftLogReader<RaftConfig> for MemLogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry<RaftConfig>>, StorageError<NodeId>> {
        // Guard against a degenerate (inverted/empty) range before touching the
        // BTreeMap, which would otherwise panic and unwind this partition's raft
        // task (losing the partition on this node). See `clamp_log_range`.
        let Some(bounds) = clamp_log_range(&range) else {
            return Ok(Vec::new());
        };
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Ok(inner.log.range(bounds).map(|(_, e)| e.clone()).collect())
    }
}

impl RaftLogStorage<RaftConfig> for MemLogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<RaftConfig>, StorageError<NodeId>> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let last_log_id = inner
            .log
            .values()
            .next_back()
            .map(|e| e.log_id)
            .or(inner.last_purged);
        Ok(LogState {
            last_purged_log_id: inner.last_purged,
            last_log_id,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote<NodeId>) -> Result<(), StorageError<NodeId>> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).vote = Some(*vote);
        Ok(())
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<NodeId>>, StorageError<NodeId>> {
        Ok(self.inner.lock().unwrap_or_else(|e| e.into_inner()).vote)
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: LogFlushed<RaftConfig>,
    ) -> Result<(), StorageError<NodeId>>
    where
        I: IntoIterator<Item = Entry<RaftConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            for entry in entries {
                inner.log.insert(entry.log_id.index, entry);
            }
        }
        // In-memory: the write is immediately "durable", so report completion now.
        callback.log_io_completed(Ok(()));
        Ok(())
    }

    async fn truncate(&mut self, log_id: LogId<NodeId>) -> Result<(), StorageError<NodeId>> {
        // Remove everything from `log_id.index` onward (inclusive).
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let _removed = inner.log.split_off(&log_id.index);
        Ok(())
    }

    async fn purge(&mut self, log_id: LogId<NodeId>) -> Result<(), StorageError<NodeId>> {
        // Drop everything up to and including `log_id.index`, keep the rest.
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.last_purged = Some(log_id);
        inner.log = inner.log.split_off(&(log_id.index + 1));
        Ok(())
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogId<NodeId>>,
    ) -> Result<(), StorageError<NodeId>> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .committed = committed;
        Ok(())
    }

    async fn read_committed(&mut self) -> Result<Option<LogId<NodeId>>, StorageError<NodeId>> {
        Ok(self
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .committed)
    }
}

/// File-backed [`SnapshotData`](RaftConfig::SnapshotData) so a partition snapshot
/// is serialized to / streamed from disk instead of being materialized as a
/// `Cursor<Vec<u8>>` in RAM. This keeps snapshot build, cache and transfer memory
/// bounded (a handful of chunk buffers) rather than holding a full multi-gigabyte
/// copy of every resident variable — *twice*, once for the returned reader and
/// once for the cached `current_snapshot` — per partition. That eager double copy
/// (`serde_json::to_vec` + `data.clone()`) was the "fat snapshot" the lean design
/// removes. The `path` rides along with the tokio [`File`](tokio::fs::File) so the
/// state machine can persist / reopen the exact file openraft hands back through
/// [`install_snapshot`](RaftStateMachine::install_snapshot).
///
/// All three async traits simply delegate to the inner file, which is `Unpin`, so
/// the wrapper is `Unpin` too and can be pin-projected with [`Pin::new`].
pub struct SnapshotFile {
    file: tokio::fs::File,
    path: PathBuf,
    /// Set on the RECEIVE path only (#1488 review): the in-flight registration
    /// for this `incoming-*.tmp` file, taken by `install_snapshot` so the file
    /// is registered from its creation until its promotion rename — a
    /// concurrent build's reap can never delete it mid-receive.
    in_flight: Option<InFlightSnapshot>,
}

impl tokio::io::AsyncRead for SnapshotFile {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().file).poll_read(cx, buf)
    }
}

impl tokio::io::AsyncWrite for SnapshotFile {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.get_mut().file).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().file).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().file).poll_shutdown(cx)
    }
}

impl tokio::io::AsyncSeek for SnapshotFile {
    fn start_seek(self: Pin<&mut Self>, position: std::io::SeekFrom) -> std::io::Result<()> {
        Pin::new(&mut self.get_mut().file).start_seek(position)
    }

    fn poll_complete(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<u64>> {
        Pin::new(&mut self.get_mut().file).poll_complete(cx)
    }
}

/// A persisted snapshot: the metadata plus the on-disk path of the serialized
/// [`EngineSnapshot`] that reconstructs the engine directly (state-based, not
/// event-replay — its size tracks the live working set rather than growing with
/// every command ever applied, so the Raft log can be compacted without unbounded
/// memory growth). The body lives on disk (not a cached `Vec<u8>`) so holding the
/// current snapshot for the follower catch-up path costs a path, not a full copy
/// of the state in RAM.
#[derive(Debug, Clone)]
struct StoredSnapshot {
    meta: SnapshotMeta<NodeId, BasicNode>,
    path: PathBuf,
}

/// The durable pointer to a partition's current snapshot, persisted next to the
/// snapshot `.bin` as `current-snapshot.json`.
///
/// # Why this exists (the rejoin-brick bug)
///
/// By the Raft model the log is the source of truth, and boot used to rebuild
/// engine state by replaying the *full* durable log — so it unconditionally
/// deleted every on-disk snapshot as dead. That is only sound while the log is
/// never compacted. But openraft snapshots then **purges** the log (persisting a
/// `last_purged` marker and dropping every covered entry). After a purge the
/// snapshot is the ONLY source for the `[0, last_purged]` prefix; deleting it on
/// the next boot left openraft with a `last_purged` marker but no snapshot and no
/// entries below it, so hosting the partition failed with a degenerate
/// `expected [0, N), got [None, None)` log read and the partition never formed
/// its group (received zero traffic thereafter).
///
/// The pointer is written atomically once the `.bin` is fsync'd and **before**
/// openraft is allowed to purge the log the snapshot subsumes, so a restart can
/// always restore the exact state a subsequent purge relied on.
#[derive(Serialize, Deserialize)]
struct PersistedSnapshotPtr {
    /// File name (not the full path) of the current snapshot `.bin`, resolved
    /// against the snapshot dir so the pointer survives a data-dir move.
    file: String,
    last_log_id: Option<LogId<NodeId>>,
    last_membership: StoredMembership<NodeId, BasicNode>,
    snapshot_id: String,
}

/// Re-serializes an installed snapshot body at `path` (fsync'd, replaced
/// atomically by the streaming writer) after this replica amended its state
/// (#3927 review: a carried `subscription-process-id-v1` latch). The header is
/// stamped at the format the amended state requires, exactly as a locally
/// built Raft snapshot is, so the body this replica forwards is self-describing.
fn rewrite_installed_snapshot_body(
    path: &Path,
    covered: u64,
    body: nanobpmn_engine_core::EngineSnapshot,
) -> std::io::Result<()> {
    let header = nano_server_storage::seglog::snapshot_envelope_header_line(
        path.parent().unwrap_or_else(|| Path::new(".")),
        body.state.snapshot_format_version(),
    )?;
    let (control, instances) =
        nano_server_storage::snapstream::StreamingCapture::deferred(body).into_parts();
    nano_server_storage::snapstream::write_streaming_snapshot(
        nano_server_storage::snapstream::StreamWrite {
            path,
            header_line: &header,
            covered_events: covered,
            base_id: None,
            control,
            instances,
            cold: &[],
            read_cold: |_key| {
                Err(std::io::Error::other(
                    "an installed snapshot body has no cold tier",
                ))
            },
            // The installed body is self-contained: nothing is spilled.
            resolve_spilled: |_snap| Ok(()),
            control_only: false,
        },
    )?;
    if let Ok(f) = std::fs::File::open(path) {
        let _ = f.sync_all();
    }
    Ok(())
}

fn snapshot_ptr_path(dir: &Path) -> PathBuf {
    dir.join("current-snapshot.json")
}

/// Moves a diverged replica's snapshot aside (#1664) so a rebuild cannot
/// restore its possibly diverged state, while keeping it for forensics: BOTH
/// the pointer and the `.bin` body it names are renamed under a
/// `diverged-<index>-` prefix. Every reclamation path (the constructor sweep,
/// [`reap_superseded_snapshots`], the `incoming-*` sweep) only touches
/// `snap-*` / `incoming-*` / the live pointer, so quarantined artifacts are
/// never reclaimed in a durable snapshot dir. (A VOLATILE member's whole dir is
/// throwaway by definition and is removed on retirement; forensics retention
/// is a durable-dir guarantee.)
fn quarantine_snapshot_ptr(dir: &Path, index: u64) {
    let ptr = snapshot_ptr_path(dir);
    if !ptr.is_file() {
        return;
    }
    // Body first: once the pointer is gone a sweep may treat the body as an
    // unreferenced `snap-*` file.
    if let Some(stored) = read_snapshot_ptr(dir)
        && let Some(name) = stored.path.file_name().and_then(|n| n.to_str())
    {
        let aside = dir.join(quarantined_name(index, name));
        if let Err(e) = std::fs::rename(&stored.path, &aside) {
            tracing::error!(path = ?stored.path, error = %e, "could not quarantine a diverged snapshot body");
        }
    }
    let aside = dir.join(quarantined_name(index, "current-snapshot.json"));
    if let Err(e) = std::fs::rename(&ptr, &aside) {
        tracing::error!(?ptr, error = %e, "could not quarantine a diverged snapshot pointer");
    }
}

/// The ONE canonical location of a partition's crash-durable divergence
/// marker (#1691). Every bootstrap constructor resolves it through this
/// function, so a fresh receiver, a durable member and a single-voter durable
/// boot of the same partition all publish, look up and clear the SAME file:
///
/// - anchored at the engine journal's durable segmented-log directory
///   (`journal_durable_dir`) when it has one — stable per partition across
///   boots regardless of whether this boot's RAFT log is durable — else at
///   the member's snapshot directory (a volatile journal has no durable state
///   to fence);
/// - namespaced by `partition_id`, because owned journals opened from one
///   `SharedWriter` share a single directory: an un-namespaced marker would
///   let one partition's resync clear a sibling's fence, or a sibling's
///   divergence refuse a healthy partition's boot.
///
/// Its name matches no reclamation sweep (`snap-*` / `incoming-*` / the live
/// pointer), so it survives every reap until an authoritative leader resync
/// is durably installed.
fn divergence_marker_path(
    journal_durable_dir: Option<&Path>,
    snapshot_dir: &Path,
    partition_id: u64,
) -> PathBuf {
    journal_durable_dir
        .unwrap_or(snapshot_dir)
        .join(format!("divergence-marker-p{partition_id}.json"))
}

/// The marker's directory (for creation and the dir fsync that makes a
/// rename/unlink durable).
fn marker_parent(marker: &Path) -> std::io::Result<&Path> {
    marker.parent().ok_or_else(|| {
        std::io::Error::other(format!("divergence marker {marker:?} has no parent dir"))
    })
}

/// Durably records `d` at `marker` (#1691): tmp write + fsync + rename + dir
/// fsync, so a crash after the fail-stop can never resume the diverged
/// journal. The staging file is derived from the (partition-namespaced)
/// marker name, so sibling partitions sharing a directory never collide.
fn write_divergence_marker(marker: &Path, d: &Divergence) -> std::io::Result<()> {
    let bytes = serde_json::to_vec(d)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    let dir = marker_parent(marker)?;
    std::fs::create_dir_all(dir)?;
    let tmp = divergence_marker_staging_path(marker);
    {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(&bytes)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, marker)?;
    sync_dir(dir)
}

/// The staging file a marker publication writes before its atomic rename:
/// derived from the partition-namespaced marker path (plus the process id).
fn divergence_marker_staging_path(marker: &Path) -> PathBuf {
    let mut name = marker.file_name().unwrap_or_default().to_os_string();
    name.push(format!(".tmp-{}", std::process::id()));
    marker.with_file_name(name)
}

/// Fsyncs `dir` so a rename/unlink in it is durable; failures propagate (a
/// swallowed directory fsync would report a non-durable fence as durable).
fn sync_dir(dir: &Path) -> std::io::Result<()> {
    std::fs::File::open(dir)?.sync_all()
}

/// Establishes the boot-time divergence fence (#1691), failing closed: when
/// the detailed marker cannot be published (e.g. a full disk), it falls back
/// to an EMPTY marker file at the marker path — a create needs no data
/// blocks — which [`read_divergence_marker`] reads as an undecodable marker
/// and therefore still refuses the boot.
fn persist_divergence_fence(marker: &Path, d: &Divergence) -> std::io::Result<()> {
    let Err(detailed) = write_divergence_marker(marker, d) else {
        return Ok(());
    };
    let fallback = (|| {
        std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(marker)?
            .sync_all()?;
        sync_dir(marker_parent(marker)?)
    })();
    match fallback {
        Ok(()) => Err(std::io::Error::other(format!(
            "detailed divergence marker failed ({detailed}); an empty fail-closed marker was \
             published instead"
        ))),
        Err(e) => Err(std::io::Error::other(format!(
            "divergence marker failed ({detailed}) and so did the fallback fence ({e})"
        ))),
    }
}

/// Reads the durable divergence marker (#1691). An unreadable/undecodable
/// marker still means "diverged": it fails closed as a marker of unknown
/// detail rather than being ignored.
fn read_divergence_marker(marker: &Path) -> Option<Result<Divergence, String>> {
    // `symlink_metadata`, not `exists()`: a lookup error other than NotFound
    // must fail closed rather than read as "no marker".
    match std::fs::symlink_metadata(marker) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return None,
        Err(e) => return Some(Err(format!("marker lookup failed: {e}"))),
        Ok(_) => {}
    }
    Some(
        std::fs::read(marker)
            .map_err(|e| e.to_string())
            .and_then(|b| serde_json::from_slice(&b).map_err(|e| e.to_string())),
    )
}

/// Clears the divergence marker (#1691) once an authoritative leader snapshot
/// is durably installed, fsyncing the directory so the unlink is durable.
fn clear_divergence_marker(marker: &Path) -> std::io::Result<()> {
    match std::fs::remove_file(marker) {
        Ok(()) => {}
        // Still sync below: a retry must complete an earlier failed barrier.
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    sync_dir(marker_parent(marker)?)
}

/// A boot REFUSED because the partition's crash-durable divergence marker
/// (#1691) is present: its local journal/snapshot is known to have diverged
/// from the replicated history, so the replica must not start as a voter or
/// state machine over it. Typed (downcast it from the bootstrap's
/// `anyhow::Error`) and operator-actionable: [`Display`](std::fmt::Display)
/// names the partition, the marker and the remedy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DivergedBootRefused {
    /// The refused partition.
    pub partition_id: u64,
    /// The canonical marker file that refused the boot.
    pub marker: PathBuf,
    /// The recorded divergence, or why the marker could not be decoded (an
    /// undecodable marker still refuses — it fails closed).
    pub divergence: Result<Divergence, String>,
}

impl std::fmt::Display for DivergedBootRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "partition {}: refusing to boot from known-diverged local state (",
            self.partition_id
        )?;
        match &self.divergence {
            Ok(d) => write!(f, "{d}")?,
            Err(e) => write!(f, "unreadable divergence marker: {e}")?,
        }
        write!(
            f,
            "; marker {:?}). Remedy: wipe this partition's local data (journal and Raft \
             state) and rejoin the group, or resync it from the leader's snapshot; the \
             marker is cleared only by an authoritative resync (#1691)",
            self.marker
        )
    }
}

impl std::error::Error for DivergedBootRefused {}

/// The engine journal's durable dir every bootstrap constructor feeds to
/// [`divergence_marker_path`] (#1691): the single input that makes all of
/// them resolve the same marker for a partition.
async fn journal_durable_dir(engine: &DeepthiHandle) -> Option<PathBuf> {
    engine
        .with(|j| j.durable_dir().map(Path::to_path_buf))
        .await
}

/// The boot-time divergence gate (#1691), run by EVERY bootstrap constructor
/// BEFORE any fallible setup (snapshot-dir creation, log-store open): a setup
/// failure must never abort construction before a known-diverged journal is
/// fenced. Resolves the partition's canonical marker
/// ([`divergence_marker_path`]) and, when it is present, fences the engine
/// (`abort_raft_entry`) and fails closed with a typed [`DivergedBootRefused`]
/// — a refused member is never hosted, and with no Raft member registered the
/// server's direct (non-Raft) write paths would otherwise append to the very
/// known-diverged journal this refusal protects. The journal's fence fails
/// every command closed until the operator remedy (wipe + rejoin, or a leader
/// resync). No marker → `Ok(())` and construction proceeds.
///
/// This is the pre-construction half of the gate; [`PartitionStateMachine`]'s
/// own `refuse_diverged_boot` re-checks the same marker at boot-state restore
/// (a no-op by then), so the gate also holds for any construction path that
/// does not call here first.
async fn refuse_diverged_boot_before_setup(
    engine: &DeepthiHandle,
    journal_durable_dir: Option<&Path>,
    snapshot_dir: &Path,
    partition_id: u64,
) -> anyhow::Result<()> {
    let marker = divergence_marker_path(journal_durable_dir, snapshot_dir, partition_id);
    if let Some(divergence) = read_divergence_marker(&marker) {
        engine.with(|journal| journal.abort_raft_entry()).await;
        return Err(DivergedBootRefused {
            partition_id,
            marker,
            divergence,
        }
        .into());
    }
    Ok(())
}

/// The name a diverged snapshot artifact is quarantined under (#1664): a
/// prefix no reclamation sweep matches.
fn quarantined_name(index: u64, original: &str) -> String {
    format!("diverged-{index}-{original}")
}

/// The generation a snapshot file name belongs to (#1473): the `g<N>` infix a
/// member stamps into every artifact it publishes (`snap-g<N>-<idx>.bin` /
/// `snap-installed-g<N>-<idx>.bin`). A member reopening a durable snapshot dir
/// continues in generation `N+1`, so two generations of one partition never
/// target the same file name on the shared dir. A pre-#1473 (un-tagged) name
/// parses as generation 0, so the first post-upgrade member continues at 1.
fn snapshot_generation_of(file_name: &str) -> u64 {
    let body = file_name
        .strip_prefix("snap-installed-")
        .or_else(|| file_name.strip_prefix("snap-"))
        .unwrap_or(file_name);
    body.strip_prefix('g')
        .and_then(|rest| rest.split('-').next())
        .and_then(|n| n.parse::<u64>().ok())
        .unwrap_or(0)
}

/// Atomically persist the current-snapshot pointer (temp write + fsync + rename +
/// directory fsync) so it is crash-durable before the caller returns.
fn write_snapshot_ptr(dir: &Path, stored: &StoredSnapshot) -> std::io::Result<()> {
    let file = stored
        .path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "snapshot path has no file name",
            )
        })?
        .to_string();
    let ptr = PersistedSnapshotPtr {
        file,
        last_log_id: stored.meta.last_log_id,
        last_membership: stored.meta.last_membership.clone(),
        snapshot_id: stored.meta.snapshot_id.clone(),
    };
    let bytes = serde_json::to_vec(&ptr)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    let tmp = dir.join(format!("current-snapshot.json.tmp-{}", std::process::id()));
    {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(&bytes)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, snapshot_ptr_path(dir))?;
    // fsync the directory so the rename (and any preceding unlink) is durable.
    if let Ok(dirf) = std::fs::File::open(dir) {
        let _ = dirf.sync_all();
    }
    Ok(())
}

/// Read the durable current-snapshot pointer, returning the [`StoredSnapshot`] it
/// names iff the referenced `.bin` is physically present.
fn read_snapshot_ptr(dir: &Path) -> Option<StoredSnapshot> {
    let bytes = std::fs::read(snapshot_ptr_path(dir)).ok()?;
    let ptr: PersistedSnapshotPtr = serde_json::from_slice(&bytes).ok()?;
    let path = dir.join(&ptr.file);
    if !path.is_file() {
        return None;
    }
    Some(StoredSnapshot {
        meta: SnapshotMeta {
            last_log_id: ptr.last_log_id,
            last_membership: ptr.last_membership,
            snapshot_id: ptr.snapshot_id,
        },
        path,
    })
}

/// The single source of truth for where a durable partition keeps its
/// snapshots relative to its log dir (#2241: a probe that guessed the layout
/// read the wrong directory).
fn snapshot_dir_of(log_dir: &Path) -> std::path::PathBuf {
    log_dir.join("snapshots")
}

/// The log index the durable snapshot of the partition whose LOG dir is
/// `log_dir` covers (read from its `snapshots/` subdirectory, the layout
/// `bootstrap_member` uses), iff its pointer parses AND the `.bin` body it
/// names is physically present (`None` otherwise). Used by the #2241 upgrade
/// repair to verify a legacy owner's compaction really left a snapshot behind
/// before stamping the partition-0 marker.
pub fn durable_snapshot_index(log_dir: &Path) -> Option<u64> {
    read_snapshot_ptr(&snapshot_dir_of(log_dir)).and_then(|s| s.meta.last_log_id.map(|id| id.index))
}

/// Whether hosting `log_dir`'s durable on-disk log would hit a **purge-hole** —
/// the case where a node that was down longer than the leader's log-retention
/// window rejoins with a committed index beyond what its local snapshot covers,
/// while the log entries needed to replay that gap have already been purged.
///
/// # Why this exists (purge-hole → snapshot fallback, issue #111)
///
/// On boot openraft's `get_initial_state` replays `(last_applied, committed]` from
/// the log to rebuild the state machine up to the durable commit point. `apply`'s
/// snapshot restores `last_applied`; the durable store filters every entry at or
/// below `last_purged` on open. So when `last_purged >= last_applied.next_index()`
/// **and** `committed > last_applied`, the very first entry the reapply needs is
/// physically gone: openraft raises a defensive `LogIndexNotFound (want:N …)` and
/// the partition **fails to host** (a rejoining node then silently runs its owned
/// groups only, dropping its replica groups — degraded RF + a peer AppendEntries
/// storm). The Raft-correct recovery is to discard the unusable local log and
/// **install a fresh snapshot from the current leader**, so the caller hosts the
/// member as an empty receiver (`log_dir = None`) instead of resuming on-disk.
///
/// This is a server-side detection that maps cleanly onto openraft 0.10's
/// `loosen-follower-log-revert` + app-side snapshot transport (issue #111): once
/// migrated, the follower may revert to an empty log without panicking the leader,
/// and this helper becomes deletable.
///
/// Returns `false` (host on-disk normally) when there is no committed marker, when
/// the snapshot already covers the committed point (no gap to replay), or when the
/// retained log tail still holds the reapply range (the common brief-restart case).
pub fn durable_log_has_purge_hole(log_dir: &Path) -> bool {
    let (committed, last_purged) = crate::raft_logstore::peek_committed_and_purged(log_dir);
    // A fresh/empty durable dir (nothing committed) hosts normally.
    let Some(committed) = committed else {
        return false;
    };
    // The snapshot `apply` will restore covers `[.., last_applied]`.
    let last_applied =
        read_snapshot_ptr(&snapshot_dir_of(log_dir)).and_then(|s| s.meta.last_log_id);
    // Snapshot already at/after the commit point ⇒ boot reapply is a no-op ⇒ no hole.
    if last_applied
        .map(|a| a.index >= committed.index)
        .unwrap_or(false)
    {
        return false;
    }
    // The reapply needs `[last_applied.next_index() .. committed]`; its first entry
    // is `last_applied.index + 1` (or `0` when there is no snapshot). Those entries
    // are physically absent iff the durable purge marker has advanced to or past
    // that first index (the store drops everything `<= last_purged` on open).
    let needed_first = last_applied.map(|a| a.index + 1).unwrap_or(0);
    last_purged
        .map(|p| p.index >= needed_first)
        .unwrap_or(false)
}

/// The replication state journaled in each [`Event::RaftEntryApplied`] record
/// (#1405): the applied log id and the membership in effect after it. Opaque to
/// engine-core (carried as a JSON string), decoded only here.
///
/// `digest` (ADR 0066 slice 5, #1664) is this replica's chain digest AFTER the
/// entry. Additive on the wire: a pre-#1664 record decodes with `None` (the
/// chain re-bases at the next entry), and a pre-#1664 reader ignores it.
#[derive(Serialize, Deserialize)]
struct JournaledRaftState {
    log_id: LogId<NodeId>,
    membership: StoredMembership<NodeId, BasicNode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    digest: Option<EntryDigest>,
}

/// Serializes the [`JournaledRaftState`] for `log_id` + `membership` (+ the
/// entry's chain digest, when the replica computed one).
fn journaled_raft_state(
    log_id: LogId<NodeId>,
    membership: &StoredMembership<NodeId, BasicNode>,
    digest: Option<EntryDigest>,
) -> std::io::Result<String> {
    serde_json::to_string(&JournaledRaftState {
        log_id,
        membership: membership.clone(),
        digest,
    })
    .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
}

/// How many recent `(log index -> chain digest)` pairs a replica keeps to
/// answer the leader's digest claims (#1664). A claim names the leader's last
/// applied index at propose time, which a follower applying in order has
/// applied just before — so a small window suffices; a claim older than the
/// window is simply not compared (never a false positive).
const DIGEST_WINDOW: usize = 4096;

/// The leader's chain digest carried additively in a replicated entry (ADR
/// 0066 slice 5, #1664): its chain after applying log index `index`, which
/// always precedes the entry carrying it, so the digest never delays the entry
/// it covers. Followers compare it with their own chain at `index`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DigestClaim {
    pub index: u64,
    pub chain: ChainDigest,
}

/// A detected replica divergence (#1664): the follower's chain at `index`
/// disagreed with the leader's claim, so it fail-stopped its apply.
/// Serializable: persisted as the crash-durable divergence marker (#1691).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Divergence {
    /// The log index whose chains disagreed.
    pub index: u64,
    /// The entry carrying the leader's claim (where the follower stopped).
    pub detected_at: u64,
    pub leader: ChainDigest,
    pub local: ChainDigest,
}

impl std::fmt::Display for Divergence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "replica divergence at raft index {} (detected applying {}): leader chain {}, \
             local chain {}",
            self.index, self.detected_at, self.leader, self.local
        )
    }
}

#[derive(Default)]
struct DigestLedgerInner {
    /// Recent `(index -> chain)` pairs, oldest evicted past [`DIGEST_WINDOW`].
    recent: BTreeMap<u64, ChainDigest>,
    /// Sticky once set: this member fail-stopped on a divergence.
    diverged: Option<Divergence>,
    /// The voter/learner id set the state machine last applied, kept so the
    /// batcher can re-arm the digest cutover (#1692) when membership changes
    /// while it is idle — a member that joined (and possibly upgraded) since
    /// the last cutover never re-based, so its chain is incomparable until
    /// the next one (#1715 review).
    membership: Option<BTreeSet<NodeId>>,
}

/// One replica's recent chain digests (#1664), shared by its state machine
/// (which records every applied entry and compares claims) and its batcher
/// (which stamps the leader's latest digest into every proposed entry).
#[derive(Clone, Default)]
pub struct DigestLedger(Arc<Mutex<DigestLedgerInner>>);

impl DigestLedger {
    fn lock(&self) -> std::sync::MutexGuard<'_, DigestLedgerInner> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Records this replica's chain after applying `index`.
    fn record(&self, index: u64, chain: ChainDigest) {
        let mut g = self.lock();
        g.recent.insert(index, chain);
        while g.recent.len() > DIGEST_WINDOW {
            g.recent.pop_first();
        }
    }

    /// Records a Blank entry, which journals nothing and so leaves the chain
    /// unchanged — only when the chain at the previous index is known.
    fn record_unchanged(&self, index: u64) {
        let prev = self
            .lock()
            .recent
            .last_key_value()
            .filter(|(i, _)| **i + 1 == index)
            .map(|(_, c)| *c);
        if let Some(chain) = prev {
            self.record(index, chain);
        }
    }

    /// Forgets every recorded digest (a snapshot install replaced the state
    /// the chain described).
    fn reset(&self) {
        self.lock().recent.clear();
    }

    /// The latest recorded chain, as the claim the leader stamps into the next
    /// proposed entry.
    pub fn latest_claim(&self) -> Option<DigestClaim> {
        self.lock()
            .recent
            .last_key_value()
            .map(|(index, chain)| DigestClaim {
                index: *index,
                chain: *chain,
            })
    }

    /// Compares a leader claim with this replica's chain at the same index.
    /// `Some(local)` only for a REAL divergence: the index is recorded here,
    /// the two chains are comparable (same version and base) and they differ.
    fn check(&self, claim: &DigestClaim) -> Option<ChainDigest> {
        self.lock()
            .recent
            .get(&claim.index)
            .filter(|local| local.comparable(&claim.chain) && local.hash != claim.chain.hash)
            .copied()
    }

    fn set_diverged(&self, d: Divergence) {
        self.lock().diverged.get_or_insert(d);
    }

    /// The divergence this member fail-stopped on, if any (sticky).
    pub fn divergence(&self) -> Option<Divergence> {
        self.lock().diverged.clone()
    }

    /// Records the voter/learner id set an applied entry carried (#1715
    /// review): the batcher compares it against its last-cutover signature so
    /// a membership change that lands while no proposal flows (an idle join,
    /// or one replicated by another leader) re-arms the digest cutover.
    fn note_membership(&self, membership: &Membership<NodeId, BasicNode>) {
        self.lock().membership = Some(membership.nodes().map(|(id, _)| *id).collect());
    }

    /// The last applied voter/learner id set, when any entry carried one.
    fn membership_signature(&self) -> Option<BTreeSet<NodeId>> {
        self.lock().membership.clone()
    }
}

/// Metadata held by the Raft state machine: the last applied log id and
/// membership. The materialized engine state itself lives on the partition's
/// [`DeepthiHandle`] (driven by [`apply`](RaftStateMachine::apply)) and is
/// captured on demand for snapshots, so the state machine retains no event
/// history of its own.
struct SmMeta {
    partition_id: u64,
    last_applied: Option<LogId<NodeId>>,
    last_membership: StoredMembership<NodeId, BasicNode>,
}

/// The Raft state machine for one partition. Committed commands are applied to
/// the partition's [`DeepthiHandle`] — the *same* single-writer engine actor the
/// rest of the server reads, dispatches jobs from, and runs timers on — so the
/// replicated log and the served state share one materialized copy. Wrapped in
/// an `Arc` so openraft can share it with the snapshot builder.
pub struct PartitionStateMachine {
    /// The partition's engine actor: `apply` forwards each committed command to
    /// it. Held outside the metadata `Mutex` so `apply` can `.await` the engine
    /// round-trip without holding a std lock across the await point.
    engine: DeepthiHandle,
    inner: Mutex<SmMeta>,
    snapshot_idx: AtomicU64,
    /// Monotonic sequence for uniquely naming in-flight received snapshot files
    /// (one partition can receive successive snapshots over its lifetime).
    recv_idx: AtomicU64,
    current_snapshot: Mutex<Option<StoredSnapshot>>,
    /// Bumped each time a locally BUILT snapshot is published as current
    /// (#2241, read by `RaftPartition::compact_to_applied`).
    published_builds: Arc<AtomicU64>,
    /// Snapshot files a build or install is still writing / promoting and has
    /// not yet published (#1488). [`reap_superseded_snapshots`] never removes a
    /// path in this set, so an install's prompt reap cannot delete the file a
    /// concurrent DETACHED `build_snapshot` is mid-writing (or an install's
    /// promoted-but-unpublished file) out from under it. Registered via
    /// [`InFlightSnapshot`] BEFORE the file exists, removed on drop.
    in_flight_snapshots: Arc<Mutex<std::collections::BTreeSet<PathBuf>>>,
    /// Directory holding this partition's snapshot files (both the current cached
    /// snapshot and transient incoming ones). Created on construction.
    snapshot_dir: PathBuf,
    /// This partition's crash-durable divergence marker (#1691), resolved once
    /// at construction by the canonical [`divergence_marker_path`].
    marker: PathBuf,
    /// The engine journal's durable dir the marker was resolved from (kept so
    /// a continuation member re-resolves the identical path).
    journal_durable_dir: Option<PathBuf>,
    /// Recovery-only mode (#1701): set by
    /// [`RaftPartition::bootstrap_recovery_receiver`] for a member booted over a
    /// divergence-marked partition. While set, every entry `apply` is refused
    /// BEFORE it touches the engine (the local, known-diverged state is never
    /// extended) and only a leader `InstallSnapshot` is accepted. Cleared only
    /// once that snapshot is adopted, checkpointed as the journal's recovery
    /// base AND the crash-durable marker is cleared — after which the member
    /// continues as a normal replica.
    recovering: Arc<AtomicBool>,
    /// This node's id, compared against [`leader`](Self::leader) so `apply` can
    /// tell whether it is currently the leader of this partition.
    node_id: NodeId,
    /// Whether this member is *eligible* to evict terminal instances in `apply`:
    /// `true` only for a partition this node REPLICATES but does not statically
    /// own (a follower under RF>1), which has no read-model exporter to drive
    /// eviction. Combined with the dynamic leadership check below.
    evict_eligible: bool,
    /// The partition's current Raft leader node id (`u64::MAX` = none), kept live
    /// by a metrics watcher spawned in [`bootstrap_member`](RaftPartition::bootstrap_member).
    ///
    /// Eviction is gated on `evict_eligible && leader != node_id`: a follower
    /// reclaims each instance's hot-state shell the moment it turns terminal
    /// (it has no exporter, so otherwise terminal shells accumulate without
    /// bound — the RF>1 leak). But the instant this member *becomes* the leader
    /// (elected or promoted after a failover) it STOPS evicting, because it now
    /// serves reads/status straight from its engine — exactly the ADR-0012
    /// reason a statically-owned leader keeps the shell resident (its exporter
    /// drives eviction there instead).
    leader: Arc<AtomicU64>,
    /// Test-only barrier (#1405): signalled by an adoption the instant it is
    /// about to wait on the checkpoint permit, so a test can deterministically
    /// observe that adoption reached the wait BEFORE touching the engine.
    #[cfg(test)]
    adoption_permit_waiting: Arc<tokio::sync::Notify>,
    /// The engine lifecycle epoch this member was constructed in (#1473). Every
    /// engine-touching operation (apply, snapshot capture/build/install) enters
    /// the engine's single lifecycle lock SHARED with this epoch
    /// ([`DeepthiHandle::lifecycle_enter`]) and is refused once the epoch has
    /// been retired by [`RaftPartition::retire`] — one lock for the whole class
    /// of "predecessor work races retirement / engine reuse", instead of a
    /// bespoke fence per operation.
    epoch: u64,
    /// Recent chain digests + divergence latch (ADR 0066 slice 5, #1664).
    digest: DigestLedger,
    /// Monotonic generation of this state machine's snapshot file names
    /// (#1473). Derived from the durable snapshot pointer's file name at
    /// construction, so a member that REOPENS a durable snapshot directory
    /// continues in a strictly newer generation than every member that ran
    /// before it — a late predecessor build/install can then never collide
    /// with (or be mistaken for) a successor's artifact on the shared dir.
    generation: u64,
}

impl PartitionStateMachine {
    fn new(
        engine: DeepthiHandle,
        partition_id: u64,
        snapshot_dir: PathBuf,
        journal_durable_dir: Option<PathBuf>,
        node_id: NodeId,
        evict_eligible: bool,
        leader: Arc<AtomicU64>,
    ) -> std::io::Result<Self> {
        std::fs::create_dir_all(&snapshot_dir)?;
        // Restore from the durable current-snapshot pointer if one is present.
        // Once the log has been compacted (openraft persists a `last_purged`
        // marker and drops the covered entries), the snapshot is the ONLY source
        // for the purged prefix; deleting it here — as this used to
        // unconditionally do — bricks the partition on restart (it fails to host
        // with a degenerate `[0, N)` log read; see [`PersistedSnapshotPtr`]). So
        // keep the pointed-at snapshot, adopt its applied metadata, and garbage
        // collect only the OTHER (stale / orphan `incoming-*`) snapshot files.
        let restored = read_snapshot_ptr(&snapshot_dir);
        let keep = restored.as_ref().map(|s| s.path.clone());
        if let Ok(entries) = std::fs::read_dir(&snapshot_dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if keep.as_deref() == Some(path.as_path()) {
                    continue;
                }
                let ours = path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .map(|n| n.starts_with("snap-") || n.starts_with("incoming-"))
                    .unwrap_or(false);
                if ours {
                    let _ = std::fs::remove_file(&path);
                }
            }
        }
        if restored.is_none() {
            // No durable snapshot: the pointer (if any) is dead — drop it so a
            // later successful build writes a clean one.
            let _ = std::fs::remove_file(snapshot_ptr_path(&snapshot_dir));
        }
        let (last_applied, last_membership) = restored
            .as_ref()
            .map(|s| (s.meta.last_log_id, s.meta.last_membership.clone()))
            .unwrap_or_else(|| (None, StoredMembership::default()));
        // The generation this member's snapshot file names continue in (#1473):
        // one past the restored artifact's generation, so a member reopening a
        // durable snapshot dir never reuses a name a predecessor generation may
        // still have in flight. A fresh dir (or a pre-#1473 un-tagged pointer)
        // starts at generation 1.
        // Bind this member to the engine's CURRENT lifecycle epoch (#1473): a
        // successor is always constructed after its predecessor's retirement
        // bumped the epoch, so the two can never both be admitted.
        let epoch = engine.lifecycle_epoch();
        let generation = restored
            .as_ref()
            .and_then(|s| {
                s.path
                    .file_name()
                    .and_then(|n| n.to_str())
                    .map(snapshot_generation_of)
            })
            .map(|g| g + 1)
            .unwrap_or(1);
        Ok(Self {
            engine,
            inner: Mutex::new(SmMeta {
                partition_id,
                last_applied,
                last_membership,
            }),
            snapshot_idx: AtomicU64::new(0),
            recv_idx: AtomicU64::new(0),
            current_snapshot: Mutex::new(restored),
            published_builds: Arc::default(),
            in_flight_snapshots: Arc::default(),
            marker: divergence_marker_path(
                journal_durable_dir.as_deref(),
                &snapshot_dir,
                partition_id,
            ),
            journal_durable_dir,
            recovering: Arc::default(),
            snapshot_dir,
            node_id,
            evict_eligible,
            leader,
            #[cfg(test)]
            adoption_permit_waiting: Arc::default(),
            epoch,
            generation,
            digest: DigestLedger::default(),
        })
    }

    /// The partition this state machine replicates.
    fn partition_id(&self) -> u64 {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .partition_id
    }

    /// This partition's crash-durable divergence marker (#1691).
    fn marker(&self) -> &Path {
        &self.marker
    }

    /// A unique per-process, per-partition snapshot directory under the system
    /// temp dir, for in-memory deployments and tests that have no durable log dir
    /// to anchor snapshots to.
    fn temp_snapshot_dir(partition_id: u64) -> PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        // A process-wide sequence makes the name unique by construction: the
        // wall clock alone collides on hosts with microsecond resolution
        // (macOS), so two members created in the same tick shared — and one's
        // cleanup deleted — the other's snapshot dir.
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let seq = SEQ.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "{RAFT_SNAPSHOT_DIR_PREFIX}{}-p{partition_id}-{nanos}-{seq}",
            std::process::id()
        ))
    }

    /// What [`RaftPartition`] needs to retire this member (#1473): the engine
    /// whose lifecycle lock it takes, the epoch this member is bound to, and
    /// the snapshot directory (reclaimed when volatile).
    fn retirement_handles(&self) -> (DeepthiHandle, u64, PathBuf) {
        (self.engine.clone(), self.epoch, self.snapshot_dir.clone())
    }

    /// Enters the engine lifecycle lock SHARED for this member (#1473), or
    /// `None` when the member has been retired. Hold the guard for the whole
    /// engine-touching operation: retirement cannot complete while it is held,
    /// and the epoch cannot change under it.
    async fn enter_lifecycle(&self) -> Option<LifecycleShared> {
        self.engine.lifecycle_enter(self.epoch).await
    }

    /// Whether this member's lifecycle epoch has been retired (non-blocking
    /// probe; authoritative checks go through [`Self::enter_lifecycle`]).
    fn is_retired(&self) -> bool {
        self.engine.lifecycle_epoch() != self.epoch
    }

    /// The typed refusal every lifecycle-fenced operation returns once its
    /// member is retired (#1473).
    fn retired_error(
        subject: ErrorSubject<NodeId>,
        verb: ErrorVerb,
        what: &str,
    ) -> StorageError<NodeId> {
        StorageError::from_io_error(
            subject,
            verb,
            std::io::Error::other(format!(
                "refusing to {what}: the state machine was retired (its engine lifecycle \
                 epoch ended) (#1473)"
            )),
        )
    }

    /// [`new`](Self::new) with a fresh temp snapshot directory. Used by the
    /// in-memory (volatile-log) bootstraps and the unit tests. Never eligible to
    /// evict (owned/serving semantics), so the leader flag is inert.
    #[cfg(test)]
    fn new_temp(engine: DeepthiHandle, partition_id: u64) -> std::io::Result<Self> {
        Self::new(
            engine,
            partition_id,
            Self::temp_snapshot_dir(partition_id),
            None,
            0,
            false,
            Arc::new(AtomicU64::new(u64::MAX)),
        )
    }

    /// Test-only continuation member (#1488 review regression): a second SM on
    /// the SAME snapshot dir that shares this member's receive epoch — its
    /// `recv_idx` (so its receive file names continue this member's sequence)
    /// and its in-flight set (so a receive this member has in flight is
    /// registered for the continuation's constructor sweep too). Models a
    /// detached build openraft queued on a rebuilt member while a receive is
    /// still streaming.
    #[cfg(test)]
    fn new_continuation_for_test(&self, engine: DeepthiHandle) -> std::io::Result<Self> {
        let mut member = Self::new(
            engine,
            self.partition_id(),
            self.snapshot_dir.clone(),
            self.journal_durable_dir.clone(),
            self.node_id,
            false,
            Arc::clone(&self.leader),
        )?;
        member.recv_idx = AtomicU64::new(self.recv_idx.load(Ordering::Relaxed));
        member.in_flight_snapshots = Arc::clone(&self.in_flight_snapshots);
        Ok(member)
    }

    /// Restore the engine to the state captured by the durable current snapshot,
    /// if any. Called once at boot (from
    /// [`bootstrap_member`](RaftPartition::bootstrap_member)) BEFORE the openraft
    /// [`Raft`](openraft::Raft) is constructed, so the state machine already
    /// carries the snapshot's applied metadata (adopted in [`new`](Self::new))
    /// and openraft only has to replay the post-snapshot log tail on top. A no-op
    /// when there is no durable snapshot (the unpurged log replays in full, the
    /// original recovery path).
    ///
    /// A VOLATILE-log member (a fresh receiver) boots through here. It has no
    /// durable snapshot of its own, but its engine journal may still be durable
    /// (an owned partition), so the crash-durable divergence marker (#1691) is
    /// checked here too — a refused boot fences the engine exactly like the
    /// durable path ([`restore_newest_boot_state`](Self::restore_newest_boot_state)).
    async fn restore_from_current_snapshot(&self) -> anyhow::Result<()> {
        self.refuse_diverged_boot().await?;
        let path = {
            let guard = self
                .current_snapshot
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            match guard.as_ref() {
                Some(s) => (s.path.clone(), s.meta.clone()),
                None => return Ok(()),
            }
        };
        let (path, meta) = path;
        let captured: nanobpmn_engine_core::EngineSnapshot =
            tokio::task::spawn_blocking(move || -> std::io::Result<_> {
                let f = std::fs::File::open(&path)?;
                nano_server_storage::snapstream::read_streaming_engine_snapshot_from(f)
            })
            .await??;
        self.adopt_engine_snapshot(captured, &meta).await
    }

    /// The ONE snapshot-adoption routine (#1405), shared by boot-time adoption
    /// ([`restore_from_current_snapshot`](Self::restore_from_current_snapshot))
    /// and runtime `install_snapshot`: rebuilds the engine from `captured` IN
    /// PLACE (keeping the journal's exporter / partition / var-store / spill
    /// wiring) and then makes that state the journal's durable recovery base
    /// (see below).
    /// Adopting without checkpointing would leave a journal that lacks the
    /// snapshot's state; once a later entry is journaled, a restart prefers that
    /// journal and silently loses every snapshot-only instance.
    ///
    /// The adopted state's applied record is DERIVED from the snapshot's Raft
    /// `meta` (the single source of truth), never trusted from the engine body:
    /// a legacy snapshot body decodes with `raft_applied = None`, and
    /// checkpointing that would let a crash before the snapshot pointer is
    /// published boot with `last_applied = None` and re-execute committed
    /// creates.
    async fn adopt_engine_snapshot(
        &self,
        mut captured: nanobpmn_engine_core::EngineSnapshot,
        meta: &SnapshotMeta<NodeId, BasicNode>,
    ) -> anyhow::Result<()> {
        // Carry the snapshot's chain digest (#1664) across the re-derivation:
        // the body's last applied record holds the chain at the snapshot's
        // index (only Blank entries, which leave the chain unchanged, can lie
        // between that record and `meta`), so the installed replica resumes
        // the SAME chain — base included — as the replica that built it.
        let carried_digest = captured
            .raft_applied
            .as_ref()
            .filter(|(index, _)| meta.last_log_id.is_some_and(|l| *index <= l.index))
            .and_then(|(_, state)| entry_digest_of(state));
        captured.raft_applied = match meta.last_log_id {
            Some(log_id) => Some((
                log_id.index,
                journaled_raft_state(log_id, &meta.last_membership, carried_digest)?,
            )),
            None => None,
        };
        // The checkpoint permit is acquired BEFORE the engine is restored and
        // held through the base publication, and restore + checkpoint run in
        // ONE actor turn: a periodic checkpoint can therefore never capture the
        // adopted state (and overwrite its variables) between the restore and
        // the base publication, which a crash would leave as an old snapshot
        // paired with adopted variables.
        let permit = self.adoption_checkpoint_permit().await;
        self.engine
            .with(move |journal| journal.adopt_snapshot_as_base(captured, permit.as_ref()))
            .await
            .map_err(|e| anyhow::anyhow!("checkpointing the adopted Raft snapshot failed: {e}"))
    }

    /// Re-seeds the digest ledger (#1664) from the journal's last applied
    /// record — after a snapshot install or a boot restore replaced the state
    /// the previously recorded chains described.
    async fn reseed_digest_from_journal(&self) {
        self.digest.reset();
        let recorded = self.engine.with(|journal| journal.raft_applied()).await;
        if let Some((index, state)) = recorded
            && let Some(chain) = nano_server_storage::digest::chain_of_raft_state(&state)
        {
            self.digest.record(index, chain);
        }
    }

    /// Fail-stops this replica on a detected divergence (ADR 0066 slice 5,
    /// #1664) and returns the `StorageError` that shuts its Raft core down:
    ///
    /// - raises the operator alert (`nanobpm_raft_divergence_total` + an error
    ///   log naming the index and both digests) and latches the divergence
    ///   ([`RaftPartition::divergence`]);
    /// - FENCES the journal (as an aborted entry does, #1405), so nothing more
    ///   is applied, snapshotted or served from the diverged state and the
    ///   rebuild reconstructs the engine instead of reusing it;
    /// - quarantines (renames, never deletes — kept for forensics) the local
    ///   snapshot pointer, so the rebuild cannot restore a possibly diverged
    ///   local snapshot and instead resyncs from the leader's snapshot.
    ///
    /// The divergent journal is left untouched for forensics. A leader never
    /// adopts a follower's state: only followers compare.
    async fn fail_stop_divergence(&self, divergence: Divergence) -> StorageError<NodeId> {
        let partition_id = self.partition_id();
        crate::metrics::inc_raft_divergence(partition_id, self.node_id);
        tracing::error!(
            partition = partition_id,
            node = self.node_id,
            index = divergence.index,
            detected_at = divergence.detected_at,
            leader_digest = %divergence.leader,
            local_digest = %divergence.local,
            "REPLICA DIVERGENCE (ADR 0066 #1664): this follower's chain digest disagrees with the \
             leader's at the same index — fail-stopping apply; the partition resyncs from the \
             leader's snapshot"
        );
        // Latch + quarantine under the snapshot publication lock (#1664
        // review): an in-flight build/install that publishes afterwards sees
        // the latch under that same lock and refuses, so a diverged state can
        // never become the durable boot baseline again after the quarantine.
        {
            let _publish = self.engine.snapshot_publish_lock().await;
            self.digest.set_diverged(divergence.clone());
            // Crash-durable marker (#1691) BEFORE the quarantine: a restart
            // must never resume the diverged journal, and a self-consistent
            // diverged chain passes replay verification on its own. Anchored
            // at the engine journal's durable dir when it has one, so a
            // volatile-LOG member over a durable journal (a fresh receiver)
            // is still fenced at its stable per-partition location.
            if let Err(e) = persist_divergence_fence(self.marker(), &divergence) {
                tracing::error!(
                    marker = ?self.marker(),
                    error = %e,
                    "could not persist the divergence marker (#1691)"
                );
            }
            quarantine_snapshot_ptr(&self.snapshot_dir, divergence.detected_at);
        }
        self.engine.with(|journal| journal.abort_raft_entry()).await;
        StorageError::from_io_error(
            ErrorSubject::StateMachine,
            ErrorVerb::Write,
            std::io::Error::other(divergence.to_string()),
        )
    }

    /// Selects the NEWEST consistent boot state for a durable member (#1405):
    /// the journal-rebuilt engine (applied index = its last
    /// [`Event::RaftEntryApplied`] record) or the durable Raft snapshot
    /// (applied index = its meta), together with the matching applied/membership
    /// metadata. The engine was rebuilt from the journal, so when the journal is
    /// at or ahead of the snapshot restoring the OLDER snapshot over it would
    /// discard the journaled suffix — and openraft would then re-execute (and
    /// re-journal) that suffix, running every non-idempotent create twice.
    /// Only a snapshot strictly ahead of the journal (or a journal with no
    /// applied-entry record at all) is restored. The single canonical boot-state
    /// rule for every durable bootstrap path.
    ///
    /// Fails closed when the crash-durable divergence marker (#1691) is
    /// present: the local journal/snapshot is known-diverged and must not be
    /// adopted — the member resyncs from the leader (fresh receiver, or an
    /// installed leader snapshot, which clears the marker).
    async fn restore_newest_boot_state(&self) -> anyhow::Result<()> {
        self.refuse_diverged_boot().await?;
        let journaled = self.journaled_applied().await?;
        let snapshot = self
            .current_snapshot
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .and_then(|s| s.meta.last_log_id);
        match (journaled, snapshot) {
            (Some(journal), Some(snap)) if snap > journal.log_id => {
                // The snapshot is strictly newer: install it (its metadata was
                // adopted in `new`); openraft replays only the tail after it.
                self.restore_from_current_snapshot().await
            }
            (Some(_), _) => self.seed_last_applied_from_journal().await,
            (None, Some(_)) => self.restore_from_current_snapshot().await,
            (None, None) => Ok(()),
        }?;
        self.reseed_digest_from_journal().await;
        Ok(())
    }

    /// Refuses to adopt local state when the durable divergence marker
    /// (#1691) is present. It does not re-latch in memory: the refused member
    /// never runs, and a latch would refuse the very leader install that
    /// clears the marker.
    /// The single boot-time divergence gate (#1691), run by EVERY bootstrap
    /// constructor before the member is created: when the partition's marker is
    /// present the boot fails closed with a typed [`DivergedBootRefused`] and
    /// the engine is fenced — a refused member is never hosted, and with no
    /// Raft member registered the server's direct (non-Raft) write paths would
    /// otherwise append to the very known-diverged journal this refusal
    /// protects. The journal's fence fails every command closed until the
    /// operator remedy (wipe + rejoin, or a leader resync).
    async fn refuse_diverged_boot(&self) -> anyhow::Result<()> {
        if let Err(refused) = self.refuse_diverged_local_state() {
            self.engine.with(|journal| journal.abort_raft_entry()).await;
            return Err(refused);
        }
        Ok(())
    }

    fn refuse_diverged_local_state(&self) -> anyhow::Result<()> {
        match read_divergence_marker(self.marker()) {
            None => Ok(()),
            Some(divergence) => Err(DivergedBootRefused {
                partition_id: self.partition_id(),
                marker: self.marker().to_path_buf(),
                divergence,
            }
            .into()),
        }
    }

    /// Acquires the journal's checkpoint permit for an adoption (#1405), off
    /// the engine actor and before entering it (the periodic checkpoint takes
    /// it the same way), so adoption is serialized with any in-flight periodic
    /// capture -> publish cycle without the two deadlocking on the actor.
    async fn adoption_checkpoint_permit(
        &self,
    ) -> Option<nano_server_storage::seglog::CheckpointPermit> {
        let seg = self.engine.with(|journal| journal.seg_shared()).await;
        match seg {
            Some(seg) => {
                #[cfg(test)]
                self.adoption_permit_waiting.notify_one();
                Some(seg.checkpoint_permit().await)
            }
            None => None,
        }
    }

    /// Decodes the journal's last [`Event::RaftEntryApplied`] record, if any.
    /// An undecodable record fails closed rather than guessing.
    async fn journaled_applied(&self) -> anyhow::Result<Option<JournaledRaftState>> {
        let Some((index, raft_state)) = self.engine.with(|journal| journal.raft_applied()).await
        else {
            return Ok(None);
        };
        serde_json::from_str(&raft_state).map(Some).map_err(|e| {
            anyhow::anyhow!("undecodable Raft applied-entry record at index {index}: {e}")
        })
    }

    /// Seeds `last_applied` (and the membership it established) from the
    /// journal's last [`Event::RaftEntryApplied`] record (#1405), when it is
    /// AHEAD of what the state machine already knows (no Raft snapshot, or an
    /// older one). The engine was rebuilt from that journal, so every entry at
    /// or below the record is already applied; without the seed openraft would
    /// re-apply them from `last_applied = None` and execute non-idempotent
    /// commands twice. An undecodable record fails closed (bootstrap errors)
    /// rather than guessing.
    async fn seed_last_applied_from_journal(&self) -> anyhow::Result<()> {
        let Some(recorded) = self.journaled_applied().await? else {
            return Ok(());
        };
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if Some(recorded.log_id) > inner.last_applied {
            tracing::info!(
                partition = inner.partition_id,
                last_applied = %recorded.log_id,
                "raft: seeding last_applied from the journal's applied-entry record (#1405)"
            );
            inner.last_applied = Some(recorded.log_id);
            inner.last_membership = recorded.membership;
        }
        Ok(())
    }

    /// Test-only install variant (#1488 review regression): runs the whole
    /// publish side (promote, durable pointer, size metric, reap, cache) but
    /// skips the engine adoption, so a test can interleave an install publish
    /// with a paused build on the SAME engine — the adoption's checkpoint
    /// permit is held by that build's capture path, and the state being
    /// adopted is that engine's own.
    #[cfg(test)]
    #[allow(
        clippy::result_large_err,
        reason = "test helper returning openraft's StorageError verbatim; the production install signature is fixed by the RaftStateMachine trait"
    )]
    async fn install_snapshot_skip_adoption_for_test(
        &self,
        meta: &SnapshotMeta<NodeId, BasicNode>,
        snapshot: Box<SnapshotFile>,
    ) -> Result<(), StorageError<NodeId>> {
        self.install_snapshot_inner(meta, snapshot, false).await
    }

    #[allow(
        clippy::result_large_err,
        reason = "internal split of install_snapshot, whose signature (and Err size) is fixed by the RaftStateMachine trait"
    )]
    async fn install_snapshot_inner(
        &self,
        meta: &SnapshotMeta<NodeId, BasicNode>,
        snapshot: Box<SnapshotFile>,
        adopt: bool,
    ) -> Result<(), StorageError<NodeId>> {
        // Engine lifecycle lock (#1473): held SHARED across the WHOLE install —
        // deserialize, publish the pointer, adopt into the engine. A retired
        // member is refused BEFORE deserialization or adoption (so an old
        // snapshot can never overwrite the engine a successor reuses), and
        // retirement cannot complete while an install is mid-flight. Lock
        // order: lifecycle → the snapshot publication lock (the publish) →
        // the journal's checkpoint permit (the adoption); the publication
        // lock is always released before the checkpoint permit is taken.
        let _lifecycle = self.enter_lifecycle().await.ok_or_else(|| {
            PartitionStateMachine::retired_error(
                ErrorSubject::Snapshot(None),
                ErrorVerb::Write,
                "install a Raft snapshot",
            )
        })?;
        let SnapshotFile {
            file,
            path,
            in_flight,
        } = *snapshot;
        // Register the received `incoming-*.tmp` file in flight from here until
        // its promotion rename below (#1488 review): a concurrent build's reap
        // matches every `snap-`/`incoming-` artifact, so an unregistered
        // receive would be deleted out from under the promotion.
        let _received_in_flight = in_flight
            .unwrap_or_else(|| InFlightSnapshot::register(&self.in_flight_snapshots, &path));

        // Stream-deserialize the received chunked snapshot (#1337) from a
        // blocking task: read the control skeleton, then restore each instance
        // chunk-by-chunk, so the receive side never holds more than one chunk in
        // flight before it is folded into the rebuilt state. openraft leaves the
        // write cursor at the end, so rewind first.
        let std_file = file.into_std().await;
        let mut captured: nanobpmn_engine_core::EngineSnapshot = tokio::task::spawn_blocking(
            move || -> std::io::Result<nanobpmn_engine_core::EngineSnapshot> {
                use std::io::Seek;
                let mut f = std_file;
                f.seek(std::io::SeekFrom::Start(0))?;
                nano_server_storage::snapstream::read_streaming_engine_snapshot_from(f)
            },
        )
        .await
        .map_err(|e| StorageIOError::read_snapshot(Some(meta.signature()), &e))?
        .map_err(|e| StorageIOError::read_snapshot(Some(meta.signature()), &e))?;

        // Promote the received file to the current snapshot (a rename within the
        // same dir — cheap, no re-serialize, no extra copy) and drop the old one.
        // The name is generation-stamped (#1473) so a late predecessor install
        // can never collide with the successor's artifacts on the reopened dir.
        let snapshot_idx = self.snapshot_idx.fetch_add(1, Ordering::Relaxed) + 1;
        let current_path = self.snapshot_dir.join(format!(
            "snap-installed-g{}-{snapshot_idx}.bin",
            self.generation
        ));
        // In flight until published (#1488): a concurrent build's reap must not
        // delete the promoted-but-unpublished file.
        let _in_flight = InFlightSnapshot::register(&self.in_flight_snapshots, &current_path);
        std::fs::rename(&path, &current_path).map_err(|e| {
            StorageIOError::write_snapshot(
                Some(meta.signature()),
                &std::io::Error::new(
                    e.kind(),
                    format!("promote {path:?} -> {current_path:?}: {e}"),
                ),
            )
        })?;
        // fsync the promoted file, then record it as the durable current snapshot
        // BEFORE unlinking the one it replaces — an installed snapshot is just as
        // much a restart recovery point as a locally-built one, and the log store
        // will purge below it (see [`PersistedSnapshotPtr`]).
        if let Ok(f) = std::fs::File::open(&current_path) {
            let _ = f.sync_all();
        }
        // Serialize publication with reaping (#1488 review): the durable
        // pointer write, the current-snapshot cache update, and the
        // superseded-artifact reap run under the partition's snapshot
        // publication lock, so a concurrent build's sweep can never delete
        // the file this install just made the durable recovery point (the
        // in-flight guard alone cannot: it drops when this install returns,
        // while the build's sweep may run afterwards). The lock is dropped
        // BEFORE the adoption below — adoption takes the journal's checkpoint
        // permit, a different lock domain that must never be held together
        // with the publication lock.
        // #3927 review: the latch this replica must carry over the installed
        // body. It is written INTO the published `.bin` (re-serialized before
        // publication), so the one body this replica holds is the truth for a
        // local restart AND for every snapshot it later forwards as leader
        // (`get_current_snapshot` streams this file): no side record that a
        // forwarded snapshot could drop.
        let carry_latch = !captured.state.subscription_process_id_latched
            && self
                .engine
                .with(|journal| journal.subscription_process_id_latch_to_carry())
                .await;
        if carry_latch {
            captured.state.subscription_process_id_latched = true;
            let _in_flight_tmp = InFlightSnapshot::register(
                &self.in_flight_snapshots,
                &current_path.with_extension("tmp"),
            );
            let body = captured.clone();
            let write_path = current_path.clone();
            let covered = meta.last_log_id.map(|l| l.index).unwrap_or(0);
            let rewritten = tokio::task::spawn_blocking(move || {
                rewrite_installed_snapshot_body(&write_path, covered, body)
            })
            .await
            .map_err(|e| {
                StorageIOError::write_snapshot(Some(meta.signature()), &std::io::Error::other(e))
            })?;
            if let Err(e) = rewritten {
                let _ = std::fs::remove_file(&current_path);
                return Err(StorageIOError::write_snapshot(Some(meta.signature()), &e).into());
            }
        }
        let publish_guard: SnapshotPublishGuard = self.engine.snapshot_publish_lock().await;
        // A latched divergence (#1664 review) refuses publication under the
        // lock the latch is set under: never publish onto a diverged member.
        if let Some(d) = self.digest.divergence() {
            let _ = std::fs::remove_file(&current_path);
            return Err(StorageIOError::write_snapshot(
                Some(meta.signature()),
                &std::io::Error::other(d.to_string()),
            )
            .into());
        }
        // Never regress the published snapshot (#1488 review): if a newer
        // snapshot is already published, this install is stale — discard its
        // file and leave the pointer, cache and engine untouched.
        if published_snapshot_supersedes(&self.current_snapshot, meta).is_some() {
            let _ = std::fs::remove_file(&current_path);
            return Ok(());
        }
        let stored = StoredSnapshot {
            meta: meta.clone(),
            path: current_path,
        };
        write_snapshot_ptr(&self.snapshot_dir, &stored)
            .map_err(|e| StorageIOError::write_snapshot(Some(meta.signature()), &e))?;
        // #1488: publish the installed snapshot's per-partition/per-replica size
        // (+ the oversize alert) and promptly reap every OTHER superseded
        // snapshot artifact on this follower — under a catch-up retry loop the
        // orphaned leftovers are multi-GB each (the #100 follower blowup) and
        // must not accumulate until the next process restart sweeps them.
        let partition_id = self.partition_id();
        let installed_bytes = std::fs::metadata(&stored.path)
            .map(|m| m.len())
            .unwrap_or(0);
        observe_snapshot_file_size(partition_id, self.node_id, installed_bytes);
        reap_superseded_snapshots(
            &self.snapshot_dir,
            &stored.path,
            &self.in_flight_snapshots,
            partition_id,
            self.node_id,
        );
        let previous = self
            .current_snapshot
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .replace(stored);
        if let Some(previous) = previous {
            let _ = std::fs::remove_file(&previous.path);
        }
        // Publication + reap are complete: release the publication lock BEFORE
        // the adoption below enters the journal's checkpoint-permit domain.
        drop(publish_guard);

        if adopt {
            // Rebuild the engine actor's state from the captured snapshot IN
            // PLACE. The engine journal is in-memory under Raft (the Raft log is
            // the durable tier), so adopting the snapshot's engine state is the
            // install — but the journal's read-model exporter wiring (and
            // partition id / var store / spill tiers) MUST survive it, or an
            // owned partition catching up via a snapshot install stops
            // projecting and leaks its completed backlog. Adopt it through the
            // single adoption routine, which also checkpoints it as the
            // journal's recovery base BEFORE any later entry is accepted
            // (#1405). The captured engine state carries the snapshot's applied
            // record, so a crash before the pointer above is published still
            // boots from a journal that wins at the snapshot's index. Fail
            // closed: a replica whose journal cannot hold the base must not
            // keep applying.
            self.adopt_engine_snapshot(captured, meta)
                .await
                .map_err(|e| {
                    StorageIOError::write_snapshot(
                        Some(meta.signature()),
                        &std::io::Error::other(e.to_string()),
                    )
                })?;
        }

        if adopt {
            // The installed state carries the snapshot's chain (#1664).
            self.reseed_digest_from_journal().await;
            // Only NOW — the leader's state adopted AND checkpointed as the
            // journal's recovery base — is the divergent local state gone, so
            // only now may the crash-durable marker (#1691) be cleared. A
            // crash or adoption/checkpoint failure before this point keeps the
            // marker and the next boot still refuses the diverged journal.
            // Cleared under the publication lock the divergence latch +
            // marker are published under, so a divergence detected
            // concurrently is never erased.
            let _publish = self.engine.snapshot_publish_lock().await;
            if let Some(d) = self.digest.divergence() {
                return Err(StorageIOError::write_snapshot(
                    Some(meta.signature()),
                    &std::io::Error::other(d.to_string()),
                )
                .into());
            }
            clear_divergence_marker(self.marker())
                .map_err(|e| StorageIOError::write_snapshot(Some(meta.signature()), &e))?;
            // The authoritative state is adopted, checkpointed and the marker
            // durably cleared: a recovery-only member (#1701) now continues
            // as a normal replica and applies the leader's log from here on.
            // Clear the journal's divergence-recovery mode with it (#1608
            // review): the adopted base IS the authoritative state, so a
            // later ordinary adoption may backfill again — but only from
            // history written AFTER this adoption: the adoption durably
            // raised the journal's backfill floor past the diverged
            // pre-recovery prefix, which stays in the sealed segments / cold
            // archive and is never folded in again (nor on restart).
            self.engine
                .with(|journal| journal.set_divergence_recovery(false))
                .await;
            self.recovering.store(false, Ordering::SeqCst);
        }
        {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.last_applied = meta.last_log_id;
            inner.last_membership = meta.last_membership.clone();
        }
        Ok(())
    }
}

/// Filename prefix for the per-process, per-partition snapshot staging dirs a
/// volatile-log member anchors its snapshots under (see
/// [`PartitionStateMachine::temp_snapshot_dir`]). Shared with
/// [`sweep_orphaned_snapshot_dirs`] so creation and cleanup never drift.
const RAFT_SNAPSHOT_DIR_PREFIX: &str = "nanobpmn-raftsnap-";

/// Upper bound on how long [`RaftPartition::retire`] waits for in-flight
/// detached snapshot builds to drain before giving up on reclaiming the volatile
/// snapshot dir (#1473). A build normally finishes in well under a second (one
/// bounded serialize + fsync); 30 s bounds the wait against a wedged build
/// without blocking a rebuild forever — past it the dir is left for the next
/// boot's orphan sweep.
const RETIRE_DRAIN_BOUND: std::time::Duration = std::time::Duration::from_secs(30);

/// Whether `pid` names a live process. Linux-only signal via `/proc/<pid>`; on
/// other platforms (dev/test) we conservatively report "alive" so the sweep
/// never removes a dir it cannot prove is orphaned.
fn pid_is_alive(pid: u32) -> bool {
    if cfg!(target_os = "linux") {
        std::path::Path::new(&format!("/proc/{pid}")).exists()
    } else {
        true
    }
}

/// Remove orphaned per-process snapshot staging dirs left in the system temp dir
/// by dead nano processes. Each volatile-log (receiver / failover) member anchors
/// its snapshots under `nanobpmn-raftsnap-<pid>-p<part>-<ts>`; a member rebuild
/// (new ts) or a process restart (new pid) orphans the old dir, and an aborted
/// `InstallSnapshot` can leave a multi-GB partial inside it. Nothing else ever
/// reclaims them, so across restarts they can fill the disk (observed: 175+ GB on
/// a soak node, tripping the deploy disk preflight). Swept once at raft bootstrap:
/// a dir is removed only when its embedded pid is neither this process nor a live
/// one, so a co-located nano instance is never disturbed.
pub fn sweep_orphaned_snapshot_dirs() {
    let me = std::process::id();
    let Ok(entries) = std::fs::read_dir(std::env::temp_dir()) else {
        return;
    };
    for entry in entries.flatten() {
        if !entry.file_type().map(|t| t.is_dir()).unwrap_or(false) {
            continue;
        }
        let name = entry.file_name();
        let Some(pid) = name
            .to_str()
            .and_then(|n| n.strip_prefix(RAFT_SNAPSHOT_DIR_PREFIX))
            .and_then(|rest| rest.split('-').next())
            .and_then(|pid| pid.parse::<u32>().ok())
        else {
            continue;
        };
        if pid == me || pid_is_alive(pid) {
            continue;
        }
        let path = entry.path();
        tracing::info!(
            ?path,
            orphaned_pid = pid,
            "reclaiming orphaned raft snapshot staging dir"
        );
        let _ = std::fs::remove_dir_all(&path);
    }
}

/// A point-in-time snapshot builder: holds an [`EngineSnapshot`] and metadata
/// captured atomically (relative to `apply`) when the state-machine worker minted
/// it, so [`build_snapshot`](RaftSnapshotBuilder::build_snapshot) only has to
/// serialize an already-consistent state — no engine round-trip, no race with a
/// concurrent apply.
///
/// `captured` holds the streaming capture parts ([`Journal::streaming_snapshot_parts`]):
/// the control skeleton, the resident per-instance payloads, the cold routing
/// keys, and the store handles to resolve off-heap rows. `build_snapshot`
/// streams them to disk in bounded chunks, so the whole cold/spilled set is
/// never folded into one in-memory `EngineSnapshot` (#1337). The serialize is
/// **fail-closed**: if any cold/spilled row will not read, `build_snapshot`
/// returns a [`StorageError`] **before** publishing anything, so openraft treats
/// the build as failed and — critically — does **not** purge the covered log. An
/// incomplete snapshot is therefore never minted as the durable recovery point:
/// the log that can still regenerate the omitted state is preserved intact on
/// disk, so no data is lost. This is a hard fail-stop, not a graceful retry:
/// openraft propagates the `StorageError` as a `Fatal`, which drives this
/// partition's Raft core to [`ServerState::Shutdown`](openraft::ServerState::Shutdown)
/// (see [`is_shutdown`](RaftPartition::is_shutdown)). There is no auto-restart
/// in this crate, so the partition stops applying entries and every
/// instance/job routed here is stranded until the process is restarted — at
/// which point recovery replays the preserved log. The unreadable payload is
/// thus traded for availability loss, never data loss.
pub struct PartitionSnapshotBuilder {
    sm: Arc<PartitionStateMachine>,
    /// The streaming capture parts (#1337): a small control skeleton plus the
    /// resident per-instance payloads, the cold routing keys, and the store
    /// handles to resolve off-heap rows during the streaming serialize. `None`
    /// once taken by `build_snapshot`, or when the journal was fenced after an
    /// aborted Raft entry (#1405) so no capture was taken. Holding the parts — rather than one folded
    /// `EngineSnapshot` — is what lets `build_snapshot` stream the cold set
    /// straight from the spill store to disk without materializing it in RAM.
    captured: Option<(
        nano_server_storage::snapstream::StreamingCapture,
        Vec<nanobpmn_engine_core::Key>,
        nano_server_storage::snapstream::SpillStores,
    )>,
    last_applied: Option<LogId<NodeId>>,
    last_membership: StoredMembership<NodeId, BasicNode>,
    /// Test-only barrier waited on just before the build takes the snapshot
    /// publication lock (#1488 review regression): lets a test hold a build at
    /// "file written, publish not yet started" while a concurrent install
    /// publishes and returns, deterministically forcing the
    /// build-sweep-after-install-publish interleaving the snapshot publication
    /// lock protects against.
    #[cfg(test)]
    test_writer_barrier: Option<Arc<tokio::sync::Barrier>>,
    /// Test-only `(reached, release)` barrier pair (#1488 review regression):
    /// parks the build INSIDE the publication lock — after the pointer +
    /// cache publish, before the reap — so a test can prove a competing
    /// publisher cannot publish until this one releases the lock.
    #[cfg(test)]
    test_publish_barrier: Option<(Arc<tokio::sync::Barrier>, Arc<tokio::sync::Barrier>)>,
}

impl RaftSnapshotBuilder<RaftConfig> for PartitionSnapshotBuilder {
    async fn build_snapshot(&mut self) -> Result<Snapshot<RaftConfig>, StorageError<NodeId>> {
        // Fail closed: refuse to publish a snapshot whose off-heap fold was
        // incomplete. openraft purges the log this snapshot subsumes as soon as a
        // `build_snapshot` succeeds, so sealing an incomplete capture here would
        // permanently discard the only copy of the omitted cold/spilled state.
        // Returning an error aborts the build before the durable pointer is
        // written and before the log is purged, so the covered log is preserved
        // and no data is lost. Note this is a hard fail-stop, not a retry:
        // openraft propagates this `StorageError` as a `Fatal`, shutting down this
        // partition's Raft core (`ServerState::Shutdown`, see `is_shutdown`). The
        // partition then stops applying entries and strands its instances/jobs
        // until the process restarts and replays the preserved log — availability
        // is sacrificed to guarantee the omitted state is never lost.
        let (capture, cold_keys, stores) = self.captured.take().ok_or_else(|| {
            StorageError::from_io_error(
                ErrorSubject::Snapshot(None),
                ErrorVerb::Write,
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "refusing to build a Raft snapshot: no streaming capture (the \
                     journal is fenced after an aborted Raft entry, #1405, or the parts \
                     were already consumed by a second build_snapshot call); aborting \
                     before the covered log is purged",
                ),
            )
        })?;
        let snapshot_idx = self.sm.snapshot_idx.fetch_add(1, Ordering::Relaxed) + 1;
        let snapshot_id = if let Some(last) = self.last_applied {
            format!("{}-{}-{}", last.leader_id, last.index, snapshot_idx)
        } else {
            format!("--{snapshot_idx}")
        };

        let meta = SnapshotMeta {
            last_log_id: self.last_applied,
            last_membership: self.last_membership.clone(),
            snapshot_id,
        };

        // Stream the state capture straight to disk in bounded chunks (#1337)
        // rather than folding the whole cold/spilled set into one in-memory
        // `EngineSnapshot` and serializing it. The control skeleton + resident
        // payloads are already captured; each cold instance is read row-by-row
        // from the spill store and each spilled variable map resolved as it
        // serializes, so the peak transient is one chunk, never the whole
        // working set. Fail-closed: an unreadable cold/spilled row aborts the
        // write (a `StorageError`) before the durable pointer is written and
        // before the log is purged — exactly the old fail-closed fold semantics.
        //
        // Fix B: cap concurrent snapshot builds across this node's partitions. While
        // the resident SM is large (a returning owner / failover incumbent, see
        // `snapshot_recovery_engaged`) take the whole pool so the co-hosted reclaim
        // builds serialize onto the shared disk one at a time instead of piling four
        // simultaneous large fsyncs (~7x fsync amplification). Held across the
        // serialize + `sync_all` (+ the durable-pointer fsync) until this returns.
        let build_permits = if snapshot_recovery_engaged() {
            snapshot_build_concurrency()
        } else {
            1
        };
        let _build_permit = snapshot_build_sem().acquire_many(build_permits).await.ok();
        // Enter the engine lifecycle lock (#1473) AFTER the build semaphore (the
        // documented lock order) and hold it across the whole serialize +
        // publish: this build is a DETACHED task openraft never joins, so
        // without it a build could write into a snapshot dir its successor
        // reopened. A retired member is refused HERE, before any file I/O; and
        // retirement cannot complete while this guard is held.
        let _lifecycle = self.sm.enter_lifecycle().await.ok_or_else(|| {
            PartitionStateMachine::retired_error(
                ErrorSubject::Snapshot(None),
                ErrorVerb::Write,
                "build a Raft snapshot",
            )
        })?;
        // Generation-stamped name (#1473): a predecessor build that outlives its
        // member can never collide with the successor's `snap-g<N+1>-…` names on
        // the reopened durable dir.
        let path = self
            .sm
            .snapshot_dir
            .join(format!("snap-g{}-{snapshot_idx}.bin", self.sm.generation));
        // Register the path as in flight BEFORE the file exists (#1488), so a
        // concurrent install's reap never deletes it mid-write / pre-publish.
        // The streaming writer stages the body in `path.with_extension("tmp")`
        // and renames it into place, so the `.tmp` staging file is registered
        // too — it matches the reaper's `snap-` prefix and is otherwise
        // deletable out from under the writer's reopen/rename.
        let _in_flight = InFlightSnapshot::register(&self.sm.in_flight_snapshots, &path);
        let _in_flight_tmp =
            InFlightSnapshot::register(&self.sm.in_flight_snapshots, &path.with_extension("tmp"));
        let covered = self.last_applied.map(|l| l.index).unwrap_or(0);
        let serialize_start = std::time::Instant::now();
        // The streaming serialize blocks on file I/O and the spill-store reads;
        // run it on a blocking task (not the async executor / engine actor). The
        // store handles were captured on the engine thread, so this is purely
        // synchronous — no nested engine round-trip.
        let write_path = path.clone();
        let write_result = tokio::task::spawn_blocking(move || {
            // A post-latch snapshot is written at the format its state
            // requires, which a member predating the latch refuses; before
            // the latch an old member of the mixed cluster can still install
            // it (#2404, #2660).
            let header = nano_server_storage::seglog::snapshot_envelope_header_line(
                write_path
                    .parent()
                    .unwrap_or_else(|| std::path::Path::new(".")),
                capture.state().snapshot_format_version(),
            )?;
            nano_server_storage::snapstream::write_streaming_snapshot_from_stores(
                &write_path,
                &header,
                covered,
                // Not a seglog journal base: no rebase-floor identity (#1405).
                None,
                capture,
                &cold_keys,
                stores,
                // Raft snapshots are self-contained (never lean/control-only):
                // resolve every spilled placeholder so a follower installs every
                // variable with no dependency on any store.
                false,
            )
        })
        .await
        .map_err(|e| {
            StorageIOError::write_snapshot(Some(meta.signature()), &std::io::Error::other(e))
        })?;
        // Fail closed: an unreadable off-heap row aborts the build before the
        // durable pointer is written and before openraft purges the covered log.
        write_result.map_err(|e| StorageIOError::write_snapshot(Some(meta.signature()), &e))?;

        let file = std::fs::File::open(&path)
            .map_err(|e| StorageIOError::read_snapshot(Some(meta.signature()), &e))?;
        let serialize_dur = serialize_start.elapsed();
        let snapshot_bytes = file.metadata().map(|m| m.len()).unwrap_or(0);
        // Durable enough to serve to a follower even across a crash: the log is
        // still the authoritative tier, but a torn snapshot must never be shipped.
        let fsync_start = std::time::Instant::now();
        file.sync_all()
            .map_err(|e| StorageIOError::write_snapshot(Some(meta.signature()), &e))?;
        // Attribute the returning-owner recovery notch to snapshot-build IO: a
        // large resident SM makes this serialize + sync_all stall the shared
        // Raft-log fsync path (see nanobpm_raft_snapshot_* metrics).
        crate::metrics::observe_snapshot_build(
            serialize_dur,
            fsync_start.elapsed(),
            snapshot_bytes,
        );

        // Record the durable pointer to this snapshot BEFORE anything unlinks the
        // one it replaces AND before build_snapshot returns: openraft may purge
        // the log this snapshot subsumes as soon as it returns, so a restartable
        // recovery point must already be on disk (see [`PersistedSnapshotPtr`]).
        // The publish + reap below run under the partition's snapshot
        // publication lock (#1488 review): a concurrent install's publish can
        // then never interleave with this sweep, so the sweep can never delete
        // a file the install just made the durable recovery point.
        //
        // Test-only barrier (#1488 review regression): park the build just
        // BEFORE it takes the publication lock, so a test can interleave a
        // full install publish+return and then release this build into its
        // publish+sweep — the exact "build sweeps after the install's guard
        // dropped" interleaving the publication lock protects against.
        #[cfg(test)]
        if let Some(barrier) = self.test_writer_barrier.take() {
            barrier.wait().await;
        }
        let _publish = self.sm.engine.snapshot_publish_lock().await;
        // A latched divergence (#1664 review) refuses publication under the
        // lock the latch is set under: an already-captured build must never
        // republish the diverged state as the boot baseline.
        if let Some(d) = self.sm.digest.divergence() {
            let _ = std::fs::remove_file(&path);
            return Err(StorageIOError::write_snapshot(
                Some(meta.signature()),
                &std::io::Error::other(d.to_string()),
            )
            .into());
        }
        // Never regress the published snapshot (#1488 review): a build
        // captured at index N that reaches publication after a concurrent
        // install already published M > N must not replace the pointer/cache
        // (OpenRaft may already purge through M). Discard this stale build and
        // hand back the newer published snapshot instead.
        let newer = published_snapshot_supersedes(&self.sm.current_snapshot, &meta);
        if let Some(newer) = newer {
            let _ = std::fs::remove_file(&path);
            let tokio_file = tokio::fs::File::open(&newer.path)
                .await
                .map_err(|e| StorageIOError::read_snapshot(Some(newer.meta.signature()), &e))?;
            return Ok(Snapshot {
                meta: newer.meta,
                snapshot: Box::new(SnapshotFile {
                    file: tokio_file,
                    path: newer.path,
                    in_flight: None,
                }),
            });
        }
        let stored = StoredSnapshot {
            meta: meta.clone(),
            path: path.clone(),
        };
        write_snapshot_ptr(&self.sm.snapshot_dir, &stored)
            .map_err(|e| StorageIOError::write_snapshot(Some(meta.signature()), &e))?;

        // Publish as the current snapshot and unlink the file it replaces.
        let previous = self
            .sm
            .current_snapshot
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .replace(stored);
        if let Some(previous) = previous.filter(|p| p.path != path) {
            let _ = std::fs::remove_file(&previous.path);
        }
        self.sm.published_builds.fetch_add(1, Ordering::SeqCst);
        #[cfg(test)]
        if let Some((reached, release)) = self.test_publish_barrier.take() {
            reached.wait().await;
            release.wait().await;
        }
        // #1488: publish the per-partition/per-replica snapshot size (+ the
        // oversize alert) and reap every OTHER superseded artifact still in the
        // dir — an orphaned older-generation or un-tagged file must not
        // accumulate until the next process restart sweeps it.
        let partition_id = self.sm.partition_id();
        observe_snapshot_file_size(partition_id, self.sm.node_id, snapshot_bytes);
        reap_superseded_snapshots(
            &self.sm.snapshot_dir,
            &path,
            &self.sm.in_flight_snapshots,
            partition_id,
            self.sm.node_id,
        );

        let tokio_file = tokio::fs::File::open(&path)
            .await
            .map_err(|e| StorageIOError::read_snapshot(Some(meta.signature()), &e))?;
        Ok(Snapshot {
            meta,
            snapshot: Box::new(SnapshotFile {
                file: tokio_file,
                path,
                in_flight: None,
            }),
        })
    }
}

impl RaftStateMachine<RaftConfig> for Arc<PartitionStateMachine> {
    type SnapshotBuilder = PartitionSnapshotBuilder;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId<NodeId>>, StoredMembership<NodeId, BasicNode>), StorageError<NodeId>>
    {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Ok((inner.last_applied, inner.last_membership.clone()))
    }

    async fn apply<I>(
        &mut self,
        entries: I,
    ) -> Result<Vec<ReplicatedResponse>, StorageError<NodeId>>
    where
        I: IntoIterator<Item = Entry<RaftConfig>> + Send,
    {
        // Engine lifecycle lock (#1473): hold it SHARED for the whole batch, so a
        // retirement (exclusive) can neither land mid-batch nor be followed by
        // an apply that resumes from a durability barrier and submits entries
        // to an engine a successor now owns. A retired member is refused.
        let _lifecycle = self.enter_lifecycle().await.ok_or_else(|| {
            PartitionStateMachine::retired_error(
                ErrorSubject::StateMachine,
                ErrorVerb::Write,
                "apply a Raft entry",
            )
        })?;
        // Recovery-only member (#1701): refuse every entry BEFORE touching the
        // engine. Its local state is known-diverged; only an authoritative
        // leader snapshot may replace it, so nothing is applied on top of it.
        // The refusal is a fatal `StorageError` (the core stops, the
        // supervisor rebuilds the member, still in recovery) — never a silent
        // skip that would advance `last_applied` past unapplied entries.
        if self.recovering.load(Ordering::SeqCst) {
            return Err(StorageError::from_io_error(
                ErrorSubject::StateMachine,
                ErrorVerb::Write,
                std::io::Error::other(format!(
                    "partition {}: recovery-only member refuses to apply log entries until \
                     the leader's snapshot is installed (#1701)",
                    self.partition_id()
                )),
            ));
        }
        let mut responses = Vec::new();
        // Each Normal entry is a BATCH of commands. We apply the whole batch in a
        // single engine-actor round-trip (the actor runs them in submission order),
        // collecting each command's events + durable-commit barrier, then await all
        // the barriers together — so the journal's group-commit writer coalesces the
        // batch into one write+fsync instead of one fsync per command. We never hold
        // the std::Mutex across an engine `.await`.
        for entry in entries {
            let log_id = entry.log_id;
            match entry.payload {
                EntryPayload::Blank => {
                    // A Blank entry journals nothing, so the chain is unchanged.
                    self.digest.record_unchanged(log_id.index);
                    self.inner
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .last_applied = Some(log_id);
                    responses.push(ReplicatedResponse::default());
                }
                EntryPayload::Normal(batch) => {
                    // Entry-level atomic apply (#1405): apply every command of the
                    // batch against the LIVE journal in ONE actor hop, BUFFERING
                    // the events, then journal the WHOLE entry — every command's
                    // events plus a `RaftEntryApplied` record naming this log id —
                    // as ONE atomic journal frame with a single durability barrier.
                    // The reader drops a torn frame whole, so a crash can never
                    // keep part of an entry, and the journal knows atomically which
                    // entry it last applied (bootstrap seeds `last_applied` from it,
                    // see `seed_last_applied_from_journal`).
                    //
                    // Per-command error classification
                    // (`EngineError::is_environmental`, #1388):
                    //
                    // * DETERMINISTIC rejection — a pure function of `(command,
                    //   replicated state)`, identical on every replica. It is
                    //   recorded against its command and the batch CONTINUES.
                    //
                    // * ENVIRONMENTAL failure — an off-heap row THIS replica cannot
                    //   read. The entry FAILS CLOSED: the buffer is discarded (the
                    //   journal never sees any of the entry), `last_applied` does not
                    //   move, and a `StorageError` makes openraft shut this replica's
                    //   Raft core down. The live engine may hold the entry's partial
                    //   effects, but they were never durable: recovery rebuilds from
                    //   the journal, so nothing needs undoing and no non-idempotent
                    //   prefix command can execute twice.
                    //
                    // The command `kind` is captured alongside each outcome so the
                    // error-mapping phase below can apply the command-specific HTTP
                    // status contract (`engine_error_status_for`).
                    type ApplyOutcome = Result<
                        (
                            Arc<Vec<Event>>,
                            Option<crate::deploy_resolution::DeploymentResolution>,
                        ),
                        nanobpmn_engine_core::EngineError,
                    >;
                    // Divergence digest (ADR 0066 slice 5, #1664): compare the
                    // leader's claimed chain with ours at the same index BEFORE
                    // applying anything more — never continue on diverged state.
                    if let Some(claim) = batch.digest
                        && let Some(local) = self.digest.check(&claim)
                    {
                        return Err(self
                            .fail_stop_divergence(Divergence {
                                index: claim.index,
                                detected_at: log_id.index,
                                leader: claim.chain,
                                local,
                            })
                            .await);
                    }
                    let membership = self
                        .inner
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .last_membership
                        .clone();
                    // Track the applied voter/learner set so the batcher
                    // re-arms the digest cutover when membership changed
                    // while it was idle (#1715 review).
                    self.digest.note_membership(membership.membership());
                    let cutover = batch.digest_cutover;
                    type EntryOutcomes = Vec<(&'static str, ApplyOutcome)>;
                    let applied: std::io::Result<(
                        EntryOutcomes,
                        crate::journal::Commit,
                        EntryDigest,
                    )> = self
                        .engine
                        .with(move |journal| {
                            journal.begin_raft_entry();
                            let mut outcomes = Vec::with_capacity(batch.items.len());
                            for ReplicatedCommand {
                                command,
                                now,
                                operation_reference,
                                caller,
                                terminal_deadlines,
                                remote_buffered_delivery,
                                event_gateway_runtime,
                                boundary_canceling_listeners,
                                message_correlation_ack_v2,
                                start_dispatch_ack,
                                stored_value_bounds,
                                stored_value_bounds_v2,
                                fanout_bounds,
                                start_admission_shed,
                                adhoc_tool_boundaries,
                                adhoc_script_tools,
                                fanout_byte_bounds,
                                fanout_teardown_continuations,
                                deployment_reused_definition,
                                config_distribution,
                                subscription_process_id,
                                usage_assigned_at,
                                scope_teardown_stages,
                                // #3597: only the entry's stamp; apply is
                                // identical either way (the fence itself is
                                // the replicated `FenceEnforcementPolicy`).
                                enforcement_policy_fenced: _,
                                // Validated against the command at decode.
                                entry_version: _,
                                budget_semantics,
                            } in batch.items
                            {
                                // #2370: the budget semantics the leader
                                // stamped, applied as written. Validated at
                                // decode; an unknown stamp that got here
                                // anyway fails the entry closed rather than
                                // run under guessed semantics.
                                let Some(scope) = budget_scope_for(budget_semantics) else {
                                    journal.abort_raft_entry();
                                    return Err(std::io::Error::other(format!(
                                        "unsupported budget semantics \
                                         {budget_semantics} in committed batch"
                                    )));
                                };
                                journal.set_budget_scope(scope);
                                // #2390: the input bounds the leader marked,
                                // applied as written, so an entry written
                                // before every member supported them keeps
                                // the previous release's limits everywhere.
                                journal.set_input_bounds(input_bounds_for(
                                    stored_value_bounds,
                                    stored_value_bounds_v2,
                                ));
                                // #2578: the fan-out cap the leader marked,
                                // applied as written (unmarked: unbounded).
                                journal.set_fanout_cap(fanout_cap_for(fanout_bounds));
                                // #2584: the fan-out emitted-bytes budget the
                                // leader marked, applied as written
                                // (unmarked: unbounded in bytes).
                                journal.set_fanout_byte_budget(fanout_byte_budget_for(
                                    fanout_byte_bounds,
                                ));
                                // #632: the ad-hoc tool-boundary semantics the
                                // leader marked, applied as written (unmarked:
                                // the previous release's routing).
                                journal.set_adhoc_tool_boundaries(adhoc_tool_boundaries);
                                // #2906: the ad-hoc script-tool semantics the
                                // leader marked, applied as written (unmarked:
                                // the previous release's routing, and no
                                // script-tool deployment).
                                journal.set_adhoc_script_tools(adhoc_script_tools);
                                // #3049: the fan-out teardown continuations
                                // the leader marked, applied as written
                                // (unmarked: inline teardown, as the previous
                                // release did).
                                journal.set_fanout_teardown_continuations(
                                    fanout_teardown_continuations,
                                );
                                // #3080: the reused-definition record the
                                // leader marked, applied as written
                                // (unmarked: the previous release's record).
                                journal
                                    .set_deployment_reused_definition(deployment_reused_definition);
                                // #3733: the ordered configuration
                                // distribution the leader marked, applied as
                                // written (unmarked: the previous release's
                                // records, e.g. an older leader's entry or a
                                // retained legacy one).
                                // A command carrying a distribution revision
                                // (a revisioned copy or an acknowledgement)
                                // is ordered whatever the mark: it is already
                                // stamped with the config-distribution
                                // cluster version, and applying it
                                // last-writer-wins would drop its revision or
                                // tombstone (#3733 review).
                                journal.set_config_distribution(config_distribution_semantics(
                                    &command,
                                    config_distribution,
                                ));
                                // #3278: whether assignments carry their
                                // timestamp, applied as written (unmarked:
                                // the previous release's event bytes).
                                journal.set_usage_assigned_at(usage_assigned_at);
                                // #3698: the staged scope-teardown
                                // announcements the leader marked, applied as
                                // written (unmarked: every container
                                // announced at once, as the previous release).
                                journal.set_scope_teardown_stages(scope_teardown_stages);
                                // The leader's replicated rolling-upgrade
                                // decisions (#1949, #2037), re-armed before
                                // EVERY apply so no command inherits another's.
                                journal.set_remote_buffered_delivery(remote_buffered_delivery);
                                // #2004: the leader's replicated decision
                                // whether this command may latch the
                                // event-gateway runtime.
                                journal.set_event_gateway_runtime(event_gateway_runtime);
                                // #3464: the leader's replicated decision
                                // whether this command may latch the boundary
                                // `canceling`-listener deferral.
                                journal
                                    .set_boundary_canceling_listeners(boundary_canceling_listeners);
                                journal.set_message_correlation_ack_v2(message_correlation_ack_v2);
                                // #3927: the leader's replicated decision
                                // whether this command's routed openings
                                // carry the subscribing process id, applied
                                // exactly as committed.
                                journal.set_subscription_process_id(subscription_process_id);
                                // #2404: the leader's replicated decision
                                // whether this command may latch the
                                // start-dispatch acknowledgement protocol.
                                journal.set_start_dispatch_ack(start_dispatch_ack);
                                // #2277: the leader's disk-pressure start
                                // admission, applied as written.
                                journal.set_start_admission_shed(start_admission_shed);
                                // Per-command actor profiling (off unless
                                // NANOBPM_CMD_PROFILE): time + allocated-byte
                                // delta by command kind, on the engine thread.
                                let timer = crate::cmd_profile::start();
                                let kind = command.kind();
                                // #2244: capture a deployment's requested ids
                                // so its metadata resolves atomically below.
                                let deploy_ids =
                                    crate::deploy_resolution::DeploymentRequestIds::of_command(
                                        &command,
                                    );
                                let outcome = journal.apply_command_attributed_at(
                                    command,
                                    now,
                                    operation_reference,
                                    &terminal_deadlines,
                                    caller.as_ref(),
                                );
                                crate::cmd_profile::finish(timer, kind);
                                match outcome {
                                    Err(e) if e.is_environmental() => {
                                        journal.abort_raft_entry();
                                        return Err(std::io::Error::other(format!(
                                            "environmental failure applying committed \
                                             batch: {e}"
                                        )));
                                    }
                                    outcome => {
                                        let resolution = match (&outcome, deploy_ids) {
                                            (Ok(_), Some(ids)) => {
                                                Some(crate::deploy_resolution::resolve_deployment(
                                                    journal.state(),
                                                    &ids,
                                                ))
                                            }
                                            _ => None,
                                        };
                                        outcomes
                                            .push((kind, outcome.map(|(ev, _)| (ev, resolution))))
                                    }
                                }
                            }
                            // Fold exactly the events this entry journals
                            // into the chain and record it in the same frame.
                            let digest = journal.raft_entry_digest(log_id.index, cutover);
                            let raft_state =
                                journaled_raft_state(log_id, &membership, Some(digest))
                                    .inspect_err(|_| journal.abort_raft_entry())?;
                            let (_, commit) = journal
                                .commit_raft_entry(log_id.index, raft_state)
                                .inspect_err(|_| journal.abort_raft_entry())?;
                            Ok((outcomes, commit, digest))
                        })
                        .await;
                    let (outcomes, commit, digest) = match applied {
                        Ok(ok) => ok,
                        Err(e) => {
                            tracing::error!(
                                error = %e,
                                "raft apply: failing closed on a committed entry \
                                 (nothing journaled, last_applied NOT advanced) — \
                                 recover this replica from its journal (#1405)"
                            );
                            return Err(StorageError::from_io_error(
                                ErrorSubject::StateMachine,
                                ErrorVerb::Write,
                                e,
                            ));
                        }
                    };
                    // The entry's single durability barrier.
                    commit.wait().await;
                    self.digest.record(log_id.index, digest.chain);

                    // Build the per-command responses.
                    let mut items = Vec::with_capacity(outcomes.len());
                    // A follower replica has no read-model exporter to drive
                    // hot-state eviction, so reclaim each instance's shell (+ its
                    // completed job records) the moment it reaches a terminal
                    // state. But only while this member is NOT the partition
                    // leader: the instant it wins leadership (elected or promoted
                    // after a failover) it serves reads/status from this engine,
                    // so it must keep terminal shells resident — exactly the
                    // ADR-0012 reason an owned leader defers to its exporter.
                    let evict_terminal =
                        self.evict_eligible && self.leader.load(Ordering::Relaxed) != self.node_id;
                    let mut terminal: Vec<nanobpmn_engine_core::Key> = Vec::new();
                    for outcome in outcomes {
                        match outcome {
                            (_, Ok((events, deployment))) => {
                                if evict_terminal {
                                    terminal.extend(
                                        events.iter().filter_map(|e| e.terminal_instance_key()),
                                    );
                                }
                                items.push(ReplicatedItem {
                                    events: events.to_vec(),
                                    error: None,
                                    error_title: None,
                                    deployment,
                                });
                            }
                            // A rejected command produced no events; the log entry is
                            // still consumed so every replica stays in lockstep. The
                            // leader surfaces the mapped rejection to its client,
                            // keyed on the command kind so each endpoint keeps its
                            // HTTP status contract across both deployment modes. #1308.
                            (kind, Err(e)) => {
                                items.push(rejected_item(kind, &e));
                            }
                        }
                    }
                    if !terminal.is_empty() {
                        self.engine.spawn_job(move |journal| {
                            journal.evict_instances(&terminal);
                        });
                    }
                    self.inner
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .last_applied = Some(log_id);
                    responses.push(ReplicatedResponse { items });
                }
                EntryPayload::Membership(mem) => {
                    // Journal the applied-entry record carrying the NEW
                    // membership (#1405) so a snapshot-less bootstrap that seeds
                    // `last_applied` from the journal also recovers the
                    // membership the skipped log prefix established.
                    let membership = StoredMembership::new(Some(log_id), mem);
                    let journaled_membership = membership.clone();
                    let (commit, digest) = self
                        .engine
                        .with(move |journal| {
                            journal.begin_raft_entry();
                            // A membership entry journals no command events,
                            // but still advances the chain (#1664).
                            let digest = journal.raft_entry_digest(log_id.index, false);
                            let raft_state =
                                journaled_raft_state(log_id, &journaled_membership, Some(digest))
                                    .inspect_err(|_| journal.abort_raft_entry())?;
                            journal
                                .commit_raft_entry(log_id.index, raft_state)
                                .map(|(_, commit)| (commit, digest))
                                .inspect_err(|_| journal.abort_raft_entry())
                        })
                        .await
                        .map_err(|e| {
                            StorageError::from_io_error(
                                ErrorSubject::StateMachine,
                                ErrorVerb::Write,
                                e,
                            )
                        })?;
                    commit.wait().await;
                    self.digest.record(log_id.index, digest.chain);
                    let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                    inner.last_applied = Some(log_id);
                    inner.last_membership = membership;
                    responses.push(ReplicatedResponse::default());
                }
            }
        }
        Ok(responses)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        // Capture the engine's materialized state and the applied metadata as a
        // consistent pair. This runs on the state-machine worker, which drives
        // `apply` and snapshot building sequentially, so no command is applied
        // between the engine read and the `last_applied`/membership read — the
        // captured state corresponds exactly to `last_applied`.
        //
        // Capture the streaming parts (#1337): the control skeleton + the
        // resident per-instance payloads + the cold routing keys + the store
        // handles to resolve off-heap rows. This never folds the whole
        // cold/spilled set into one in-memory `EngineSnapshot` — that
        // materialization is the #1337 defect. The capture only reads live state
        // + the cold index; the cold / spilled rows are read from the store
        // during `build_snapshot`'s streaming serialize, which fails closed (a
        // `StorageError`, so the covered log is never purged) if any row will
        // not read.
        // Capture under the engine lifecycle lock (#1473). A retired member (a
        // queued `BuildSnapshot` that runs after retirement) captures NOTHING,
        // so its `build_snapshot` fails closed before any file I/O.
        let captured = match self.enter_lifecycle().await {
            Some(_lifecycle) => {
                self.engine
                    .with(|journal| journal.streaming_snapshot_parts())
                    .await
            }
            None => None,
        };
        let (last_applied, last_membership) = {
            let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            (inner.last_applied, inner.last_membership.clone())
        };
        PartitionSnapshotBuilder {
            sm: self.clone(),
            captured,
            last_applied,
            last_membership,
            #[cfg(test)]
            test_writer_barrier: None,
            #[cfg(test)]
            test_publish_barrier: None,
        }
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> Result<Box<SnapshotFile>, StorageError<NodeId>> {
        // Engine lifecycle lock (#1473): held SHARED across the sweep AND the
        // file open below — not just a one-shot probe. A predecessor receive
        // that passed a bare `is_retired()` check could still be parked in the
        // `truncate(true)` open while retirement constructs a durable successor
        // on the SAME snapshot dir; both members derive their receive path from
        // the same partition id and process id (`incoming-<pid>-<seq>.tmp`) and
        // each member's `recv_idx` restarts at 0, so the predecessor's delayed
        // open would truncate the successor's just-received incoming snapshot.
        // Holding the epoch-checked guard means retirement cannot complete
        // until this open has finished, and a receive that starts after
        // retirement is refused before it touches the dir.
        let _lifecycle = self.enter_lifecycle().await.ok_or_else(|| {
            PartitionStateMachine::retired_error(
                ErrorSubject::Snapshot(None),
                ErrorVerb::Read,
                "receive a Raft snapshot",
            )
        })?;
        // Reclaim any orphaned partials from previously-aborted installs in this
        // dir before starting a fresh receive. openraft never resumes a prior
        // `begin_receiving_snapshot` file, so any leftover `incoming-*.tmp` is dead
        // weight: under a catch-up-timeout retry loop (ADR 0019 snapshot churn)
        // each aborted InstallSnapshot would otherwise leave a multi-GB partial
        // behind, and they accumulate until the disk fills. Sweeping here bounds
        // the in-flight partials for this partition to one.
        if let Ok(entries) = std::fs::read_dir(&self.snapshot_dir) {
            for entry in entries.flatten() {
                if entry
                    .file_name()
                    .to_str()
                    .is_some_and(|n| n.starts_with("incoming-"))
                {
                    let _ = std::fs::remove_file(entry.path());
                }
            }
        }
        // A fresh, empty on-disk file that openraft streams the incoming snapshot
        // chunks into (AsyncWrite + AsyncSeek), so the receiving side never buffers
        // the whole snapshot in RAM either.
        let seq = self.recv_idx.fetch_add(1, Ordering::Relaxed);
        let path = self
            .snapshot_dir
            .join(format!("incoming-{}-{seq}.tmp", std::process::id()));
        // Register the receive in flight BEFORE the file is created (#1488
        // review): a concurrent build's publish+reap sweeps every unmatched
        // artifact, so an unregistered receive would be deleted mid-stream.
        let in_flight = InFlightSnapshot::register(&self.in_flight_snapshots, &path);
        let file = tokio::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(true)
            .open(&path)
            .await
            .map_err(|e| StorageIOError::write_snapshot(None, &e))?;
        Ok(Box::new(SnapshotFile {
            file,
            path,
            in_flight: Some(in_flight),
        }))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<NodeId, BasicNode>,
        snapshot: Box<SnapshotFile>,
    ) -> Result<(), StorageError<NodeId>> {
        self.install_snapshot_inner(meta, snapshot, true).await
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<RaftConfig>>, StorageError<NodeId>> {
        // Copy the small (meta, path) pair out from under the lock so the file
        // open can `.await` without holding the std mutex.
        let entry = {
            let guard = self
                .current_snapshot
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            guard.as_ref().map(|s| (s.meta.clone(), s.path.clone()))
        };
        match entry {
            Some((meta, path)) => {
                let file = tokio::fs::File::open(&path)
                    .await
                    .map_err(|e| StorageIOError::read_snapshot(Some(meta.signature()), &e))?;
                Ok(Some(Snapshot {
                    meta,
                    snapshot: Box::new(SnapshotFile {
                        file,
                        path,
                        in_flight: None,
                    }),
                }))
            }
            None => Ok(None),
        }
    }
}

/// Default per-RPC AppendEntries deadline (`NANOBPMN_RAFT_APPEND_ENTRIES_TIMEOUT_MS`).
/// Single source for the peer fast-forward timeout invariant (#2094).
pub const DEFAULT_APPEND_ENTRIES_TIMEOUT_MS: u64 = 1_000;

fn raft_env_u64(key: &str, default: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// Max concurrent Raft snapshot builds across all of a node's partitions
/// (`NANOBPMN_RAFT_SNAPSHOT_BUILD_CONCURRENCY`, default 2, floored at 1).
fn snapshot_build_concurrency() -> u32 {
    raft_env_u64("NANOBPMN_RAFT_SNAPSHOT_BUILD_CONCURRENCY", 2).clamp(1, 4096) as u32
}

/// Serialized-snapshot byte threshold above which a node is treated as being in the
/// "large state machine" window — a returning owner draining a deep reclaim backlog,
/// or a failover incumbent — that makes snapshot builds expensive
/// (`NANOBPMN_RAFT_RECOVERY_SNAPSHOT_BYTES`, default 32 MiB).
fn snapshot_recovery_bytes_threshold() -> u64 {
    raft_env_u64("NANOBPMN_RAFT_RECOVERY_SNAPSHOT_BYTES", 32 * 1024 * 1024)
}

/// Snapshot-FILE byte ceiling for the oversize alert (#1488): when a partition's
/// current snapshot `.bin` on this replica exceeds this, the publish helper logs
/// a WARN naming the partition, the replica, and the size. This is the "cap/alert"
/// half of #100's residual scope — the #100 blowup wrote 8.4 GB follower
/// snapshots against a 435 KB leader snapshot of the same partition, and nothing
/// flagged it until the disk filled. The default (1 GiB) is ~2000x the healthy
/// per-partition snapshot size observed in that soak, so it fires only on a real
/// blowup, never on ordinary growth. `0` disables the WARN (the
/// `nanobpm_raft_snapshot_file_bytes` gauge is still published for a
/// Prometheus-side threshold alert).
/// (`NANOBPMN_RAFT_SNAPSHOT_ALERT_BYTES`, default 1 GiB.)
fn snapshot_alert_bytes_threshold() -> u64 {
    raft_env_u64("NANOBPMN_RAFT_SNAPSHOT_ALERT_BYTES", 1024 * 1024 * 1024)
}

/// Publish one partition's current snapshot-file size on this replica: the
/// per-partition/per-replica `nanobpm_raft_snapshot_file_bytes` gauge plus the
/// oversize WARN alert (#1488). Called on every local snapshot build and every
/// follower snapshot install, so both the leader's and the followers' snapshot
/// files carry a size series — an oversized snapshot on ONE replica of ONE
/// partition is then visible per-replica instead of hiding inside the
/// process-wide `raft_snapshot_bytes` last-write gauge.
fn observe_snapshot_file_size(partition_id: u64, node_id: NodeId, bytes: u64) {
    crate::metrics::set_raft_snapshot_file_bytes(partition_id, node_id, bytes);
    let threshold = snapshot_alert_bytes_threshold();
    if threshold > 0 && bytes > threshold {
        tracing::warn!(
            partition = partition_id,
            node = node_id,
            snapshot_bytes = bytes,
            threshold_bytes = threshold,
            "Raft snapshot file exceeds the alert threshold \
             (NANOBPMN_RAFT_SNAPSHOT_ALERT_BYTES): an oversized snapshot on one \
             replica of one partition is the #100 blowup signature — check for \
             follower snapshot divergence before the disk fills"
        );
    }
}

/// The single non-regression rule for snapshot publication (#1488 review):
/// returns the currently published snapshot iff it is strictly NEWER than
/// `candidate`, in which case publishing `candidate` would move the durable
/// recovery point backwards. Must be called under the snapshot publication
/// lock so the check and the publish are atomic.
fn published_snapshot_supersedes(
    current: &Mutex<Option<StoredSnapshot>>,
    candidate: &SnapshotMeta<NodeId, BasicNode>,
) -> Option<StoredSnapshot> {
    current
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .as_ref()
        .filter(|cur| cur.meta.last_log_id > candidate.last_log_id)
        .cloned()
}

/// Reap every superseded snapshot artifact in `snapshot_dir` that is not the
/// CURRENT snapshot `keep` (#1488). `build_snapshot` and `install_snapshot`
/// unlink only the one file they directly replace, so any older artifact — a
/// pre-#1473 un-tagged `snap-<idx>.bin`, a same-generation file orphaned by a
/// crash between the file write and the durable-pointer write, or a
/// predecessor-generation file a late build/install left behind — accumulated
/// on the replica until a process restart swept it. Under a catch-up retry
/// loop those orphans are multi-GB each (the #100 follower blowup), so they are
/// reaped here, the moment a newer snapshot becomes current, rather than at
/// the next boot. Only recognized snapshot artifacts (`snap-*.bin` /
/// `snap-installed-*.bin`) are touched; the durable pointer and foreign files
/// are left alone, as is every path still registered in `in_flight` (a
/// concurrent build/install that has not yet published it). Best-effort: a
/// removal failure is logged, never fatal.
fn reap_superseded_snapshots(
    snapshot_dir: &Path,
    keep: &Path,
    in_flight: &Mutex<std::collections::BTreeSet<PathBuf>>,
    partition_id: u64,
    node_id: NodeId,
) {
    let entries = match std::fs::read_dir(snapshot_dir) {
        Ok(entries) => entries,
        Err(e) => {
            tracing::warn!(
                partition = partition_id,
                node = node_id,
                error = %e,
                "could not list the snapshot dir to reap superseded snapshots"
            );
            return;
        }
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path == keep {
            continue;
        }
        let ours = path
            .file_name()
            .and_then(|n| n.to_str())
            .map(|n| n.starts_with("snap-"))
            .unwrap_or(false);
        if !ours {
            continue;
        }
        // Registration precedes file creation, so a listed file a concurrent
        // build/install is still producing is always visible here.
        if in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&path)
        {
            continue;
        }
        match std::fs::remove_file(&path) {
            Ok(()) => {
                tracing::info!(
                    partition = partition_id,
                    node = node_id,
                    reaped = ?path,
                    "reaped a superseded Raft snapshot file"
                );
            }
            Err(e) => {
                tracing::warn!(
                    partition = partition_id,
                    node = node_id,
                    reaped = ?path,
                    error = %e,
                    "could not reap a superseded Raft snapshot file"
                );
            }
        }
    }
}

/// RAII registration of a snapshot file a build/install is still producing
/// (#1488): while alive, [`reap_superseded_snapshots`] skips the path. Dropped
/// on every exit path (success or error), so a failed build never pins a path.
struct InFlightSnapshot {
    set: Arc<Mutex<std::collections::BTreeSet<PathBuf>>>,
    path: PathBuf,
}

impl InFlightSnapshot {
    fn register(set: &Arc<Mutex<std::collections::BTreeSet<PathBuf>>>, path: &Path) -> Self {
        set.lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(path.to_path_buf());
        Self {
            set: Arc::clone(set),
            path: path.to_path_buf(),
        }
    }
}

impl Drop for InFlightSnapshot {
    fn drop(&mut self) {
        self.set
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.path);
    }
}

/// Whether this node's resident state machine is currently large enough that its
/// snapshot builds are expensive (the returning-owner recovery window).
///
/// Keyed on the size of the last-built snapshot rather than a leadership signal:
/// `recovery_fsync_load_active` clears the instant a returning owner reclaims
/// leadership of its partitions, but the expensive build storm runs for the whole
/// time it then spends applying the deep reclaim backlog. The SM size directly
/// tracks that cost and self-releases as the backlog drains, so both the build
/// concurrency limiter (Fix B) and the cadence stretch (Fix C) engage exactly while
/// builds are large and disengage once the SM is back to its lean steady-state size.
pub fn snapshot_recovery_engaged() -> bool {
    crate::metrics::last_snapshot_bytes() as u64 >= snapshot_recovery_bytes_threshold()
}

/// Process-global limiter on concurrent snapshot builds (Fix B for the
/// returning-owner recovery notch).
///
/// A returning owner reclaims all its co-hosted partitions (e.g. 2,5,8,11) at once;
/// they cross their `LogsSinceLast` threshold together and call
/// [`build_snapshot`](PartitionStateMachine::build_snapshot) at nearly the same
/// instant. Each build does a blocking `serde_json` serialize + `sync_all` of a
/// large (~130 MB) state machine, so four fire simultaneously onto the one shared
/// disk and the fsync latency amplifies ~7x (≈96 ms un-contended → ≈711 ms under
/// 4-way contention), stalling the shared Raft-log fsync path and the
/// completion-paced admission servo. This semaphore caps how many build at once;
/// while the SM is large (see [`snapshot_recovery_engaged`]) a build takes the
/// *whole* pool (exclusive) so the co-hosted reclaim builds run strictly one at a
/// time.
fn snapshot_build_sem() -> &'static tokio::sync::Semaphore {
    static SNAPSHOT_BUILD_SEM: std::sync::OnceLock<tokio::sync::Semaphore> =
        std::sync::OnceLock::new();
    SNAPSHOT_BUILD_SEM.get_or_init(new_snapshot_build_sem)
}

/// Constructs the snapshot-build semaphore, sized from
/// [`snapshot_build_concurrency`] — the one place its capacity is derived.
fn new_snapshot_build_sem() -> tokio::sync::Semaphore {
    tokio::sync::Semaphore::new(snapshot_build_concurrency() as usize)
}

/// The per-partition snapshot cadence, in applied log entries, with a bounded
/// deterministic jitter so the partition replicas a single node hosts do not all
/// cross their snapshot threshold in the same instant.
///
/// Each partition's engine runs on its own single-threaded actor, and building a
/// snapshot briefly blocks that actor on an `O(working set)` `state.clone()` (the
/// serialize itself already runs off the actor, in `build_snapshot`). With a
/// uniform `LogsSinceLast(N)` every co-hosted partition reaches `N` at nearly the
/// same wall-clock time under steady load, so all of their engine actors stall
/// their creates/completes at once and aggregate throughput drops to a sharp
/// notch. Spreading the threshold by a per-partition-deterministic offset
/// staggers those clones so at most one or two partitions pause at a time — the
/// notch flattens into ripple.
///
/// The jitter is a percentage of the base (`NANOBPMN_RAFT_SNAPSHOT_JITTER_PCT`,
/// default 25, capped at 90; `0` disables it for an exact base, which keeps tests
/// that pin a small `NANOBPMN_RAFT_SNAPSHOT_LOGS` deterministic). It is centered
/// on the base, so the average snapshot frequency — and thus the memory/IO vs
/// log-length trade-off — is unchanged.
fn snapshot_logs_for_partition(partition_id: u64) -> u64 {
    let base = raft_env_u64("NANOBPMN_RAFT_SNAPSHOT_LOGS", 5000).max(1);
    let pct = raft_env_u64("NANOBPMN_RAFT_SNAPSHOT_JITTER_PCT", 25).min(90);
    jitter_snapshot_logs(base, pct, partition_id)
}

/// The pure, env-free core of [`snapshot_logs_for_partition`]: offset `base` by a
/// bounded, per-partition-deterministic amount within `± base * pct%`, centered on
/// `base`. `pct == 0` returns `base` unchanged. Split out so the jitter's
/// properties (bounded, centered, deterministic, well-spread) are unit-testable
/// without touching process-wide env.
fn jitter_snapshot_logs(base: u64, pct: u64, partition_id: u64) -> u64 {
    let base = base.max(1);
    let pct = pct.min(90);
    if pct == 0 {
        return base;
    }
    // ± this many entries around the base.
    let range = (base.saturating_mul(pct) / 100).max(1);
    // A Knuth multiplicative hash spreads consecutive partition ids evenly across
    // the whole [-range, +range] window, so neighbouring partitions (which a node
    // hosts as a contiguous block) land far apart rather than adjacent. The offset
    // arithmetic is done in i128 so it stays exact across the full u64 input
    // domain (a `base` near u64::MAX would overflow i64), then clamped back into
    // [1, u64::MAX].
    let span = range.saturating_mul(2).saturating_add(1);
    let hashed = partition_id.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let offset = (hashed % span) as i128 - range as i128;
    (base as i128 + offset).clamp(1, u64::MAX as i128) as u64
}

/// The shared openraft tuning for a nanobpmn partition group: a brisk cadence so
/// elections settle quickly. All three timings are env-overridable for tuning
/// (read once at bootstrap, never in the hot path) — on a heavily contended box a
/// calmer cadence can avoid heartbeat-miss election churn, but the brisk defaults
/// are what the failover tests and the A/B benchmark are validated against. The
/// snapshot cadence is jittered per partition (see
/// [`snapshot_logs_for_partition`]) so co-hosted partitions do not snapshot in
/// lockstep.
fn raft_config(partition_id: u64) -> Config {
    Config {
        heartbeat_interval: raft_env_u64("NANOBPMN_RAFT_HEARTBEAT_MS", 250),
        election_timeout_min: raft_env_u64("NANOBPMN_RAFT_ELECTION_MIN_MS", 500),
        election_timeout_max: raft_env_u64("NANOBPMN_RAFT_ELECTION_MAX_MS", 1000),
        // Snapshot every N applied log entries to compact the log (openraft
        // default 5000). Env-tunable so a deployment can trade snapshot frequency
        // (memory/IO) against log length, and so tests can force the snapshot
        // build/install path with a small threshold.
        snapshot_policy: openraft::SnapshotPolicy::LogsSinceLast(snapshot_logs_for_partition(
            partition_id,
        )),
        // Entries retained below the snapshot point for followers to catch up via
        // log replication instead of a full snapshot install. openraft's default
        // is 1000; under large variable payloads a single batched entry can be
        // >1 MB, so 1000 retained entries pin >1 GB per partition *even right
        // after a snapshot*. Env-tunable (`NANOBPMN_RAFT_KEEP_LOGS`) so a
        // large-payload deployment can shrink this floor — a lagging follower then
        // catches up from the (lean) snapshot, which for big payloads is cheaper
        // than shipping the retained log tail.
        max_in_snapshot_log_to_keep: raft_env_u64("NANOBPMN_RAFT_KEEP_LOGS", 1000),
        // Retention accelerator for the reclaim hand-off (ADR 0019): retain up to
        // this many extra already-snapshotted entries when a replication target is
        // behind, so a returning owner (added as a learner on rejoin) catches up by
        // STREAMING the retained tail instead of installing a full state-machine
        // snapshot — which under sustained load cannot finish inside the hand-off
        // catch-up window, so the transfer would otherwise only complete once load
        // eased. Bounded, so a stuck/dead target cannot pin the log without bound.
        // `0` disables it (pure `max_in_snapshot_log_to_keep` purging). Sized to
        // cover a realistic rejoin gap (downtime × per-partition write rate); under
        // large variable payloads a deployment should shrink it (each retained
        // entry can be ~1 MB), trading a snapshot install for retained-log memory.
        // (`NANOBPMN_RAFT_LAGGING_RETAIN`, default 400_000.)
        max_extra_log_to_keep_for_lagging: raft_env_u64("NANOBPMN_RAFT_LAGGING_RETAIN", 400_000),
        // Cap on entries coalesced into one AppendEntries RPC. openraft's default
        // is 300; combined with large (50 KB-variable) batched entries a single
        // catch-up RPC would carry hundreds of MB and blow the ~250 ms
        // AppendEntries timeout, so a lagging follower can never catch up and
        // replication collapses. Bounding entries-per-RPC (with the byte-bounded
        // entries from the propose batcher) keeps each AppendEntries shippable
        // within the timeout. Env-tunable (`NANOBPMN_RAFT_MAX_PAYLOAD_ENTRIES`).
        // Further clamped to the decoded-RPC cap (#2302 review).
        max_payload_entries: replication_bounds().payload_entries,
        // PER-CHUNK budget for an InstallSnapshot segment RPC. openraft's default
        // is a mere 200 ms, and because `send_snapshot_timeout` is 0 that same
        // value also bounds the FINAL segment — whose RPC only returns after the
        // receiver deserializes and applies the ENTIRE snapshot body
        // (PartitionStateMachine install_snapshot does a full serde_json read of
        // the resident engine state: every active process instance). For a large
        // state machine (millions of instances after a long-downtime rejoin under
        // load) that install takes seconds to tens of seconds, so the 200 ms
        // deadline elapses and openraft aborts + restarts the whole snapshot
        // forever (`InstallSnapshot RPC timed out: deadline has elapsed`,
        // request_id Snapshot(N) climbing) — the transfer never lands and a
        // returning owner can never catch up via snapshot install under load.
        //
        // We DON'T fix this with a bigger fixed guess (that rots as state grows).
        // The vendored snapshot transport derives the FINAL segment's deadline
        // from the snapshot SIZE: it budgets `ceil(snapshot_bytes / chunk_size)`
        // of THIS value, so the whole-install deadline auto-scales linearly with
        // the snapshot. This knob is therefore the per-chunk unit (transfer +
        // apply of one `snapshot_max_chunk_size` chunk); pick it generously (the
        // final install is slower per byte than raw transfer). Env-tunable.
        // (`NANOBPMN_RAFT_INSTALL_SNAPSHOT_TIMEOUT_MS`, 2s per chunk.)
        install_snapshot_timeout: raft_env_u64("NANOBPMN_RAFT_INSTALL_SNAPSHOT_TIMEOUT_MS", 2_000),
        // Per-RPC AppendEntries timeout, DECOUPLED from `heartbeat_interval`.
        // Upstream openraft times each AppendEntries out at one heartbeat (250ms
        // here), so a follower that is alive but momentarily busy — e.g. node18
        // just after it rejoins, simultaneously leading its own 4 partitions,
        // following the other 8, and draining a large catch-up — cannot ack in
        // time, and EVERY AppendEntries is aborted + re-sent. That retry storm
        // (thousands/sec, seen as `timeout after 250ms when AppendEntries 0->2`)
        // burns leader CPU and makes cluster throughput oscillate long after the
        // node is otherwise healthy. Keep fast heartbeats (quick failover) but
        // give each RPC a generous deadline so a loaded follower applies backlog
        // instead of thrashing. (`NANOBPMN_RAFT_APPEND_ENTRIES_TIMEOUT_MS`, 1s.)
        append_entries_timeout: raft_env_u64(
            "NANOBPMN_RAFT_APPEND_ENTRIES_TIMEOUT_MS",
            DEFAULT_APPEND_ENTRIES_TIMEOUT_MS,
        ),
        // Derived from the decoded-RPC cap so every JSON-encoded chunk fits
        // under it (#2302): a reduced `NANOBPMN_RAFT_MAX_RPC_BYTES` must never
        // reject the snapshot install a lagging follower depends on.
        snapshot_max_chunk_size: crate::raft_net::snapshot_chunk_bytes_for_cap(
            crate::raft_net::max_rpc_payload_bytes(),
        ),
        ..Default::default()
    }
}

/// Per-partition live-log byte ceiling that drives a byte-based snapshot: when a
/// partition's non-purged log exceeds this, the compaction governor triggers a
/// snapshot regardless of the (entry-count) `LogsSinceLast` policy. The
/// entry-count cadence is blind to payload size — under 50 KB variables a batched
/// entry is ~1 MB, so 5000 entries is ~5 GB of log before a snapshot would
/// otherwise fire. Bounding by *bytes* keeps the committed log (and thus RSS)
/// bounded under large payloads. `0` disables the byte trigger.
/// (`NANOBPMN_RAFT_SNAPSHOT_BYTES`, default 128 MiB.)
fn snapshot_bytes_threshold() -> i64 {
    raft_env_u64("NANOBPMN_RAFT_SNAPSHOT_BYTES", 128 * 1024 * 1024) as i64
}

/// How often the compaction governor evaluates each partition for a byte-based or
/// quiescence-triggered snapshot. (`NANOBPMN_RAFT_COMPACT_TICK_MS`, default 5 s;
/// `0` disables the governor entirely.)
fn compaction_tick_ms() -> u64 {
    raft_env_u64("NANOBPMN_RAFT_COMPACT_TICK_MS", 5000)
}

/// Upper bound on commands coalesced into a single Raft log entry. Caps per-entry
/// apply work and entry size; under a steady flood the batch fills toward this and
/// openraft's per-entry overhead is amortized across the whole batch.
const MAX_PROPOSE_BATCH: usize = 1024;

/// Byte budget for a single coalesced Raft log entry, capping the propose
/// batcher in addition to [`MAX_PROPOSE_BATCH`] (a count). Under large variable
/// payloads (e.g. 50 KB/instance) a count-only batch of 1024 creates forms a
/// ~50 MB entry; openraft may then bundle several such entries into one
/// AppendEntries, whose transfer cannot finish within the ~250 ms RPC timeout —
/// replication collapses and (sharing the stream transport) starves client
/// traffic, wedging producers. Bounding the entry by bytes keeps each entry (and
/// thus each AppendEntries, with `max_payload_entries`) shippable in time. The
/// batch always contains its first admitted command, so a lone command over the
/// budget still makes progress; only a command over the cap-derived
/// `command_limit_bytes` (which could never replicate) is rejected. Env-tunable (`NANOBPMN_RAFT_MAX_ENTRY_BYTES`, default
/// 1 MiB).
///
/// Clamped (with `NANOBPMN_RAFT_MAX_PAYLOAD_ENTRIES`) to the decoded-RPC cap
/// (#2302 review) so every AppendEntries decodes on the follower.
fn replication_bounds() -> crate::raft_net::ReplicationBounds {
    crate::raft_net::replication_bounds_for_cap(
        crate::raft_net::max_rpc_payload_bytes(),
        raft_env_u64("NANOBPMN_RAFT_MAX_ENTRY_BYTES", 1024 * 1024),
        raft_env_u64("NANOBPMN_RAFT_MAX_PAYLOAD_ENTRIES", 16),
    )
}

/// Refuses to start Raft over a durable log retaining an entry too large to
/// replicate under the configured RPC cap (e.g. after a restart with a
/// reduced `NANOBPMN_RAFT_MAX_RPC_BYTES`), with an actionable error rather
/// than a partition that silently cannot commit (#2302 review).
fn refuse_unreplicable_retained_log(
    log_store: &crate::raft_logstore::RaftLogStore,
) -> anyhow::Result<()> {
    crate::raft_net::check_retained_entries_fit_cap(
        log_store.largest_retained_entry_bytes(),
        crate::raft_net::max_rpc_payload_bytes(),
    )
    .map_err(anyhow::Error::msg)
}

/// Admits `s` into the batch unless it alone exceeds `limit`: such a
/// command could never replicate under the RPC cap, so it is rejected to its
/// caller rather than appended (#2302 review). Returns its size if admitted.
///
/// The size is the command's EXACT serialized JSON length (never less than
/// `approx_bytes`): `approx_bytes` ignores some variants' payloads (deploys
/// carry whole models) and undercounts JSON escaping, so an estimate-based
/// guard would admit commands that make undecodable AppendEntries.
fn admit_submission(s: Submission, limit: u64, subs: &mut Vec<Submission>) -> u64 {
    if let Some(lane) = &s.lane {
        let _ = lane
            .depth
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |d| {
                Some(d.saturating_sub(1))
            });
        lane.last_wait_ms
            .store(s.queued.elapsed().as_millis() as u64, Ordering::Relaxed);
    }
    // #4020: a client command that outlived its queue deadline is never
    // proposed; it gets the retryable overload rejection instead of a late
    // success the client has already given up on.
    if nano_server_runtime::command_admission::deadline_passed(
        s.deadline,
        std::time::Instant::now(),
    ) {
        let _ = s.resp.send(Err(ProposeError::Overloaded));
        return 0;
    }
    let bytes = submission_bytes(&s.item);
    if bytes > limit {
        let _ = s.resp.send(Err(ProposeError::Other(format!(
            "command of ~{bytes} bytes exceeds the replicated command limit of {limit} bytes \
             (derived from NANOBPMN_RAFT_MAX_RPC_BYTES)"
        ))));
        return 0;
    }
    subs.push(s);
    bytes
}

/// `true` iff `item` must be the only command in its Raft entry (#2387
/// review): a STAGED install batch, whose `Commit` re-emits its whole staged
/// unit (up to `MAX_STAGED_INSTALL_BYTES`) into one atomic journal frame. The
/// unit bound reserves headroom only for the entry's own bookkeeping, not for
/// arbitrary co-batched commands, so the batcher never coalesces it.
///
/// #2584 review: a signal broadcast and a fan-out continuation chunk are
/// each sized to the WHOLE per-entry emitted-bytes budget, and a
/// `ContinueFanout` re-reads its payload from stored state (so its own
/// command size says nothing about its output). Co-batching several of
/// them would sum their chunks into one atomic frame past the limit, so
/// each gets its own entry. Batching is a leader-local choice: followers
/// apply whatever entries they receive, so this needs no version gate.
///
/// #3428: `Journal::commit_raft_entry` exports a whole Raft entry as one
/// `ExportBatch`, and the exporter gate sees only the entry's final phase.
/// A `SetExportingPhase` therefore always gets its own entry, so every phase
/// boundary is a batch boundary (a pause never shares a batch with the
/// business events before or after it).
fn needs_own_entry(item: &ReplicatedCommand) -> bool {
    match &item.command {
        Command::InstallDeployment { stage, .. } => !stage.is_publish(),
        Command::BroadcastSignal { .. }
        | Command::ContinueFanout { .. }
        | Command::SetExportingPhase { .. } => true,
        _ => false,
    }
}

/// Sound size of one replicated command for entry accounting: its exact
/// serialized length, floored by the `approx_bytes` estimate.
fn submission_bytes(item: &ReplicatedCommand) -> u64 {
    serialized_len(item).max(item.approx_bytes())
}

/// The largest replicated command this node's batcher admits (#2284): the
/// same `command_limit_bytes` [`admit_submission`] enforces.
pub fn replicated_command_limit_bytes() -> u64 {
    replication_bounds().command_limit_bytes
}

/// One [`Command::InstallDeployment`] batch built by
/// [`chunk_install_deployment`]: its records and where it sits in its unit
/// (#2387). Proposed in order; a staged unit publishes only on its `Commit`.
#[derive(Debug, Clone, PartialEq)]
pub struct InstallBatch {
    pub events: Vec<nanobpmn_engine_core::Event>,
    pub stage: nanobpmn_engine_core::InstallStage,
    /// A slice of one near-limit record's JSON (#2420), carried instead of
    /// whole records.
    pub fragment: Option<nanobpmn_engine_core::InstallFragment>,
}

impl InstallBatch {
    /// The command proposing this batch.
    pub fn command(&self) -> Command {
        Command::InstallDeployment {
            events: self.events.clone(),
            stage: self.stage,
            fragment: self.fragment.clone(),
        }
    }
}

/// Splits ordered deployment records into consecutive
/// [`Command::InstallDeployment`] batches whose replicated entry each fits
/// `limit` as [`admit_submission`] measures it (#2284).
///
/// Each batch applies — and publishes — atomically. Records are grouped by
/// [`install_group`] (same deployment key, or for a key-less DMN seed the
/// same DRG), groups keep their first-appearance order and each group keeps
/// its internal order (a DRG still precedes its decisions). The seed leads
/// with suspension records, so they land no later than the versions they
/// govern. Groups whose seed spans interleave are merged into one unit kept
/// in seed order (#2284 round 10). Whole units are packed greedily into
/// [`InstallStage::Publish`](nanobpmn_engine_core::InstallStage::Publish)
/// batches.
///
/// **A unit too large for one batch is STAGED, never published piecemeal**
/// (#2387): an interleaved unit over the limit, or a (legacy) deployment that
/// alone exceeds it — which deploy admission ([`oversized_install_record`])
/// refuses for every new deployment — is cut record by record in seed order
/// into a `Begin`, `Continue`…, `Commit` run. The receiving partition stages
/// every batch but the last and publishes the whole unit when the `Commit`
/// commits, so a create landing between two commits can observe neither a
/// caller ahead of its callee nor a process ahead of its own deployment's
/// records — whichever way the unit is cut. The bound is computed per
/// record from the same two measures admission takes the max of — the exact
/// serialized length and the `approx_bytes` estimate — plus the empty
/// envelope at the batch's stage, so a batch built here is never rejected
/// for size.
pub fn chunk_install_deployment(
    events: Vec<nanobpmn_engine_core::Event>,
    limit: u64,
) -> Vec<InstallBatch> {
    chunk_install_deployment_for(events, limit, true, false, false)
}

/// [`chunk_install_deployment`] on either side of the staging upgrade
/// boundary (#2387). `staging` is `true` only once every cluster member
/// advertises
/// [`FEATURE_STAGED_DEPLOYMENT_INSTALL`](nano_falcon_protocol::cluster_join::FEATURE_STAGED_DEPLOYMENT_INSTALL);
/// below it the SAME cut is proposed in the previous format — every batch a
/// [`Publish`](nanobpmn_engine_core::InstallStage::Publish) one, as a
/// pre-#2387 replica understands — so a mixed-version cluster never sees a
/// staged entry. A staged batch's envelope is never smaller than a
/// `Publish` one's, so the downgraded batches still fit `limit`.
///
/// `marker` (#2423, only meaningful with `staging`) is `true` once every
/// member advertises
/// [`FEATURE_DEPLOYMENT_INSTALL_COMMIT_MARKER`](nano_falcon_protocol::cluster_join::FEATURE_DEPLOYMENT_INSTALL_COMMIT_MARKER):
/// the staged run is proposed in the marker-published family
/// (`MarkedBegin`, `MarkedContinue`…, `MarkedCommit`), whose commit journals
/// one small `DeploymentInstallCommitted` instead of re-emitting the unit,
/// so the unit is not bounded by one atomic journal frame. Below it the
/// legacy (re-emitting) staged family is proposed. The cut is identical;
/// [`staged_install_envelope_bytes`] measures both families.
///
/// `fragments` (#2420, only meaningful with `staging` and `marker`) is
/// `true` once every member advertises
/// [`FEATURE_DEPLOYMENT_INSTALL_FRAGMENT`](nano_falcon_protocol::cluster_join::FEATURE_DEPLOYMENT_INSTALL_FRAGMENT):
/// a staged record too large for a staged batch on its own (it fits a
/// `Publish` batch, whose envelope is narrower, but not the staged one) is
/// cut into [`InstallFragment`](nanobpmn_engine_core::InstallFragment)s of
/// its serialized JSON across consecutive batches of its unit, which the
/// partition reassembles before staging it. The unit still publishes only
/// through its marker, so no partial record or unit is ever visible.
pub fn chunk_install_deployment_for(
    events: Vec<nanobpmn_engine_core::Event>,
    limit: u64,
    staging: bool,
    marker: bool,
    fragments: bool,
) -> Vec<InstallBatch> {
    let fragments = staging && marker && fragments;
    let mut batches = chunk_install_deployment_staged(events, limit, fragments);
    for batch in &mut batches {
        batch.stage = if staging {
            batch.stage.with_marker(marker)
        } else {
            nanobpmn_engine_core::InstallStage::Publish
        };
    }
    batches
}

fn chunk_install_deployment_staged(
    events: Vec<nanobpmn_engine_core::Event>,
    limit: u64,
    fragments: bool,
) -> Vec<InstallBatch> {
    use nanobpmn_engine_core::InstallStage;
    let (env_exact, env_approx) = install_envelope_bytes(InstallStage::Publish);
    let staged_env = staged_install_envelope_bytes();
    // Group by deployment, in first-appearance order.
    let mut index: std::collections::HashMap<InstallGroup, usize> =
        std::collections::HashMap::new();
    let mut raw: Vec<Vec<(usize, nanobpmn_engine_core::Event, u64, u64)>> = Vec::new();
    for (i, event) in events.into_iter().enumerate() {
        let (e_exact, e_approx) = install_record_bytes(&event);
        let slot = *index.entry(install_group(&event, i)).or_insert_with(|| {
            raw.push(Vec::new());
            raw.len() - 1
        });
        if let Some(group) = raw.get_mut(slot) {
            group.push((i, event, e_exact, e_approx));
        }
    }
    // Interleaved groups merge into one atomic unit (#2284 round 10): if a
    // group's seed span `[first, last]` overlaps a later group's, publishing
    // either whole group first would expose a record before something the
    // seed placed ahead of it (e.g. `[form(D2), callee(D1), caller(D2)]`
    // would publish the caller before its callee). Merging overlapping spans
    // and keeping seed order inside each unit means every batch boundary is a
    // prefix cut of the seed, so the seed's dependency order is preserved.
    // A merged unit that cannot fit one batch is cut per record in seed
    // order: dependency order outranks keeping its deployments whole.
    type Rec = (usize, nanobpmn_engine_core::Event, u64, u64);
    let mut units: Vec<Vec<Vec<Rec>>> = Vec::new();
    let mut unit_last = 0usize;
    for group in raw {
        let first = group.first().map_or(0, |r| r.0);
        let last = group.last().map_or(0, |r| r.0);
        match units.last_mut() {
            Some(unit) if first <= unit_last => unit.push(group),
            _ => units.push(vec![group]),
        }
        unit_last = unit_last.max(last);
    }
    // A unit is either packed whole, or (too large for one batch) staged.
    type Sized = (nanobpmn_engine_core::Event, u64, u64);
    let mut packables: Vec<(Vec<Sized>, bool)> = Vec::new();
    for unit in units {
        let (u_exact, u_approx) = unit.iter().flatten().fold((0u64, 0u64), |(x, a), r| {
            (x.saturating_add(r.2), a.saturating_add(r.3))
        });
        let strip = |g: Vec<Rec>| g.into_iter().map(|(_, e, x, a)| (e, x, a)).collect();
        if unit.len() > 1 {
            // Interleaved groups publish together, in seed order: whole when
            // they fit one batch, else staged (#2387).
            let fits = env_exact.saturating_add(u_exact) <= limit
                && env_approx.saturating_add(u_approx) <= limit;
            let mut merged: Vec<Rec> = unit.into_iter().flatten().collect();
            merged.sort_by_key(|r| r.0);
            packables.push((strip(merged), !fits));
        } else {
            packables.extend(unit.into_iter().map(|g| (strip(g), false)));
        }
    }
    let mut batches: Vec<InstallBatch> = Vec::new();
    let publish = |events: Vec<nanobpmn_engine_core::Event>| InstallBatch {
        events,
        stage: InstallStage::Publish,
        fragment: None,
    };
    let mut current = Vec::new();
    let (mut exact, mut approx) = (env_exact, env_approx);
    for (group, stage_it) in packables {
        let (g_exact, g_approx) = group.iter().fold((0u64, 0u64), |(x, a), (_, e, p)| {
            (x.saturating_add(*e), a.saturating_add(*p))
        });
        if !stage_it {
            // Conservative (per-record) accounting packs groups together.
            if exact.saturating_add(g_exact) <= limit && approx.saturating_add(g_approx) <= limit {
                exact = exact.saturating_add(g_exact);
                approx = approx.saturating_add(g_approx);
                current.extend(group.into_iter().map(|(e, _, _)| e));
                continue;
            }
            if !current.is_empty() {
                batches.push(publish(std::mem::take(&mut current)));
                (exact, approx) = (env_exact, env_approx);
            }
            if env_exact.saturating_add(g_exact) <= limit
                && env_approx.saturating_add(g_approx) <= limit
            {
                exact = exact.saturating_add(g_exact);
                approx = approx.saturating_add(g_approx);
                current.extend(group.into_iter().map(|(e, _, _)| e));
                continue;
            }
            // The group alone, measured EXACTLY as admission (and deploy-time
            // [`oversized_install_record`]) measures it: its own batch.
            let records: Vec<_> = group.iter().map(|(e, _, _)| e.clone()).collect();
            let item = ReplicatedCommand::new(
                Command::InstallDeployment {
                    events: records.clone(),
                    stage: InstallStage::Publish,
                    fragment: None,
                },
                u64::MAX,
            );
            if submission_bytes(&item) <= limit {
                batches.push(publish(records));
                continue;
            }
            // An oversized (legacy) group: staged like an over-limit unit.
        }
        // A staged unit (#2387): cut per record in seed order onto fresh
        // batches (no other unit shares them), published only by the last.
        if !current.is_empty() {
            batches.push(publish(std::mem::take(&mut current)));
        }
        let first = batches.len();
        let unit = install_unit_id(install_attempt_nonce(), &group);
        let (mut sx, mut sa) = staged_env;
        for (event, e_exact, e_approx) in group {
            // A record too large for a staged batch on its own (#2420): its
            // JSON rides in fragments on batches of their own.
            let alone_over = staged_env.0.saturating_add(e_exact) > limit
                || staged_env.1.saturating_add(e_approx) > limit;
            let pieces = if fragments && alone_over {
                install_fragments(&event, limit)
            } else {
                None
            };
            if let Some(pieces) = pieces {
                if !current.is_empty() {
                    batches.push(InstallBatch {
                        events: std::mem::take(&mut current),
                        stage: InstallStage::Continue { unit, seq: 0 },
                        fragment: None,
                    });
                }
                for fragment in pieces {
                    batches.push(InstallBatch {
                        events: Vec::new(),
                        stage: InstallStage::Continue { unit, seq: 0 },
                        fragment: Some(fragment),
                    });
                }
                (sx, sa) = staged_env;
                continue;
            }
            let over = sx.saturating_add(e_exact) > limit || sa.saturating_add(e_approx) > limit;
            if !current.is_empty() && over {
                batches.push(InstallBatch {
                    events: std::mem::take(&mut current),
                    // Renumbered below, once the run's length is known.
                    stage: InstallStage::Continue { unit, seq: 0 },
                    fragment: None,
                });
                (sx, sa) = staged_env;
            }
            sx = sx.saturating_add(e_exact);
            sa = sa.saturating_add(e_approx);
            current.push(event);
        }
        // A fragment never rides the commit (the partition refuses it), so
        // a run ending in one commits through an empty batch.
        let ends_in_fragment =
            batches.last().is_some_and(|b| b.fragment.is_some()) && batches.len() > first;
        if !current.is_empty() || ends_in_fragment || batches.len() == first {
            batches.push(InstallBatch {
                events: std::mem::take(&mut current),
                stage: InstallStage::Commit { unit, seq: 0 },
                fragment: None,
            });
        }
        (exact, approx) = (env_exact, env_approx);
        let staged = batches.get_mut(first..).unwrap_or_default();
        if let [only] = staged {
            // One batch after all: nothing to stage.
            only.stage = InstallStage::Publish;
        } else {
            // Each batch carries its position, so the partition accepts only
            // the unit's next batch: a delayed or duplicated proposal never
            // publishes a partial unit (#2387).
            let last = staged.len().saturating_sub(1);
            for (pos, batch) in staged.iter_mut().enumerate() {
                let seq = pos as u64;
                batch.stage = if pos == 0 {
                    InstallStage::Begin { unit }
                } else if pos == last {
                    InstallStage::Commit { unit, seq }
                } else {
                    InstallStage::Continue { unit, seq }
                };
            }
        }
    }
    if !current.is_empty() {
        batches.push(publish(current));
    }
    batches
}

/// Cuts one near-limit record's serialized JSON into the
/// [`InstallFragment`](nanobpmn_engine_core::InstallFragment)s of a staged
/// run (#2420), each sized so its batch — at the widest marker-published
/// envelope, in BOTH admission measures (the exact serialized length, with
/// the fragment's JSON escaping, and `approx_bytes`) — fits `limit`. Cuts
/// fall on char boundaries, so every fragment is a valid string; the last
/// one is flagged. `None` when not even a one-char fragment fits.
fn install_fragments(
    event: &nanobpmn_engine_core::Event,
    limit: u64,
) -> Option<Vec<nanobpmn_engine_core::InstallFragment>> {
    use nanobpmn_engine_core::{InstallFragment, InstallStage};
    let json = serde_json::to_string(event).ok()?;
    let identity = matches!(event, nanobpmn_engine_core::Event::IdentityChanged { .. });
    // #2750: every slice carries its typed record's model-shape capabilities,
    // so the transport gates a fragment-only batch like the whole record.
    let model_capabilities: Vec<String> =
        nanobpmn_engine_core::model_capability::event_model_capabilities(
            event,
            nanobpmn_engine_core::model_capability::element_kind_capability,
        )
        .into_iter()
        .map(str::to_string)
        .collect();
    let revision = event.carries_identity_revision();
    let empty = ReplicatedCommand::new(
        Command::InstallDeployment {
            events: Vec::new(),
            stage: InstallStage::MarkedContinue {
                unit: u64::MAX,
                seq: u64::MAX,
            },
            fragment: Some(InstallFragment {
                bytes: String::new(),
                last: true,
                identity: true,
                model_capabilities: model_capabilities.clone(),
                revision: true,
            }),
        },
        u64::MAX,
    );
    let (env_exact, env_approx) = (serialized_len(&empty), empty.approx_bytes());
    let budget_exact = limit.checked_sub(env_exact)?;
    let budget_approx = limit.checked_sub(env_approx)?;
    let mut pieces = Vec::new();
    let mut start = 0usize;
    let (mut exact, mut raw) = (0u64, 0u64);
    for (i, c) in json.char_indices() {
        let c_exact = json_escaped_len(c);
        let c_raw = c.len_utf8() as u64;
        if exact.saturating_add(c_exact) > budget_exact || raw.saturating_add(c_raw) > budget_approx
        {
            if i == start {
                return None;
            }
            pieces.push(InstallFragment {
                bytes: json.get(start..i)?.to_string(),
                last: false,
                identity,
                model_capabilities: model_capabilities.clone(),
                revision,
            });
            start = i;
            (exact, raw) = (0, 0);
            if c_exact > budget_exact || c_raw > budget_approx {
                return None;
            }
        }
        exact = exact.saturating_add(c_exact);
        raw = raw.saturating_add(c_raw);
    }
    pieces.push(InstallFragment {
        bytes: json.get(start..)?.to_string(),
        last: true,
        identity,
        model_capabilities,
        revision,
    });
    Some(pieces)
}

/// The length of `c` inside a JSON string as `serde_json` writes it.
fn json_escaped_len(c: char) -> u64 {
    match c {
        '"' | '\\' | '\n' | '\r' | '\t' | '\u{08}' | '\u{0c}' => 2,
        c if (c as u32) < 0x20 => 6,
        c => c.len_utf8() as u64,
    }
}

/// A fresh nonce for one staging ATTEMPT (#2387): two reconciler runs of an
/// identical seed must not share a unit id, or `A.Begin, A.Continue,
/// B.Begin, A.Commit` would publish A's tail over B's partial buffer. Unique
/// per process (a counter) and across nodes/restarts (wall clock and pid
/// mixed in). Only the proposer draws it; the id is replicated in the
/// command, so apply stays deterministic.
fn install_attempt_nonce() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or_default();
    let mut z =
        nanos ^ (u64::from(std::process::id()) << 32) ^ n.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// The id of a staged install unit (#2387): FNV-1a over the attempt `nonce`
/// and the canonical JSON of every record, so every batch of one attempt
/// carries the same id and the receiving partition refuses a batch of any
/// other unit — or of another attempt at the same unit. Never `0` (no unit).
fn install_unit_id(nonce: u64, records: &[(nanobpmn_engine_core::Event, u64, u64)]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in nonce.to_le_bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    for (event, _, _) in records {
        let bytes = serde_json::to_vec(event).unwrap_or_default();
        for b in bytes.iter().chain(b"\n") {
            h ^= u64::from(*b);
            h = h.wrapping_mul(0x0100_0000_01b3);
        }
    }
    h.max(1)
}

/// The unit [`chunk_install_deployment`] publishes atomically (#2284 round
/// 8): in one batch, or — when it (or the interleaved unit it belongs to) is
/// too large for one — staged across batches and published by the last
/// (#2387).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum InstallGroup {
    /// Every record of one deployment (its non-zero deployment key).
    Deployment(u64),
    /// A key-less (`deployment_key: 0`) DRG and its decisions, as the
    /// reconciliation seed emits them.
    Drg(u64),
    /// Any other record, on its own (by input position).
    Solo(usize),
}

fn install_group(event: &nanobpmn_engine_core::Event, position: usize) -> InstallGroup {
    use nanobpmn_engine_core::Event as E;
    match event {
        E::ProcessDeployed { deployment_key, .. }
        | E::FormDeployed { deployment_key, .. }
        | E::GenericResourceDeployed { deployment_key, .. }
        | E::DecisionRequirementsDeployed { deployment_key, .. }
        | E::DecisionDeployed { deployment_key, .. }
            if *deployment_key != 0 =>
        {
            InstallGroup::Deployment(*deployment_key)
        }
        E::DecisionRequirementsDeployed {
            decision_requirements_key,
            ..
        }
        | E::DecisionDeployed {
            decision_requirements_key,
            ..
        } => InstallGroup::Drg(*decision_requirements_key),
        _ => InstallGroup::Solo(position),
    }
}

/// The empty [`Command::InstallDeployment`] envelope, in both admission
/// measures (exact serialized length, `approx_bytes`).
fn install_envelope_bytes(stage: nanobpmn_engine_core::InstallStage) -> (u64, u64) {
    let empty = ReplicatedCommand::new(
        Command::InstallDeployment {
            events: Vec::new(),
            stage,
            fragment: None,
        },
        u64::MAX,
    );
    (serialized_len(&empty), empty.approx_bytes())
}

/// The widest empty envelope of a STAGED install batch (#2387), in both
/// admission measures: a staged batch's envelope also carries its stage, so
/// measure the widest (`u64::MAX` unit and position). The single source of
/// truth for the chunker's staged bound and deploy admission's per-record
/// check ([`oversized_install_record`]).
fn staged_install_envelope_bytes() -> (u64, u64) {
    use nanobpmn_engine_core::InstallStage;
    [
        InstallStage::Begin { unit: u64::MAX },
        InstallStage::Continue {
            unit: u64::MAX,
            seq: u64::MAX,
        },
        InstallStage::Commit {
            unit: u64::MAX,
            seq: u64::MAX,
        },
    ]
    .into_iter()
    // Both publication families (#2423): the marker-published one names
    // longer variants, so its envelope is the wider.
    .flat_map(|stage| [stage, stage.with_marker(true)])
    .map(install_envelope_bytes)
    .fold((0u64, 0u64), |(x, a), (ex, ea)| (x.max(ex), a.max(ea)))
}

/// One record's contribution to an install batch, in both admission measures.
fn install_record_bytes(event: &nanobpmn_engine_core::Event) -> (u64, u64) {
    // `+ 1` for the array separator.
    let exact = serde_json::to_vec(event).map_or(u64::MAX, |v| v.len() as u64 + 1);
    let approx = Command::InstallDeployment {
        events: vec![event.clone()],
        stage: nanobpmn_engine_core::InstallStage::Publish,
        fragment: None,
    }
    .approx_bytes();
    // #2827: a batch holding a policy record is stamped with the
    // enforcement-policy cluster version, which neither the empty envelope
    // nor the bare record measures. Charge it to the record (once per
    // carrying record, an upper bound) in both measures, so a batch that
    // passes chunk sizing also passes Raft admission.
    let stamp = if event.carries_enforcement_policy() {
        AUTHZ_ENFORCEMENT_POLICY_CLUSTER_VERSION_FIELD_BYTES
    } else {
        0
    } + if event.carries_receive_task() {
        // #2751: likewise the receive-task cluster version.
        RECEIVE_TASK_CLUSTER_VERSION_FIELD_BYTES
    } else {
        0
    };
    // #2803: likewise the identity-revision cluster version.
    let stamp = stamp.saturating_add(if event.carries_identity_revision() {
        IDENTITY_REVISION_CLUSTER_VERSION_FIELD_BYTES
    } else {
        0
    });
    (exact.saturating_add(stamp), approx.saturating_add(stamp))
}

/// The bound of a deployment that could never be installed into another
/// partition's log (#2284): its deployment records together in ONE
/// [`Command::InstallDeployment`] envelope — the atomic unit
/// [`chunk_install_deployment`] keeps whole when it can (round 8) — would
/// exceed `limit` as [`admit_submission`] measures it, so every fan-out and
/// reconcile would have to stage it across batches (#2387). `headroom` is added per record to
/// cover key/version digits differing between a dry run and the real deploy.
/// Returns that bound in bytes. Deploy admission calls this BEFORE partition 0
/// commits, so such a deployment is refused instead of being stranded on
/// partition 0 or published piecemeal.
pub fn oversized_install_record(
    events: &[nanobpmn_engine_core::Event],
    limit: u64,
    headroom: u64,
) -> Option<u64> {
    let records: Vec<_> = events
        .iter()
        .filter(|e| e.is_deployment())
        .cloned()
        .collect();
    if records.is_empty() {
        return None;
    }
    let count = records.len() as u64;
    let mut staged_need = 0u64;
    // Each record must ALSO fit a staged batch on its own (#2387): a unit
    // that is interleaved with another or re-cut by the chunker may stage any
    // record alone, and a record that fits a `Publish` envelope but not the
    // wider staged one would leave its unit stuck staged forever.
    let (sx, sa) = staged_install_envelope_bytes();
    for event in &records {
        let (e_exact, e_approx) = install_record_bytes(event);
        let one = sx
            .saturating_add(e_exact)
            .max(sa.saturating_add(e_approx))
            .saturating_add(headroom);
        staged_need = staged_need.max(one);
    }
    // Measure exactly as admission does.
    let item = ReplicatedCommand::new(
        Command::InstallDeployment {
            events: records,
            stage: nanobpmn_engine_core::InstallStage::Publish,
            fragment: None,
        },
        u64::MAX,
    );
    let need = submission_bytes(&item)
        .saturating_add(headroom.saturating_mul(count))
        .max(staged_need);
    (need > limit).then_some(need)
}

/// The size of `command` as [`admit_submission`] measures it, when that
/// exceeds `limit` (#2815): such a command could never be proposed, so the
/// caller refuses it as a permanent size refusal BEFORE proposing instead of
/// surfacing the batcher's untyped (retryable-looking) propose error. Sized
/// with the widest timestamp and the authenticated `caller` the propose will
/// replicate next to it ([`ReplicatedCommand::caller`]), so it never
/// under-measures the real proposal: an attributed command near the limit is
/// refused here, not by admission.
pub fn oversized_replicated_command(
    command: &Command,
    caller: Option<nanobpmn_engine_core::CallerClaims>,
    limit: u64,
) -> Option<u64> {
    let mut item = ReplicatedCommand::new(command.clone(), u64::MAX);
    item.caller = caller;
    let need = submission_bytes(&item);
    (need > limit).then_some(need)
}

/// One queued command awaiting placement into a batched Raft entry, plus the
/// one-shot the batcher fulfils with that command's [`ReplicatedItem`] (or a
/// propose error) once the entry commits and applies.
struct Submission {
    item: ReplicatedCommand,
    resp: tokio::sync::oneshot::Sender<Result<ReplicatedItem, ProposeError>>,
    /// When the submission entered its lane (#4020).
    queued: std::time::Instant,
    /// The queue deadline of a client's inbound command (#4020,
    /// `command_admission::enqueue_deadline`): past it, the batcher answers
    /// [`ProposeError::Overloaded`] instead of proposing it. `None` for
    /// engine-generated work, which is never shed.
    deadline: Option<std::time::Instant>,
    /// The lane the submission was queued on, whose depth and observed wait
    /// the batcher keeps current for the admission gate.
    lane: Option<Arc<LaneStats>>,
}

impl Submission {
    #[cfg(test)]
    fn new(
        item: ReplicatedCommand,
        resp: tokio::sync::oneshot::Sender<Result<ReplicatedItem, ProposeError>>,
    ) -> Self {
        Self {
            item,
            resp,
            queued: std::time::Instant::now(),
            deadline: None,
            lane: None,
        }
    }
}

/// Depth and observed queue wait of one propose-batcher lane, read by the
/// bounded command admission gate (#4020, `command_admission`).
#[derive(Default)]
struct LaneStats {
    depth: std::sync::atomic::AtomicUsize,
    last_wait_ms: AtomicU64,
}

/// Command intake classification for the propose batcher's two-tier priority.
///
/// Returns `true` for fresh *demand entering* the system — process creation,
/// job **activation** (a poll, which Zeebe likewise does NOT whitelist), and
/// start-event instance dispatch. These take the low-priority lane. Everything
/// else — job/user-task finalization, cancellation, incident resolution, timer
/// and lock-expiry ticks, deploys, and message/signal correlation — is *progress
/// on already-admitted work* and takes the high lane.
///
/// Two properties make this safe in both directions, mirroring Zeebe's
/// `WhiteListedCommands`:
/// - **Drain can't be starved by intake:** completes never sit in the
///   Raft log behind a backlog of creates, so the cluster always frees the
///   resources of work it accepted (which reopens admission).
/// - **Intake can't be starved by drain:** the high lane's volume is bounded by
///   low-lane admission — you cannot complete/correlate more work than you
///   created — so a create can never be permanently starved. Crucially,
///   *activation* is intake, not drain: a flood of empty activation polls from
///   idle workers stays on the low lane and interleaves with creates FIFO
///   instead of monopolising the high lane and starving creation.
///
/// It matches the engine actor's High/Low mailbox (`deepthi::Priority`) one layer
/// down, so the two agree end to end.
///
/// `EvaluateConditionalStartEvents` (#932) is creation intake too: every
/// instance it starts is fresh demand, so it must yield to the drain path
/// exactly like `CreateInstance`. The non-Raft path derives its engine-mailbox
/// priority from this same predicate (`apply_create_command`).
pub fn is_creation_intake(command: &Command) -> bool {
    matches!(
        command,
        Command::CreateInstance { .. }
            | Command::ActivateJobs { .. }
            | Command::DispatchStartInstance { .. }
            | Command::EvaluateConditionalStartEvents { .. }
    )
}

/// Coalesces concurrently-proposed commands for one partition into batched Raft
/// log entries. A single background task drains every submission that queued
/// while the previous `client_write` was in flight into the next entry — classic
/// group commit: end-to-end latency stays one commit round-trip while throughput
/// scales with batch size, because one append + one replication round-trip + one
/// apply hop now carry up to [`MAX_PROPOSE_BATCH`] commands. A lone proposer
/// (tests, deploy) simply forms batches of one — byte-identical to the prior
/// one-command-per-entry path.
///
/// Two lanes give the drain path priority over creation intake (see
/// [`is_creation_intake`]): every batch is filled from the `hi` lane first, so
/// completes always ride the next entry even while a backlog of
/// creates waits in the `lo` lane. Creation is admitted only with the batch
/// capacity the drain path leaves — the log-layer analogue of Zeebe's
/// `WhiteListedCommands`, and the fix for the credit-starvation latch where a
/// create flood at the single FIFO starved job completion.
#[derive(Clone)]
struct Batcher {
    hi_tx: tokio::sync::mpsc::UnboundedSender<Submission>,
    lo_tx: tokio::sync::mpsc::UnboundedSender<Submission>,
    /// Admission telemetry of the `hi` / `lo` lanes (#4020).
    hi_lane: Arc<LaneStats>,
    lo_lane: Arc<LaneStats>,
    /// The proposing node's engine: terminal job commands are stamped from it
    /// before entering the log (see [`stamp_for_proposal`]).
    engine: DeepthiHandle,
    /// The group and transport the batcher's capability gates read, kept so
    /// [`RaftPartition::capability_gate_open`] answers from the SAME
    /// predicate the batcher stamps envelopes with (#1986).
    gate_raft: openraft::Raft<RaftConfig>,
    gate_transport: Arc<dyn RaftTransport>,
}

/// The cluster-wide rolling-upgrade gate for a replicated capability envelope
/// (ADR 0066): every member of this group AND every cluster member advertises
/// `feature`. The single predicate the batcher stamps envelopes with and the
/// idle-activation tick asks through
/// [`RaftPartition::capability_gate_open`] (#1986), so the two never disagree.
async fn cluster_capability_gate(
    raft: &openraft::Raft<RaftConfig>,
    transport: &dyn RaftTransport,
    feature: &'static str,
) -> bool {
    all_members_support(raft, transport, feature).await && transport.cluster_supports(feature).await
}

/// The disk-pressure start-admission shed decision (#2277): this leader's own
/// disk is degraded and every member honours the stamp. The single predicate
/// for both the batcher stamp and the tick's held-start-timer gate.
async fn start_admission_shed_gate(
    raft: &openraft::Raft<RaftConfig>,
    transport: &dyn RaftTransport,
) -> bool {
    nano_server_storage::disk_pressure::global().degraded()
        && cluster_capability_gate(
            raft,
            transport,
            nano_falcon_protocol::cluster_join::FEATURE_START_ADMISSION_SHED,
        )
        .await
}

/// Whether every member of `raft`'s current membership — itself included
/// (#2585) — is known (via `transport`) to support `feature` (#1664).
/// Unknown counts as unsupported.
async fn all_members_support(
    raft: &openraft::Raft<RaftConfig>,
    transport: &dyn RaftTransport,
    feature: &'static str,
) -> bool {
    checked_members_support(raft, transport, feature).await.0
}

/// [`all_members_support`], also returning the exact voter/learner id set
/// (self included) the verdict was computed over. The cutover latch must
/// record THIS set — not the membership observed after the (async) checks and
/// the write — so a member that joins while a check is suspended is never
/// recorded as cut over (#1715 review).
async fn checked_members_support(
    raft: &openraft::Raft<RaftConfig>,
    transport: &dyn RaftTransport,
    feature: &'static str,
) -> (bool, BTreeSet<NodeId>) {
    let (me, members): (NodeId, Vec<NodeId>) = {
        let m = raft.metrics();
        let m = m.borrow();
        (
            m.id,
            m.membership_config
                .membership()
                .nodes()
                .map(|(id, _)| *id)
                .collect(),
        )
    };
    let checked: BTreeSet<NodeId> = members.iter().copied().collect();
    // The local member counts too (#2585): a leader on a release without
    // `feature` must not stamp it, however upgraded its peers are.
    if !transport.local_supports(feature) {
        return (false, checked);
    }
    for id in members.into_iter().filter(|id| *id != me) {
        if !transport.peer_supports(id, feature).await {
            return (false, checked);
        }
    }
    (true, checked)
}

/// The cutover latch after a proposal (#1692 / #1715 review). A closed gate
/// re-arms; a successfully written cutover latches the membership the gate
/// was CHECKED over, so a member that joined during the check differs from the
/// applied membership and re-arms the next proposal.
fn next_cutover_latch(
    prev: Option<BTreeSet<NodeId>>,
    gate_open: bool,
    written_ok: bool,
    checked: BTreeSet<NodeId>,
) -> Option<BTreeSet<NodeId>> {
    if !gate_open {
        None
    } else if prev.is_none() && written_ok {
        Some(checked)
    } else {
        prev
    }
}

/// Re-arm the cutover latch when the membership differs from the one it was
/// latched over (#1715 review). Compares against BOTH the applied signature
/// (only refreshed by applied `Normal` entries) AND the live membership the
/// capability check just read from Raft metrics: an idle join's membership
/// entry does not refresh the applied signature, so without the live check
/// the first post-join proposal would run under the stale signature and skip
/// the cutover.
fn rearm_on_membership_change(
    done: Option<BTreeSet<NodeId>>,
    applied: Option<&BTreeSet<NodeId>>,
    checked: &BTreeSet<NodeId>,
) -> Option<BTreeSet<NodeId>> {
    match done {
        Some(d) if d != *checked || applied.is_some_and(|a| *a != d) => None,
        other => other,
    }
}

impl Batcher {
    fn spawn(
        raft: openraft::Raft<RaftConfig>,
        engine: DeepthiHandle,
        digest: DigestLedger,
        transport: Arc<dyn RaftTransport>,
    ) -> Self {
        let (hi_tx, mut hi_rx) = tokio::sync::mpsc::unbounded_channel::<Submission>();
        let (lo_tx, mut lo_rx) = tokio::sync::mpsc::unbounded_channel::<Submission>();
        let bounds = replication_bounds();
        let max_bytes = bounds.fill_bytes;
        let command_limit = bounds.command_limit_bytes;
        let gate_raft = raft.clone();
        let gate_transport = transport.clone();
        // #3597 review: the policy stamp is derived from the replicated fence
        // state, read from this replica's engine.
        let fence_engine = engine.clone();
        tokio::spawn(async move {
            // Whether this batcher has committed a digest cutover (#1692)
            // since the rolling-upgrade gate last opened — and, if so, the
            // voter/learner id set it cut over (#1715 review): a membership
            // change that lands while this batcher is idle (an idle join, or
            // one replicated by another leader) re-arms the cutover, because
            // the joined/upgraded member never re-based and its chain is
            // incomparable until the next cutover.
            let mut cutover_done: Option<BTreeSet<NodeId>> = None;
            // Leadership changes re-arm the cutover too: a leader whose last
            // cutover attempt went uncommitted (a crash or failover before the
            // write landed) leaves the latch set on the batcher that survives
            // the transition, so watch for this node's leadership start.
            let mut metrics = raft.metrics();
            let my_id = metrics.borrow().id;
            let mut was_leader = false;
            // A staged install batch dequeued while filling another entry,
            // held back to be proposed alone as the next entry (#2387 review).
            let mut carried: Option<Submission> = None;
            loop {
                // Block until at least one submission is queued on either lane.
                // `biased` polls the high-priority (drain) lane first, so when
                // both lanes have work waiting, the batch starts with drain
                // commands. `else` fires only once BOTH senders have dropped
                // (partition teardown), ending the task.
                let first = match carried.take() {
                    Some(s) => s,
                    None => tokio::select! {
                        biased;
                        Some(s) = hi_rx.recv() => s,
                        Some(s) = lo_rx.recv() => s,
                        else => break,
                    },
                };
                // A staged install batch is proposed ALONE (#2387 review): its
                // `Commit` re-emits the whole staged unit into one atomic
                // journal frame, so sharing the Raft entry with other commands
                // (e.g. a large `Publish` under enlarged batching limits) could
                // push the entry's output past that frame's `u32` cap after
                // Raft already committed it.
                let solo = needs_own_entry(&first.item);
                // Track the coalesced entry's payload size so a batch of large
                // (e.g. 50 KB-variable) commands stays within `max_bytes` and the
                // entry remains shippable in one AppendEntries within the RPC
                // timeout. A lone command larger than the budget still makes
                // progress; one over the cap-derived limit is rejected.
                let mut subs = Vec::new();
                let mut batch_bytes = admit_submission(first, command_limit, &mut subs);
                if subs.is_empty() {
                    continue;
                }
                let mut open = !solo;
                // Drain ALL pending high-priority (drain) commands into this
                // batch first, bounded by the count and byte caps — so a
                // completion never queues behind a backlog of creates in a later
                // entry.
                while open && subs.len() < MAX_PROPOSE_BATCH && batch_bytes < max_bytes {
                    match hi_rx.try_recv() {
                        Ok(s) if needs_own_entry(&s.item) => {
                            carried = Some(s);
                            open = false;
                        }
                        Ok(s) => {
                            batch_bytes += admit_submission(s, command_limit, &mut subs);
                        }
                        Err(_) => break,
                    }
                }
                // Fill any remaining batch capacity with low-priority creation
                // intake. Under a sustained drain flood creation yields entirely
                // (the intended backpressure); a completion can never outnumber
                // the creates that produced its jobs, so this is self-limiting and
                // does not permanently starve admission.
                while open && subs.len() < MAX_PROPOSE_BATCH && batch_bytes < max_bytes {
                    match lo_rx.try_recv() {
                        Ok(s) if needs_own_entry(&s.item) => {
                            carried = Some(s);
                            open = false;
                        }
                        Ok(s) => {
                            batch_bytes += admit_submission(s, command_limit, &mut subs);
                        }
                        Err(_) => break,
                    }
                }
                let mut items: Vec<ReplicatedCommand> =
                    subs.iter().map(|s| s.item.clone()).collect();
                // Rolling-upgrade gate for envelope deadline stamps (#1856
                // review): a member that does not advertise the capability
                // would ignore them and diverge, so strip until every member
                // does (the pre-#1570 behaviour: `deadline: None` everywhere).
                if items.iter().any(|i| !i.terminal_deadlines.is_empty())
                    && !all_members_support(
                        &raft,
                        transport.as_ref(),
                        nano_falcon_protocol::cluster_join::FEATURE_TERMINAL_DEADLINES,
                    )
                    .await
                {
                    items
                        .iter_mut()
                        .for_each(ReplicatedCommand::strip_terminal_deadlines);
                }
                // Rolling-upgrade gate for cancelling a SUSPENDED root (#1863):
                // an older member rejects it, so keep the old behaviour on
                // every replica until every member advertises the capability.
                if items.iter().any(ReplicatedCommand::terminates_suspended)
                    && !all_members_support(
                        &raft,
                        transport.as_ref(),
                        nano_falcon_protocol::cluster_join::FEATURE_CANCEL_SUSPENDED_INSTANCE,
                    )
                    .await
                {
                    items
                        .iter_mut()
                        .for_each(ReplicatedCommand::strip_terminate_suspended);
                }
                // Rolling-upgrade gate for ack-paced remote buffered delivery
                // (#1949): a member still on the local-only buffering binary
                // would take nothing where an upgraded replica delivers, so
                // the leader enables it — in the entry, for every replica —
                // only once every member advertises the capability.
                //
                // CLUSTER-wide, not only this group (ADR 0066): the delivery's
                // ack and resume handshake are applied by the subscription's
                // other partition, whose group may include members outside
                // this one.
                if cluster_capability_gate(
                    &raft,
                    transport.as_ref(),
                    nano_falcon_protocol::cluster_join::FEATURE_MESSAGE_CORRELATION_ACK,
                )
                .await
                {
                    items
                        .iter_mut()
                        .for_each(ReplicatedCommand::enable_remote_buffered_delivery);
                }
                // Rolling-upgrade gate for the event-gateway runtime (#2004):
                // a pre-#2004 member runs the legacy race, so the leader lets
                // a command record the `event-gateway-runtime-v1` latch — in
                // the entry, for every replica — only once every member, of
                // this group and of the cluster, advertises the capability.
                if cluster_capability_gate(
                    &raft,
                    transport.as_ref(),
                    nano_falcon_protocol::cluster_join::FEATURE_EVENT_GATEWAY_RUNTIME,
                )
                .await
                {
                    items
                        .iter_mut()
                        .for_each(ReplicatedCommand::enable_event_gateway_runtime);
                }
                // Rolling-upgrade gate for the boundary `canceling`-listener
                // deferral (#3464): a pre-#3464 member interrupts
                // synchronously, so the leader lets a command record the
                // `boundary-canceling-listeners-v1` latch — in the entry, for
                // every replica — only once every member, of this group and
                // of the cluster, advertises the capability.
                if cluster_capability_gate(
                    &raft,
                    transport.as_ref(),
                    nano_falcon_protocol::cluster_join::FEATURE_BOUNDARY_CANCELING_LISTENERS,
                )
                .await
                {
                    items
                        .iter_mut()
                        .for_each(ReplicatedCommand::enable_boundary_canceling_listeners);
                }
                // Rolling-upgrade gate for the canonical subscription's
                // process id (#3927): a routed opening carries it only once
                // every member, of this group and of the cluster, advertises
                // the envelope bit. The decision rides in the committed entry
                // and is applied as written, never re-derived on replay. A
                // member without the bit would drop it on decode and re-encode
                // its log without it (the upgrade harness caught exactly that
                // for an explicit "withheld" bit), so it never receives it.
                if cluster_capability_gate(
                    &raft,
                    transport.as_ref(),
                    nano_falcon_protocol::cluster_join::FEATURE_SUBSCRIPTION_PROCESS_ID_ENVELOPE,
                )
                .await
                {
                    items
                        .iter_mut()
                        .for_each(ReplicatedCommand::enable_subscription_process_id);
                }
                // Rolling-upgrade gate for the v2 ack output (#2037): the
                // same cluster-wide decision, for the v2 capability, so a v1
                // member never receives an ack carrying the resolved element.
                if cluster_capability_gate(
                    &raft,
                    transport.as_ref(),
                    nano_falcon_protocol::cluster_join::FEATURE_MESSAGE_CORRELATION_ACK_V2,
                )
                .await
                {
                    items
                        .iter_mut()
                        .for_each(ReplicatedCommand::enable_message_correlation_ack_v2);
                }
                // Rolling-upgrade boundary of the durable start-dispatch
                // acknowledgement protocol (#2404), committed through the log:
                // the same cluster-wide decision, so a command records the
                // `start-dispatch-ack-v1` latch only once every member can
                // decode the acknowledgement commands it leads to. Until then
                // every replica journals the previous release's events.
                if cluster_capability_gate(
                    &raft,
                    transport.as_ref(),
                    nano_falcon_protocol::cluster_join::FEATURE_START_DISPATCH_ACK,
                )
                .await
                {
                    items
                        .iter_mut()
                        .for_each(ReplicatedCommand::enable_start_dispatch_ack);
                }
                // Rolling-upgrade boundary of the #2390 input bounds: an
                // entry is applied under them only once every member, of this
                // group and of the cluster, enforces them too. Until then
                // every replica applies the previous release's limits.
                if cluster_capability_gate(
                    &raft,
                    transport.as_ref(),
                    nano_falcon_protocol::cluster_join::FEATURE_STORED_VALUE_BOUNDS,
                )
                .await
                {
                    items
                        .iter_mut()
                        .for_each(ReplicatedCommand::enable_stored_value_bounds);
                }
                // Rolling-upgrade boundary of the #2608 shared DMN evaluation
                // budget: v0.18.0 already applies `stored_value_bounds`
                // entries, so the new limits need their own cluster-wide
                // decision. Until every member advertises v2, every replica
                // evaluates with the v1 semantics.
                if cluster_capability_gate(
                    &raft,
                    transport.as_ref(),
                    nano_falcon_protocol::cluster_join::FEATURE_STORED_VALUE_BOUNDS_V2,
                )
                .await
                {
                    items
                        .iter_mut()
                        .for_each(ReplicatedCommand::enable_stored_value_bounds_v2);
                }
                // Rolling-upgrade boundary of the #2578 fan-out bounds: an
                // entry is applied capped only once every member caps it too.
                // Until then every replica runs it unbounded.
                if cluster_capability_gate(
                    &raft,
                    transport.as_ref(),
                    nano_falcon_protocol::cluster_join::FEATURE_FANOUT_BOUNDS,
                )
                .await
                {
                    items
                        .iter_mut()
                        .for_each(ReplicatedCommand::enable_fanout_bounds);
                }
                // Rolling-upgrade boundary of the #632 ad-hoc tool-boundary
                // semantics (`CLUSTER_VERSION` 8): an entry runs the new
                // routing only once every member runs it too. Until then
                // every replica applies the previous release's routing.
                if cluster_capability_gate(
                    &raft,
                    transport.as_ref(),
                    nano_falcon_protocol::cluster_join::FEATURE_ADHOC_TOOL_BOUNDARIES,
                )
                .await
                {
                    items
                        .iter_mut()
                        .for_each(ReplicatedCommand::enable_adhoc_tool_boundaries);
                }
                // Rolling-upgrade boundary of the #2584 fan-out emitted-bytes
                // bound (`CLUSTER_VERSION` 9): a broadcast is split by bytes
                // only once every member splits it too. Until then every
                // replica delivers it in count-capped chunks only.
                if cluster_capability_gate(
                    &raft,
                    transport.as_ref(),
                    nano_falcon_protocol::cluster_join::FEATURE_FANOUT_BYTE_BOUNDS,
                )
                .await
                {
                    items
                        .iter_mut()
                        .for_each(ReplicatedCommand::enable_fanout_byte_bounds);
                }
                // Rolling-upgrade boundary of the #2906 ad-hoc script-tool
                // semantics (`CLUSTER_VERSION` 11): an entry routes a tool's
                // job result into the tool's scope, and may deploy a
                // script-task tool, only once every member does too. Until
                // then every replica applies the previous release's routing
                // and an entry carrying a script tool is refused pre-log.
                if cluster_capability_gate(
                    &raft,
                    transport.as_ref(),
                    nano_falcon_protocol::cluster_join::FEATURE_ADHOC_SCRIPT_TOOLS,
                )
                .await
                {
                    items
                        .iter_mut()
                        .for_each(ReplicatedCommand::enable_adhoc_script_tools);
                }
                // Rolling-upgrade boundary of the #3080 reused-definition
                // record (`CLUSTER_VERSION` 13): an identical redeployment
                // names the definition it reused only once every member does
                // too. Until then every replica journals the previous
                // release's `DeploymentCreated`, so the digest chains agree.
                if cluster_capability_gate(
                    &raft,
                    transport.as_ref(),
                    nano_falcon_protocol::cluster_join::FEATURE_DEPLOYMENT_REUSED_DEFINITION,
                )
                .await
                {
                    items
                        .iter_mut()
                        .for_each(ReplicatedCommand::enable_deployment_reused_definition);
                }
                // Rolling-upgrade boundary of the #3606 ordered configuration
                // distribution (#3733, `CLUSTER_VERSION` 19): a
                // cluster-variable / global-listener write is revisioned (and
                // a copy ordered) only once every member does too. Until then
                // every replica journals the previous release's records, so
                // an older follower's digest chain agrees.
                if items.iter().any(|item| item.command.is_config_lifecycle())
                    && cluster_capability_gate(
                        &raft,
                        transport.as_ref(),
                        nano_falcon_protocol::cluster_join::FEATURE_CONFIG_DISTRIBUTION,
                    )
                    .await
                {
                    items
                        .iter_mut()
                        .for_each(ReplicatedCommand::enable_config_distribution);
                }
                // Rolling-upgrade boundary of the #3049 fan-out teardown
                // continuations (`CLUSTER_VERSION` 15): a signal recipient's
                // oversized teardown is split into continuations only once
                // every member splits it too. Until then every replica tears
                // it down inline in the chunk.
                if cluster_capability_gate(
                    &raft,
                    transport.as_ref(),
                    nano_falcon_protocol::cluster_join::FEATURE_FANOUT_TEARDOWN_CONTINUATIONS,
                )
                .await
                {
                    items
                        .iter_mut()
                        .for_each(ReplicatedCommand::enable_fanout_teardown_continuations);
                    // Rolling-upgrade boundary of the #3698 staged scope-
                    // teardown announcements (`CLUSTER_VERSION` 20): a scope
                    // teardown stages its containers' announcements within
                    // the byte budget only once every member does too. Until
                    // then every replica announces them all at once.
                    if cluster_capability_gate(
                        &raft,
                        transport.as_ref(),
                        nano_falcon_protocol::cluster_join::FEATURE_SCOPE_TEARDOWN_STAGES,
                    )
                    .await
                    {
                        items
                            .iter_mut()
                            .for_each(ReplicatedCommand::enable_scope_teardown_stages);
                    }
                }
                // #3278: an assignment journals its `assigned_at` only once
                // every member of this group and of the cluster journals it
                // too. An older replica would omit it, so its entry digest
                // chain would diverge and fail-stop it; until then every
                // replica journals the legacy timestamp-free assignment.
                if cluster_capability_gate(
                    &raft,
                    transport.as_ref(),
                    nano_falcon_protocol::cluster_join::FEATURE_USAGE_METRICS,
                )
                .await
                {
                    items
                        .iter_mut()
                        .for_each(ReplicatedCommand::enable_usage_assigned_at);
                }
                // #3597: a policy-bearing entry takes the #3455 policy stamp
                // only once the partition's replicated downgrade fence is
                // APPLIED (`EnforcementPolicyFenced` in engine state), never
                // from current peer readiness. The fence committed before
                // this entry is proposed, so every replica holds it and the
                // stamp is the same whoever leads; a fence proposed but not
                // yet applied leaves the entry on the v0.24.1 stamp (accepted
                // on reload whatever its flag), and an unreachable voter after
                // the fence no longer reverts the stamp. Peer readiness only
                // admits the fence itself (the leader tick, keyed on the
                // distinct fence capability). Read only for a policy-bearing
                // batch, so other entries pay no engine round trip.
                if items
                    .iter()
                    .any(|item| item.command.carries_enforcement_policy())
                    && fence_engine
                        .with(|journal| journal.engine().enforcement_policy_fenced())
                        .await
                {
                    items
                        .iter_mut()
                        .for_each(ReplicatedCommand::enable_enforcement_policy_fenced);
                }
                // #2700: a caller is replicated only once every member of
                // this group journals its `CallerAttributed` lead record. An
                // older replica would ignore it and journal none, so its
                // entry digest chain would diverge and fail-stop it; until
                // then every replica journals the command unattributed.
                if items.iter().any(|item| item.caller.is_some())
                    && !all_members_support(
                        &raft,
                        transport.as_ref(),
                        nano_falcon_protocol::cluster_join::FEATURE_CALLER_ATTRIBUTION,
                    )
                    .await
                {
                    items.iter_mut().for_each(ReplicatedCommand::strip_caller);
                }
                // #2277: the disk-pressure start admission, decided HERE —
                // once, before the log — from this leader's own disk, and
                // applied as written on every replica. Only while every
                // member honours the stamp; an older peer would ignore it.
                if items.iter().any(|item| {
                    nanobpmn_engine_core::Engine::command_may_start_instances(&item.command)
                }) && start_admission_shed_gate(&raft, transport.as_ref()).await
                {
                    items
                        .iter_mut()
                        .for_each(ReplicatedCommand::shed_engine_starts);
                }
                // Refuse a too-deep payload BEFORE it reaches the log (#2390
                // review): its tagged Raft encoding nests deeper than the
                // decoder's recursion limit, so once persisted it would wedge
                // replication and log recovery before the engine's apply-time
                // guard ever ran. Pre-log, so no replica sees the entry.
                let (items, subs, n) = {
                    let mut kept_items = Vec::with_capacity(items.len());
                    let mut kept_subs = Vec::with_capacity(subs.len());
                    for (item, s) in items.into_iter().zip(subs) {
                        match pre_log_rejection(&item) {
                            Some(rejected) => {
                                let _ = s.resp.send(Ok(rejected));
                            }
                            None => {
                                kept_items.push(item);
                                kept_subs.push(s);
                            }
                        }
                    }
                    let n = kept_items.len();
                    (kept_items, kept_subs, n)
                };
                if n == 0 {
                    continue;
                }
                // Carry this (leader) replica's latest chain digest so
                // followers can compare at that index (#1664).
                // Rolling-upgrade gate (#1664 / #1661): stamp only while
                // every other member advertises the digest capability, so a
                // mixed-version group never compares (never false-positives).
                let gate_open = all_members_support(
                    &raft,
                    transport.as_ref(),
                    nano_falcon_protocol::cluster_join::FEATURE_REPLICA_DIGEST,
                )
                .await;
                let claim = if gate_open {
                    digest.latest_claim()
                } else {
                    None
                };
                // Common chain base at cutover (#1692): the first entry this
                // batcher proposes after the gate opens (a completed rolling
                // upgrade, or this member's leadership start) re-bases every
                // replica's chain at that entry's index, so in-place-upgraded
                // replicas that started hashing at different indices become
                // comparable without a snapshot resync. Closing the gate (an
                // old-version member joined) re-arms it.
                //
                // The cutover is gated on its OWN capability
                // (`FEATURE_REPLICA_DIGEST_CUTOVER`, #1715 review): the
                // pre-cutover #1688 binary already advertises
                // `FEATURE_REPLICA_DIGEST` yet ignores the marker, so a
                // cutover gated on the digest token would leave those
                // followers on their old chain base while the leader re-bases
                // — permanently incomparable, with `cutover_done` preventing
                // another cutover.
                let (cutover_gate_open, cutover_checked) = checked_members_support(
                    &raft,
                    transport.as_ref(),
                    nano_falcon_protocol::cluster_join::FEATURE_REPLICA_DIGEST_CUTOVER,
                )
                .await;
                // Re-arm on this node's leadership start and on any membership
                // change applied since the last committed cutover (an idle
                // join, or one replicated by another leader while this batcher
                // saw no submissions — #1715 review).
                let is_leader = metrics.borrow_and_update().current_leader == Some(my_id);
                if is_leader && !was_leader {
                    cutover_done = None;
                }
                was_leader = is_leader;
                cutover_done = rearm_on_membership_change(
                    cutover_done,
                    digest.membership_signature().as_ref(),
                    &cutover_checked,
                );
                let cutover = cutover_gate_open && cutover_done.is_none();
                let batch = ReplicatedBatch::new(items)
                    .with_digest(claim)
                    .with_digest_cutover(cutover);
                let written = raft.client_write(batch).await;
                cutover_done = next_cutover_latch(
                    cutover_done,
                    cutover_gate_open,
                    written.is_ok(),
                    cutover_checked,
                );
                match written {
                    Ok(res) => {
                        let mut out = res.data.items;
                        if out.len() == n {
                            for (s, item) in subs.into_iter().zip(out.drain(..)) {
                                let _ = s.resp.send(Ok(item));
                            }
                        } else {
                            // apply returns exactly one item per command; an arity
                            // mismatch is a bug, surface it rather than mis-pair.
                            for s in subs {
                                let _ = s.resp.send(Err(ProposeError::Other(format!(
                                    "raft batch response arity mismatch ({} != {n})",
                                    out.len()
                                ))));
                            }
                        }
                    }
                    Err(e) => {
                        // Preserve the leadership distinction: a `ForwardToLeader`
                        // (this node is not / no longer the leader) is a retryable
                        // leadership race, not an internal fault — classify it so
                        // the HTTP layer can answer 503 instead of 500. #1306.
                        let err = ProposeError::from_client_write(e);
                        for s in subs {
                            let _ = s.resp.send(Err(err.clone()));
                        }
                    }
                }
            }
        });
        Self {
            hi_tx,
            lo_tx,
            hi_lane: Arc::default(),
            lo_lane: Arc::default(),
            engine,
            gate_raft,
            gate_transport,
        }
    }

    async fn submit(
        &self,
        command: Command,
        now: u64,
        operation_reference: Option<i64>,
        caller: Option<nanobpmn_engine_core::CallerClaims>,
    ) -> Result<ReplicatedItem, ProposeError> {
        let (command, terminal_deadlines) = stamp_for_proposal(&self.engine, command).await;
        let (resp, rx) = tokio::sync::oneshot::channel();
        // Route fresh creation intake to the low-priority lane; the drain path
        // (completes, fails, ticks, admin) takes the high lane so it
        // is never queued behind a backlog of creates in the Raft log.
        let (tx, lane) = if is_creation_intake(&command) {
            (&self.lo_tx, &self.lo_lane)
        } else {
            (&self.hi_tx, &self.hi_lane)
        };
        // #4020: bounded admission. A client command is refused at once when
        // its lane is already slower than the wait budget (it never runs, so
        // the client may retry), and carries a queue deadline the batcher
        // sheds it past. Engine-generated work has no deadline.
        // Admission is gated on the client-work marker (a zero wait budget
        // disables shedding, not the hard depth cap), and the depth check and
        // the reservation are ONE compare-and-update, so concurrent submits
        // cannot both pass at `max_depth - 1` (#4020 review).
        let queued = std::time::Instant::now();
        let deadline = nano_server_runtime::command_admission::enqueue_deadline(queued);
        if nano_server_storage::caller_scope::is_client_command() {
            let policy = nano_server_runtime::command_admission::CommandAdmission::get();
            let last_wait = lane.last_wait_ms.load(Ordering::Relaxed);
            if lane
                .depth
                .try_update(Ordering::AcqRel, Ordering::Acquire, |d| {
                    nano_server_runtime::command_admission::admit_on_enqueue(d, last_wait, policy)
                        .then(|| d.saturating_add(1))
                })
                .is_err()
            {
                return Err(ProposeError::Overloaded);
            }
        } else {
            lane.depth.fetch_add(1, Ordering::AcqRel);
        }
        let release = |lane: &LaneStats| {
            let _ = lane
                .depth
                .try_update(Ordering::AcqRel, Ordering::Acquire, |d| {
                    Some(d.saturating_sub(1))
                });
        };
        tx.send(Submission {
            queued,
            deadline,
            lane: Some(Arc::clone(lane)),
            item: ReplicatedCommand {
                entry_version: entry_version_for(&command),
                command,
                now,
                operation_reference,
                caller,
                terminal_deadlines,
                // Decided by the batcher at proposal time (#1949, #2037).
                remote_buffered_delivery: false,
                // Decided by the batcher at proposal time (#2004).
                event_gateway_runtime: false,
                // Decided by the batcher at proposal time (#3464).
                boundary_canceling_listeners: false,
                message_correlation_ack_v2: false,
                start_dispatch_ack: false,
                // Decided by the batcher at proposal time (#2390, #2608).
                stored_value_bounds: false,
                stored_value_bounds_v2: false,
                // Decided by the batcher at proposal time (#2578).
                fanout_bounds: false,
                // Decided by the batcher at proposal time (#2277).
                start_admission_shed: false,
                // Decided by the batcher at proposal time (#632).
                adhoc_tool_boundaries: false,
                // Decided by the batcher at proposal time (#2906).
                adhoc_script_tools: false,
                // Decided by the batcher at proposal time (#2584).
                fanout_byte_bounds: false,
                // Decided by the batcher at proposal time (#3049).
                fanout_teardown_continuations: false,
                // Decided by the batcher at proposal time (#3080).
                deployment_reused_definition: false,
                config_distribution: false,
                subscription_process_id: false,
                // Decided by the batcher at proposal time (#3278).
                usage_assigned_at: false,
                // Decided by the batcher at proposal time (#3698).
                scope_teardown_stages: false,
                // Decided by the batcher at proposal time (#3597).
                enforcement_policy_fenced: false,
                budget_semantics: BUDGET_SEMANTICS_CURRENT,
            },
            resp,
        })
        .map_err(|_| {
            release(lane);
            ProposeError::Other("raft propose batcher stopped".to_string())
        })?;
        rx.await.map_err(|_| {
            ProposeError::Other("raft propose batcher dropped the response".to_string())
        })?
    }
}

/// Whether a configuration command applies under the ordered #3606
/// semantics (#3733): when the leader marked it, or whenever it carries a
/// distribution revision — such an entry is stamped with the
/// config-distribution cluster version regardless of the mark, so only an
/// ordered-capable replica ever applies it, and last-writer-wins would drop
/// its revision or tombstone.
fn config_distribution_semantics(command: &Command, marked: bool) -> bool {
    marked || command.carries_distribution_revision()
}

/// The rejection a proposed entry gets BEFORE it is written to the Raft log,
/// or `None` to propose it (#2390 review). Under the replicated `Bounded`
/// stamp, a payload nested past [`nanobpmn_engine_core::MAX_STORED_VALUE_DEPTH`]
/// is refused here with the same mapped status the engine's apply-time guard
/// returns: its tagged log encoding would exceed the JSON decoder's recursion
/// limit, so persisting it would make the log itself undecodable. A legacy
/// (unmarked) entry proposes exactly as the previous release did.
///
/// #2906: an entry NOT marked `adhoc_script_tools` (some member predates
/// `adhoc-script-tools-v1`) that carries a script-task ad-hoc tool definition
/// ([`Command::carries_adhoc_script_tools`]) is refused here too: such a
/// member cannot decode it, so logging it would wedge that member's apply.
/// The rejection is the one the engine returns for the same unmarked deploy.
fn pre_log_rejection(item: &ReplicatedCommand) -> Option<ReplicatedItem> {
    if !item.config_distribution && item.command.is_authoritative_config_write() {
        // #3733: unmarked, the write would commit without a revision or a
        // pending distribution, so nothing would ever fan it out to the other
        // partitions. Refuse it retryably until the cluster runs the ordered
        // semantics.
        return Some(ReplicatedItem {
            events: Vec::new(),
            error: Some((
                503,
                "configuration writes need every cluster member to support \
                 `config-distribution-v1` and be reachable; retry once the rolling \
                 upgrade completes"
                    .to_string(),
            )),
            error_title: Some(
                nanobpmn_engine_core::ProblemKind::Unavailable
                    .title()
                    .to_string(),
            ),
            deployment: None,
        });
    }
    if !item.adhoc_script_tools && item.command.carries_adhoc_script_tools() {
        let e = nanobpmn_engine_core::EngineError::InvalidProcessModel {
            process_id: adhoc_script_tool_process_id(&item.command),
            reason: "script-task ad-hoc tools need every cluster member to support \
                     `adhoc-script-tools-v1`; finish the rolling upgrade, then redeploy"
                .to_string(),
        };
        return Some(rejected_item(item.command.kind(), &e));
    }
    if !item.stored_value_bounds || !item.command.payload_value_too_deep() {
        return None;
    }
    let e = nanobpmn_engine_core::EngineError::ValueTooDeep {
        max: nanobpmn_engine_core::MAX_STORED_VALUE_DEPTH,
    };
    Some(rejected_item(item.command.kind(), &e))
}

/// The id of the first process a command carries with a script-task ad-hoc
/// tool (#2906), for [`pre_log_rejection`]'s error; empty for an install,
/// whose records the deploying partition already validated.
fn adhoc_script_tool_process_id(command: &Command) -> String {
    let first = |defs: &[nanobpmn_engine_core::ProcessDefinition]| {
        defs.iter()
            .find(|d| d.has_adhoc_script_tools())
            .map(|d| d.id.clone())
    };
    match command {
        Command::DeployProcess(d) => first(std::slice::from_ref(d)),
        Command::DeployResources(ds) => first(ds),
        Command::DeployBundle(b) => first(&b.processes),
        _ => None,
    }
    .unwrap_or_default()
}

/// Stamps a command with the authoritative soft-job metadata resolved from the
/// PROPOSING node's engine, before it enters the Raft log (#963, #1494, #1570):
///
/// - For `CompleteJob` / `FailJob` / `ThrowJobError`, stamps `JobAttribution`
///   (worker + deadline) onto the command itself.
/// - For any command that could terminate soft-activated jobs by cascade
///   (`CancelInstance`, `ModifyInstance`, terminate end events, interrupting
///   boundaries, `TriggerTimers`, `CorrelateMessage`, `BroadcastSignal`, …),
///   collects the live deadlines of every soft-activated job in the affected
///   instance(s) and their call-activity descendants into
///   `ReplicatedCommand::terminal_deadlines`.
///
/// Leader-local activation keeps the activation lock (and its worker) only in
/// the leader's RAM, so a follower re-running the replicated command cannot
/// derive the metadata itself. Every command enters the log through the
/// [`Batcher`] (the sole `client_write` caller), so stamping here covers every
/// write path by construction: replicas apply the identical stamped command
/// and persist identical terminal events.
async fn stamp_for_proposal(
    engine: &DeepthiHandle,
    command: Command,
) -> (
    Command,
    std::collections::BTreeMap<nanobpmn_engine_core::Key, u64>,
) {
    if !nanobpmn_engine_core::Engine::command_may_cascade_soft_jobs(&command) {
        return (command, std::collections::BTreeMap::new());
    }
    engine
        .with(move |journal| {
            let mut command = command;
            journal.engine().stamp_terminal_attribution(&mut command);
            let deadlines = journal.resolve_cascade_terminal_deadlines(&command);
            (command, deadlines)
        })
        .await
}

/// The engine-actor → Raft-leader propose channel for off-heap orphans
/// (#1447): an orphan detected inside replicated state-machine application is
/// handed to this queue (via [`OrphanQueueSink`]) and proposed by the
/// partition LEADER as a STAMPED `Command::QuarantineOffheapOrphan` — the
/// leader resolves the incident metadata from its own state, so every replica
/// applies the identical incident whatever its local residency. Unbounded:
/// orphan detection is rare (a lost spill row) and each item is tiny; the
/// journal's in-flight set keeps a key from being queued twice.
type OrphanQueue = tokio::sync::mpsc::UnboundedSender<(
    nanobpmn_engine_core::Key,
    nanobpmn_engine_core::OrphanKind,
)>;

/// The journal-facing half of the orphan propose channel (#1447): implements
/// the storage layer's `OrphanSink` trait so the engine actor can hand an
/// orphan key off without blocking.
#[derive(Debug)]
struct OrphanQueueSink {
    tx: OrphanQueue,
}

impl nano_server_storage::journal::OrphanSink for OrphanQueueSink {
    fn enqueue_orphan(
        &self,
        instance_key: nanobpmn_engine_core::Key,
        kind: nanobpmn_engine_core::OrphanKind,
    ) -> bool {
        self.tx.send((instance_key, kind)).is_ok()
    }
}

/// Wall-clock milliseconds since the Unix epoch, for the leader's replicated
/// `now` stamp on a proposed quarantine command (#1447).
fn orphan_now_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Runs `f` on the engine actor under this member's lifecycle epoch (#1473):
/// `None` (and nothing runs) once the member is retired, so a delayed task of a
/// retired predecessor can never touch the successor's journal state.
///
/// The shared lifecycle guard is moved INTO the queued actor closure, not held
/// by this future (#1574 review): the orphan drainer/watcher run under a
/// shutdown `select!`, so this future can be CANCELLED after the callback was
/// queued — a future-held guard would drop with it, letting retirement's
/// exclusive lock advance the epoch while the queued update still runs. Owned
/// by the closure, the guard is released only when the job has finished (or
/// when the actor drains it on death), so the epoch cannot advance underneath
/// a pending update.
async fn with_member_engine<R: Send + 'static>(
    engine: &DeepthiHandle,
    epoch: u64,
    f: impl FnOnce(&mut Journal) -> R + Send + 'static,
) -> Option<R> {
    let lifecycle = engine.lifecycle_enter(epoch).await?;
    Some(
        engine
            .with(move |journal| {
                let _lifecycle = lifecycle;
                f(journal)
            })
            .await,
    )
}

/// [`with_member_engine`] with a probe fired once the shared lifecycle guard
/// is held, before the actor callback is queued — so the cancellation test can
/// drop the calling future at the exact point the #1574-review race needs.
#[cfg(test)]
async fn with_member_engine_observed<R: Send + 'static>(
    engine: &DeepthiHandle,
    epoch: u64,
    f: impl FnOnce(&mut Journal) -> R + Send + 'static,
    on_guard: impl FnOnce() + Send,
) -> Option<R> {
    let lifecycle = engine.lifecycle_enter(epoch).await?;
    on_guard();
    Some(
        engine
            .with(move |journal| {
                let _lifecycle = lifecycle;
                f(journal)
            })
            .await,
    )
}

/// Proposes one orphan report as a leader-STAMPED quarantine (#1447). The
/// report stays in the journal's backlog until the command applies: a stamp of
/// `None` (the leader already holds the incident, or the instance is terminal
/// here) settles it; a failed or rejected proposal returns it to the backlog
/// for the next drain. Returns `false` once the member is retired.
async fn propose_orphan(
    batcher: &Batcher,
    engine: &DeepthiHandle,
    epoch: u64,
    key: nanobpmn_engine_core::Key,
    kind: nanobpmn_engine_core::OrphanKind,
) -> bool {
    let Some(pending) = with_member_engine(engine, epoch, move |journal| {
        journal.orphan_pending_stamp(key, kind)
    })
    .await
    else {
        return false;
    };
    // Stale queued item (#1574 review): the report was settled or discarded on
    // engine adoption (a healthy snapshot install) — never propose it.
    let Some(stamp) = pending else {
        return true;
    };
    let Some(stamp) = stamp else {
        return with_member_engine(engine, epoch, move |j| j.orphan_proposal_settled(key))
            .await
            .is_some();
    };
    let command = Command::QuarantineOffheapOrphan {
        instance_key: key,
        stamp: Some(stamp),
    };
    // No caller operationReference for an internal quarantine proposal (#1556).
    let failure = match batcher
        .submit(command, orphan_now_millis(), None, None)
        .await
    {
        Ok(item) => item
            .error
            .map(|(status, message)| format!("{status}: {message}")),
        Err(err) => Some(err.to_string()),
    };
    if let Some(error) = failure {
        tracing::error!(
            instance_key = key,
            %error,
            "orphan quarantine proposal failed (#1447); the report stays in the \
             backlog and is re-proposed by the next drain"
        );
        return with_member_engine(engine, epoch, move |j| j.orphan_proposal_failed(key))
            .await
            .is_some();
    }
    true
}

/// Stop handle for the orphan propose tasks of one partition member (#1574
/// review). The drainer task holds the engine handle and a [`Batcher`] (which
/// holds the Raft), while the channel's sender lives inside that same engine's
/// journal — an ownership cycle in which `rx.recv()` alone never returns
/// `None`. The tasks therefore also exit on an EXPLICIT stop: when this handle
/// is [stopped](Self::stop) or dropped (it is owned by [`RaftPartition`]), or
/// when the Raft core has shut down. Exiting drops their engine/Batcher/Raft
/// clones, breaking the cycle.
struct OrphanProposeStop {
    tx: tokio::sync::watch::Sender<bool>,
}

impl OrphanProposeStop {
    fn stop(&self) {
        self.tx.send_replace(true);
    }
}

impl Drop for OrphanProposeStop {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Resolves once the orphan propose tasks must exit (#1574 review): the stop
/// handle fired or was dropped, or the Raft core shut down (its metrics report
/// `Shutdown`, or the metrics channel closed with the core).
async fn orphan_propose_stopped(
    mut stop: tokio::sync::watch::Receiver<bool>,
    mut metrics: tokio::sync::watch::Receiver<openraft::RaftMetrics<NodeId, BasicNode>>,
) {
    let stop_fired = async move {
        // `wait_for` errs when the sender is dropped — also a stop.
        let _ = stop.wait_for(|stopped| *stopped).await;
    };
    let raft_down = async move {
        let _ = metrics
            .wait_for(|m| m.state == openraft::ServerState::Shutdown)
            .await;
    };
    tokio::select! {
        () = stop_fired => {}
        () = raft_down => {}
    }
}

/// Wires the orphan propose channel for one partition member (#1447). Every
/// task is bound to the member's lifecycle `epoch` (#1473) and stops once it is
/// retired, so a rebuilt successor sharing the engine actor cannot have its
/// sink or leadership flag overwritten by a delayed predecessor. Both tasks
/// also exit when the returned [`OrphanProposeStop`] fires / drops or the Raft
/// core shuts down (#1574 review), so the drainer ⇄ journal ownership cycle
/// cannot keep them (and the Raft they hold) alive past shutdown:
///
/// 1. The journal gets an [`OrphanQueueSink`] plus the member's CURRENT
///    leadership (wiring drains anything parked before it).
/// 2. A drainer proposes each queued orphan through the partition's
///    [`Batcher`] as a leader-stamped quarantine ([`propose_orphan`]).
/// 3. A metrics watcher keeps the journal's leadership flag fresh, draining the
///    parked backlog on promotion.
fn wire_orphan_propose(
    raft: &openraft::Raft<RaftConfig>,
    batcher: &Batcher,
    engine: &DeepthiHandle,
    epoch: u64,
) -> (
    OrphanProposeStop,
    tokio::task::JoinHandle<()>,
    tokio::task::JoinHandle<()>,
) {
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let sink: Arc<dyn nano_server_storage::journal::OrphanSink> = Arc::new(OrphanQueueSink { tx });
    let node_id = raft.metrics().borrow().id;
    let mut metrics = raft.metrics();
    let engine_for_watch = engine.clone();
    let watch_stopped = orphan_propose_stopped(stop_rx.clone(), raft.metrics());
    // Seed the sink first, then keep the leadership flag fresh — one task, so
    // the seed is ordered before the first leadership publish.
    let watcher = tokio::spawn(async move {
        let work = async move {
            let seeded = with_member_engine(&engine_for_watch, epoch, move |journal| {
                journal.set_orphan_sink(sink);
            })
            .await;
            if seeded.is_none() {
                return; // retired before wiring
            }
            loop {
                let is_leader = metrics.borrow().current_leader == Some(node_id);
                let published = with_member_engine(&engine_for_watch, epoch, move |journal| {
                    journal.set_orphan_leadership(is_leader)
                })
                .await;
                if published.is_none() || metrics.changed().await.is_err() {
                    break; // retired, or Raft dropped
                }
            }
        };
        tokio::select! {
            () = work => {}
            () = watch_stopped => {}
        }
    });
    let batcher = batcher.clone();
    let engine = engine.clone();
    let drain_stopped = orphan_propose_stopped(stop_rx, raft.metrics());
    let drainer = tokio::spawn(async move {
        let work = async move {
            while let Some((key, kind)) = rx.recv().await {
                if !propose_orphan(&batcher, &engine, epoch, key, kind).await {
                    break; // retired: the successor wires its own channel
                }
            }
        };
        tokio::select! {
            () = work => {}
            () = drain_stopped => {}
        }
    });
    (OrphanProposeStop { tx: stop_tx }, watcher, drainer)
}

/// How a member bootstrap treats the partition's divergence marker (#1691).
#[derive(Clone, Copy, PartialEq, Eq)]
enum BootGate {
    /// Every normal boot: a marked partition is refused
    /// ([`DivergedBootRefused`]) and its engine fenced.
    RefuseDiverged,
    /// [`RaftPartition::bootstrap_recovery_receiver`] (#1701): the caller has
    /// verified the marker and fenced the engine; the member boots
    /// recovery-only and accepts nothing but the leader's snapshot.
    RecoveryOnly,
    /// As [`RefuseDiverged`](Self::RefuseDiverged), with outbound replication
    /// held until released (#2241, [`RaftPartition::bootstrap_member_held`]).
    RefuseDivergedHeld,
}

/// A Raft-managed partition: the openraft instance plus handles to its stores.
pub struct RaftPartition {
    pub raft: openraft::Raft<RaftConfig>,
    pub node_id: NodeId,
    pub partition_id: u64,
    batcher: Batcher,
    /// Live (non-purged) log byte footprint, published by the durable log store.
    /// `0` for the volatile `MemLogStore` (in-memory/test deployments), which the
    /// compaction governor simply never byte-triggers. Read by the governor to
    /// decide byte-based snapshots — see [`snapshot_bytes_threshold`].
    log_bytes: Arc<AtomicI64>,
    /// Cumulative bytes this member (as leader) has streamed to each replication
    /// target during an `InstallSnapshot`. Shared with the partition's
    /// [`PartitionNetwork`]. Read by the hand-off catch-up loop
    /// ([`snapshot_bytes_sent`](Self::snapshot_bytes_sent)) to extend the deadline
    /// while a snapshot install is actively transferring.
    snapshot_progress: Arc<SnapshotSendProgress>,
    /// The engine actor this member's state machine drives, and the lifecycle
    /// epoch it was bound to (#1473). [`retire`](Self::retire) takes that
    /// engine's lifecycle lock EXCLUSIVE, which retires the epoch and drains
    /// every in-flight apply / snapshot build / install of this member.
    sm_engine: DeepthiHandle,
    sm_epoch: u64,
    /// This member's snapshot directory (durable under the log dir, or a fresh
    /// per-boot temp dir for a volatile-log member). Retired with the member.
    sm_snapshot_dir: PathBuf,
    /// Whether this member's snapshot directory is VOLATILE (a per-boot temp dir
    /// under [`RAFT_SNAPSHOT_DIR_PREFIX`], because the member has no durable log
    /// dir). Only a volatile dir is reclaimed on retire; a durable recovery
    /// directory is never touched.
    sm_volatile_snap: bool,
    /// Stops this member's orphan propose tasks on retire / drop (#1574
    /// review), breaking the drainer ⇄ journal ownership cycle.
    orphan_stop: OrphanProposeStop,
    /// The orphan watcher + drainer task handles (#1574 review), kept so tests
    /// can assert they exit on shutdown.
    #[cfg_attr(not(test), allow(dead_code))]
    orphan_tasks: [tokio::task::JoinHandle<()>; 2],
    /// This member's recent chain digests and divergence latch (#1664),
    /// shared with its state machine and batcher.
    digest: DigestLedger,
    /// Shared with the state machine: whether this member is still a
    /// recovery-only receiver waiting for the leader's snapshot (#1701).
    recovering: Arc<AtomicBool>,
    /// The highest leader commit index this member has been told of, plus one
    /// (`0` = none yet), recorded from inbound AppendEntries (#3723).
    leader_commit_seen: AtomicU64,
    /// Latched once this member has applied through a leader-confirmed commit
    /// position (#3723): its live set is then authoritative.
    caught_up_with_leader: AtomicBool,
    /// Outbound replication gate shared with this member's
    /// [`PartitionNetwork`] (#2241): while `false` the member sends no RPC.
    outbound_open: Arc<AtomicBool>,
    /// Count of snapshots this member's state machine BUILT and published as
    /// current (#2241): lets [`compact_to_applied`](Self::compact_to_applied)
    /// wait for a fresh capture, not just a snapshot index an older (possibly
    /// stale) snapshot already covers.
    published_builds: Arc<AtomicU64>,
}

impl RaftPartition {
    /// Boots a single-voter (RF=1) Raft group for `partition_id` on `node_id`,
    /// backed by `engine`, and initializes it so it elects itself leader. The
    /// returned partition is ready to accept [`propose`](Self::propose).
    pub async fn bootstrap_single(
        node_id: NodeId,
        partition_id: u64,
        addr: String,
        engine: DeepthiHandle,
    ) -> anyhow::Result<Self> {
        // RF=1 single voter: the brisk cadence lets the self-election complete
        // promptly (no peers means no real heartbeating), and the shared config
        // also carries the (jittered) snapshot policy so a solo replica compacts
        // its log on the same env-tunable cadence as a group member.
        let log_store = MemLogStore::default();
        let stamp_engine = engine.clone();
        let engine_for_orphans = engine.clone();
        let journal_durable_dir = journal_durable_dir(&engine).await;
        let snapshot_dir = PartitionStateMachine::temp_snapshot_dir(partition_id);
        // The divergence gate runs BEFORE the fallible state-machine
        // construction below: a snapshot-setup failure must not abort the boot
        // before a known-diverged journal is fenced (#1691).
        refuse_diverged_boot_before_setup(
            &engine,
            journal_durable_dir.as_deref(),
            &snapshot_dir,
            partition_id,
        )
        .await?;
        // Config validation is fallible too, so it also runs after the gate.
        let config = Arc::new(raft_config(partition_id).validate()?);
        let state_machine = Arc::new(PartitionStateMachine::new(
            engine,
            partition_id,
            snapshot_dir,
            journal_durable_dir,
            0,
            false,
            Arc::new(AtomicU64::new(u64::MAX)),
        )?);
        // Volatile log, but the engine journal may be durable: the same
        // boot-time divergence gate as every other constructor (#1691).
        state_machine.refuse_diverged_boot().await?;
        let (sm_engine, sm_epoch, sm_snapshot_dir) = state_machine.retirement_handles();
        let digest = state_machine.digest.clone();
        let recovering_flag = state_machine.recovering.clone();
        let snapshot_progress = Arc::new(SnapshotSendProgress::default());
        let transport: Arc<dyn RaftTransport> = Arc::new(NullTransport);
        let outbound_open = Arc::new(AtomicBool::new(true));
        let published_builds = state_machine.published_builds.clone();
        let network = PartitionNetwork::with_outbound_gate(
            transport.clone(),
            partition_id,
            snapshot_progress.clone(),
            outbound_open.clone(),
        );
        let raft = openraft::Raft::new(node_id, config, network, log_store, state_machine).await?;

        let mut members = BTreeMap::new();
        members.insert(node_id, BasicNode::new(addr));
        raft.initialize(members).await?;

        let batcher = Batcher::spawn(raft.clone(), stamp_engine, digest.clone(), transport);
        let (orphan_stop, orphan_watcher, orphan_drainer) =
            wire_orphan_propose(&raft, &batcher, &engine_for_orphans, sm_epoch);
        Ok(Self {
            raft,
            node_id,
            partition_id,
            batcher,
            log_bytes: Arc::new(AtomicI64::new(0)),
            snapshot_progress,
            sm_engine,
            sm_epoch,
            sm_snapshot_dir,
            // A single in-memory voter anchors its snapshots in a temp dir.
            sm_volatile_snap: true,
            orphan_stop,
            orphan_tasks: [orphan_watcher, orphan_drainer],
            digest,
            recovering: recovering_flag,
            leader_commit_seen: AtomicU64::new(0),
            caught_up_with_leader: AtomicBool::new(false),
            outbound_open,
            published_builds,
        })
    }

    /// Boots a single-voter (RF=1) Raft group whose **log is crash-durable**,
    /// stored under `log_dir` (milestone B). Unlike [`bootstrap_single`], the
    /// replicated log survives a restart: reopening the same `log_dir` replays the
    /// durable entries back through the (volatile) state machine to reconstruct
    /// engine state. `initialize` is skipped when the log already exists, so this
    /// is the same call for a first boot and a recovery boot.
    pub async fn bootstrap_single_durable(
        node_id: NodeId,
        partition_id: u64,
        addr: String,
        engine: DeepthiHandle,
        log_dir: impl AsRef<std::path::Path>,
    ) -> anyhow::Result<Self> {
        let log_dir = log_dir.as_ref().to_path_buf();
        let snapshot_dir = snapshot_dir_of(&log_dir);
        let journal_durable_dir = journal_durable_dir(&engine).await;
        // The divergence gate runs BEFORE the fallible log-store open and
        // state-machine construction below: a setup failure must not abort the
        // boot before a known-diverged journal is fenced (#1691).
        refuse_diverged_boot_before_setup(
            &engine,
            journal_durable_dir.as_deref(),
            &snapshot_dir,
            partition_id,
        )
        .await?;
        // Config validation is fallible too, so it also runs after the gate.
        let config = Arc::new(raft_config(partition_id).validate()?);
        let log_store = crate::raft_logstore::RaftLogStore::open(&log_dir)?;
        refuse_unreplicable_retained_log(&log_store)?;
        let log_bytes = log_store.bytes_handle();
        let stamp_engine = engine.clone();
        let engine_for_orphans = engine.clone();
        let state_machine = Arc::new(PartitionStateMachine::new(
            engine,
            partition_id,
            snapshot_dir,
            journal_durable_dir,
            node_id,
            false,
            Arc::new(AtomicU64::new(u64::MAX)),
        )?);
        let (sm_engine, sm_epoch, sm_snapshot_dir) = state_machine.retirement_handles();
        let digest = state_machine.digest.clone();
        let recovering_flag = state_machine.recovering.clone();
        // A durable journal-backed engine already holds every entry its journal
        // recorded: boot from the newer of journal and snapshot so openraft
        // re-applies neither's entries (#1405).
        state_machine.restore_newest_boot_state().await?;
        let snapshot_progress = Arc::new(SnapshotSendProgress::default());
        let transport: Arc<dyn RaftTransport> = Arc::new(NullTransport);
        let outbound_open = Arc::new(AtomicBool::new(true));
        let published_builds = state_machine.published_builds.clone();
        let network = PartitionNetwork::with_outbound_gate(
            transport.clone(),
            partition_id,
            snapshot_progress.clone(),
            outbound_open.clone(),
        );
        let raft = openraft::Raft::new(node_id, config, network, log_store, state_machine).await?;

        // A fresh log needs the one-shot membership bootstrap; a recovered log
        // already carries it, so initializing again would be an error.
        if !raft.is_initialized().await? {
            let mut members = BTreeMap::new();
            members.insert(node_id, BasicNode::new(addr));
            raft.initialize(members).await?;
        }

        let batcher = Batcher::spawn(raft.clone(), stamp_engine, digest.clone(), transport);
        let (orphan_stop, orphan_watcher, orphan_drainer) =
            wire_orphan_propose(&raft, &batcher, &engine_for_orphans, sm_epoch);
        Ok(Self {
            raft,
            node_id,
            partition_id,
            batcher,
            log_bytes,
            snapshot_progress,
            sm_engine,
            sm_epoch,
            sm_snapshot_dir,
            // Snapshots anchor next to the durable log — never reclaimed on retire.
            sm_volatile_snap: false,
            orphan_stop,
            orphan_tasks: [orphan_watcher, orphan_drainer],
            digest,
            recovering: recovering_flag,
            leader_commit_seen: AtomicU64::new(0),
            caught_up_with_leader: AtomicBool::new(false),
            outbound_open,
            published_builds,
        })
    }

    /// Boots one **voter** of a multi-node Raft group (RF>1, milestone C) over a
    /// shared [`RaftTransport`], without initializing membership. The caller boots
    /// every member, registers their handles with the transport, then calls
    /// [`initialize`](Self::initialize) once on a single member to form the group.
    /// Splitting construction from initialization is required because a voter must
    /// be able to *receive* AppendEntries/Vote before the group is formed.
    ///
    /// `log_dir` selects the log store: `Some(dir)` uses the crash-durable
    /// file-backed [`RaftLogStore`](crate::raft_logstore::RaftLogStore) (one
    /// directory per partition replica), so a voter — leader *or* follower —
    /// recovers its replicated log after a restart instead of losing everything
    /// it had replicated. `None` falls back to the volatile [`MemLogStore`], used
    /// by in-memory deployments and tests. Either way the log is compacted by
    /// snapshots (see [`raft_config`]'s `snapshot_policy`), so it does not grow
    /// without bound.
    pub async fn bootstrap_member(
        node_id: NodeId,
        partition_id: u64,
        engine: DeepthiHandle,
        transport: Arc<dyn RaftTransport>,
        log_dir: Option<std::path::PathBuf>,
        evict_eligible: bool,
    ) -> anyhow::Result<Self> {
        Self::bootstrap_member_inner(
            node_id,
            partition_id,
            engine,
            transport,
            log_dir,
            evict_eligible,
            BootGate::RefuseDiverged,
        )
        .await
    }

    /// [`bootstrap_member`](Self::bootstrap_member) with outbound replication
    /// HELD (#2241): the member runs (re-applies its log, can be snapshotted
    /// and purged) but sends no RPC to any peer until
    /// [`release_outbound`](Self::release_outbound). Used for a legacy
    /// partition-0 owner, whose restored leader would otherwise start shipping
    /// its legacy log to a resyncing replica before it is compacted.
    pub async fn bootstrap_member_held(
        node_id: NodeId,
        partition_id: u64,
        engine: DeepthiHandle,
        transport: Arc<dyn RaftTransport>,
        log_dir: Option<std::path::PathBuf>,
        evict_eligible: bool,
    ) -> anyhow::Result<Self> {
        Self::bootstrap_member_inner(
            node_id,
            partition_id,
            engine,
            transport,
            log_dir,
            evict_eligible,
            BootGate::RefuseDivergedHeld,
        )
        .await
    }

    /// Opens a member booted by
    /// [`bootstrap_member_held`](Self::bootstrap_member_held) for replication.
    ///
    /// Replication streams that ran while held may be wedged on RPCs that
    /// failed or timed out across the compaction's log purge, so a leader
    /// re-runs its election: a new term rebuilds every replication stream
    /// from scratch, and a target behind the purged prefix is then sent the
    /// snapshot. A non-leader has no streams to reset.
    pub async fn release_outbound(&self) -> Result<(), String> {
        let was_held = !self.outbound_open.swap(true, Ordering::SeqCst);
        if was_held && self.raft.metrics().borrow().current_leader == Some(self.node_id) {
            self.raft
                .trigger()
                .elect()
                .await
                .map_err(|e| format!("re-elect after release: {e}"))?;
        }
        Ok(())
    }

    /// Whether this member may currently send RPCs to its peers.
    pub fn outbound_released(&self) -> bool {
        self.outbound_open.load(Ordering::SeqCst)
    }

    /// The single construction body behind [`bootstrap_member`],
    /// [`bootstrap_fresh_receiver`] and [`bootstrap_recovery_receiver`]: `gate`
    /// selects whether a divergence-marked partition is refused (every normal
    /// boot) or booted recovery-only (#1701).
    async fn bootstrap_member_inner(
        node_id: NodeId,
        partition_id: u64,
        engine: DeepthiHandle,
        transport: Arc<dyn RaftTransport>,
        log_dir: Option<std::path::PathBuf>,
        evict_eligible: bool,
        gate: BootGate,
    ) -> anyhow::Result<Self> {
        let outbound_held = gate == BootGate::RefuseDivergedHeld;
        let journal_durable_dir = journal_durable_dir(&engine).await;
        // Anchor snapshots next to the durable log when there is one, else a temp
        // dir for the volatile (in-memory-log) deployments.
        let volatile_snap = log_dir.is_none();
        let snapshot_dir = match log_dir.as_ref() {
            Some(dir) => snapshot_dir_of(dir),
            None => PartitionStateMachine::temp_snapshot_dir(partition_id),
        };
        // Live current-leader signal the state machine's terminal-eviction gate
        // reads. Only meaningful for an evict-eligible follower; kept fresh by a
        // metrics watcher spawned below once the Raft handle exists.
        let leader = Arc::new(AtomicU64::new(u64::MAX));
        let stamp_engine = engine.clone();
        let engine_for_orphans = engine.clone();
        // The divergence gate runs BEFORE the fallible state-machine
        // construction below: a snapshot-setup failure must not abort the boot
        // before a known-diverged journal is fenced (#1691). A recovery-only
        // boot (#1701) was gated (marker present, engine fenced) by its caller.
        let recovering = match gate {
            BootGate::RefuseDiverged | BootGate::RefuseDivergedHeld => {
                refuse_diverged_boot_before_setup(
                    &engine,
                    journal_durable_dir.as_deref(),
                    &snapshot_dir,
                    partition_id,
                )
                .await?;
                false
            }
            BootGate::RecoveryOnly => true,
        };
        // Config validation is fallible too, so it also runs after the gate.
        let config = Arc::new(raft_config(partition_id).validate()?);
        let state_machine = Arc::new(PartitionStateMachine::new(
            engine,
            partition_id,
            snapshot_dir,
            journal_durable_dir,
            node_id,
            evict_eligible,
            leader.clone(),
        )?);
        // Armed BEFORE openraft can call `apply` (#1701).
        state_machine.recovering.store(recovering, Ordering::SeqCst);
        let (sm_engine, sm_epoch, sm_snapshot_dir) = state_machine.retirement_handles();
        let digest = state_machine.digest.clone();
        let recovering_flag = state_machine.recovering.clone();
        // Restore the engine from the durable current snapshot (if any) BEFORE
        // openraft is constructed: with a compacted log the snapshot holds the
        // purged prefix, and the state machine already carries its applied
        // metadata, so openraft's `get_initial_state` reconciles cleanly and only
        // replays the post-snapshot log tail. Without this a rejoining node whose
        // log was purged fails to host the partition entirely.
        //
        // A durable log resumes on-disk: the engine was rebuilt from its durable
        // journal, so the NEWER of journal and snapshot wins, with matching
        // applied metadata, and openraft only re-applies entries neither holds
        // (#1405). A volatile (fresh-receiver) member restores its snapshot (if
        // any) and otherwise installs the leader's.
        //
        // A recovery-only member (#1701) restores NOTHING: its local state is
        // known-diverged, so it waits, empty, for the leader's snapshot.
        if recovering {
            anyhow::ensure!(
                log_dir.is_none(),
                "partition {partition_id}: a recovery-only member never resumes a durable log"
            );
        } else if log_dir.is_some() {
            state_machine.restore_newest_boot_state().await?;
        } else {
            state_machine.restore_from_current_snapshot().await?;
        }
        let snapshot_progress = Arc::new(SnapshotSendProgress::default());
        let outbound_open = Arc::new(AtomicBool::new(!outbound_held));
        let published_builds = state_machine.published_builds.clone();
        let network = PartitionNetwork::with_outbound_gate(
            transport.clone(),
            partition_id,
            snapshot_progress.clone(),
            outbound_open.clone(),
        );
        // One `Raft` handle, two possible log stores. The handle erases the log
        // storage type, so both arms yield the same `RaftPartition`; building the
        // `Raft` inside each arm avoids needing a common concrete store type. The
        // durable arm also captures the store's live-byte handle for the governor;
        // the volatile arm has none (never byte-triggered).
        let (raft, log_bytes) = match log_dir {
            Some(dir) => {
                let log_store = crate::raft_logstore::RaftLogStore::open(dir)?;
                refuse_unreplicable_retained_log(&log_store)?;
                let log_bytes = log_store.bytes_handle();
                let raft =
                    openraft::Raft::new(node_id, config, network, log_store, state_machine).await?;
                (raft, log_bytes)
            }
            None => {
                let log_store = MemLogStore::default();
                let raft =
                    openraft::Raft::new(node_id, config, network, log_store, state_machine).await?;
                (raft, Arc::new(AtomicI64::new(0)))
            }
        };
        let batcher = Batcher::spawn(raft.clone(), stamp_engine, digest.clone(), transport);
        let (orphan_stop, orphan_watcher, orphan_drainer) =
            wire_orphan_propose(&raft, &batcher, &engine_for_orphans, sm_epoch);
        // Keep the state machine's leader signal fresh so its terminal-eviction
        // gate flips off the instant this member wins leadership. Only needed for
        // an evict-eligible follower; an owned member never evicts in `apply`.
        if evict_eligible {
            let mut metrics = raft.metrics();
            tokio::spawn(async move {
                loop {
                    let cur = metrics.borrow().current_leader.unwrap_or(u64::MAX);
                    leader.store(cur, Ordering::Relaxed);
                    if metrics.changed().await.is_err() {
                        break; // Raft dropped: the watcher's job is done.
                    }
                }
            });
        }
        Ok(Self {
            raft,
            node_id,
            partition_id,
            batcher,
            log_bytes,
            snapshot_progress,
            sm_engine,
            sm_epoch,
            sm_snapshot_dir,
            sm_volatile_snap: volatile_snap,
            orphan_stop,
            orphan_tasks: [orphan_watcher, orphan_drainer],
            digest,
            recovering: recovering_flag,
            leader_commit_seen: AtomicU64::new(0),
            caught_up_with_leader: AtomicBool::new(false),
            outbound_open,
            published_builds,
        })
    }

    /// Forms the Raft group from `members` (node id → address). Call once, on one
    /// member, after every voter has been booted and registered with the shared
    /// transport. A no-op (skipped) if the group is already initialized.
    pub async fn initialize(&self, members: BTreeMap<NodeId, BasicNode>) -> anyhow::Result<()> {
        if !self.raft.is_initialized().await? {
            self.raft.initialize(members).await?;
        }
        Ok(())
    }

    /// Boots this node's member for `partition_id` as a **fresh receiver**: an
    /// uninitialized, receive-only member with an EMPTY log, a default (never
    /// granted) vote and no committed / applied / snapshot state, so whichever
    /// leader it is handed to replicates its lineage onto a blank slate. A
    /// receiver that came up carrying a prior lineage would present the new
    /// leader with a divergent COMMITTED prefix — a Raft safety violation that
    /// openraft (rightly) asserts on (`committed log should never be truncated`,
    /// issue #1454).
    ///
    /// The single canonical constructor for every receiver path (the hand-off /
    /// promotion rebuild-as-receiver and the boot-deferred receiver). It fails
    /// closed: a member that is not provably empty is shut down and an error is
    /// returned rather than letting it join a group.
    pub async fn bootstrap_fresh_receiver(
        node_id: NodeId,
        partition_id: u64,
        engine: DeepthiHandle,
        transport: Arc<dyn RaftTransport>,
        evict_eligible: bool,
    ) -> anyhow::Result<Self> {
        // No durable log dir: a receiver never resumes an on-disk lineage, and a
        // volatile member anchors its snapshots in a fresh per-boot temp dir, so
        // no prior snapshot can seed its applied state either.
        // The divergence marker (#1691) is still resolved at the ENGINE
        // journal's stable durable dir (`bootstrap_member`), so a marked
        // journal refuses this receiver too ([`DivergedBootRefused`]).
        let part = Self::bootstrap_member(
            node_id,
            partition_id,
            engine,
            transport,
            None,
            evict_eligible,
        )
        .await?;
        if let Err(e) = part.ensure_fresh_receiver_state().await {
            part.raft.shutdown().await.ok();
            return Err(e);
        }
        Ok(part)
    }

    /// Boots a **recovery-only receiver** for a partition whose crash-durable
    /// divergence marker (#1691) is present, so a divergence-fenced replica
    /// heals itself from the leader without an operator (#1701).
    ///
    /// Every other constructor REFUSES a marked partition
    /// ([`DivergedBootRefused`]); this is the one public path that boots it,
    /// and only as a recovery receiver:
    ///
    /// - the engine journal is fenced FIRST, so no direct (non-Raft) write can
    ///   extend the known-diverged state;
    /// - the member is a fresh receiver (empty volatile log, default vote,
    ///   nothing committed/applied/snapshotted — checked like
    ///   [`bootstrap_fresh_receiver`]) that restores NO local state;
    /// - its state machine refuses every entry `apply` (fail closed, before the
    ///   engine is touched) and accepts only an `InstallSnapshot` from the
    ///   leader. Snapshot builds are refused by the fenced journal, so local
    ///   state is never served to a peer either;
    /// - the install adopts the leader's state, checkpoints it as the journal's
    ///   recovery base (which lifts the fence only on success), and only THEN
    ///   durably clears the marker and leaves recovery mode — after which the
    ///   member continues as a normal replica. A crash anywhere before the
    ///   clear leaves the marker in place, so the next boot recovers again.
    ///
    /// Fails (without fencing anything) when the partition carries no marker:
    /// a healthy partition boots through [`bootstrap_fresh_receiver`].
    pub async fn bootstrap_recovery_receiver(
        node_id: NodeId,
        partition_id: u64,
        engine: DeepthiHandle,
        transport: Arc<dyn RaftTransport>,
        evict_eligible: bool,
    ) -> anyhow::Result<Self> {
        let journal_durable_dir = journal_durable_dir(&engine).await;
        // A volatile journal has no durable state to fence, so its marker
        // would live in this boot's fresh temp snapshot dir — i.e. it can only
        // be present for a journal with a durable dir.
        let Some(durable) = journal_durable_dir.as_deref() else {
            anyhow::bail!(
                "partition {partition_id}: no divergence marker (volatile journal); boot a \
                 fresh receiver instead (#1701)"
            );
        };
        let marker = divergence_marker_path(Some(durable), durable, partition_id);
        anyhow::ensure!(
            read_divergence_marker(&marker).is_some(),
            "partition {partition_id}: no divergence marker at {marker:?}; boot a fresh \
             receiver instead (#1701)"
        );
        // Fence before any fallible setup (#1691): the journal is known
        // diverged and must not take a direct write while we construct. Also
        // mark divergence-recovery mode (#1608 review): while it lasts, the
        // journal's snapshot-adoption path skips the receiver-local
        // loss-episode backfill — the diverged journal's retained prefix is
        // not the verified committed prefix the leader snapshotted, so
        // folding it in would import supersedes/settlements the leader never
        // committed and checkpoint the altered maps.
        engine.with(|journal| journal.abort_raft_entry()).await;
        engine
            .with(|journal| journal.set_divergence_recovery(true))
            .await;
        let part = Self::bootstrap_member_inner(
            node_id,
            partition_id,
            engine,
            transport,
            None,
            evict_eligible,
            BootGate::RecoveryOnly,
        )
        .await?;
        if let Err(e) = part.ensure_fresh_receiver_state().await {
            part.raft.shutdown().await.ok();
            return Err(e);
        }
        tracing::warn!(
            partition = partition_id,
            node = node_id,
            "raft: partition booted RECOVERY-ONLY over a divergence marker; waiting for the \
             leader's snapshot (#1701)"
        );
        Ok(part)
    }

    /// Boots this node's receiver for `partition_id`, healing a
    /// divergence-marked partition instead of refusing it (#1701): a
    /// [`bootstrap_fresh_receiver`](Self::bootstrap_fresh_receiver) when the
    /// partition is healthy, else — only on a typed [`DivergedBootRefused`] —
    /// a [`bootstrap_recovery_receiver`](Self::bootstrap_recovery_receiver).
    /// The one call every server receiver path uses, so the heal-vs-refuse
    /// decision lives in one place. Durable-log (quorum voter) boots still
    /// refuse: rebuilding a voter on an empty log is the amnesiac-voter hazard.
    pub async fn bootstrap_receiver_healing(
        node_id: NodeId,
        partition_id: u64,
        engine: DeepthiHandle,
        transport: Arc<dyn RaftTransport>,
        evict_eligible: bool,
    ) -> anyhow::Result<Self> {
        match Self::bootstrap_fresh_receiver(
            node_id,
            partition_id,
            engine.clone(),
            transport.clone(),
            evict_eligible,
        )
        .await
        {
            Err(e) if e.downcast_ref::<DivergedBootRefused>().is_some() => {
                Self::bootstrap_recovery_receiver(
                    node_id,
                    partition_id,
                    engine,
                    transport,
                    evict_eligible,
                )
                .await
            }
            other => other,
        }
    }

    /// Whether this member is still a recovery-only receiver waiting for the
    /// leader's snapshot (#1701) — see
    /// [`bootstrap_recovery_receiver`](Self::bootstrap_recovery_receiver).
    pub fn is_recovering(&self) -> bool {
        self.recovering.load(Ordering::SeqCst)
    }

    /// The leader commit index (`index + 1`) an inbound AppendEntries carries,
    /// read before dispatch consumes the request (#3723). Pass it to
    /// [`observe_leader_commit`](Self::observe_leader_commit) with the response.
    pub fn leader_commit_of(req: &crate::raft_net::RaftRpcRequest) -> Option<u64> {
        match req {
            crate::raft_net::RaftRpcRequest::AppendEntries(r) => {
                r.leader_commit.map(|c| c.index.saturating_add(1))
            }
            _ => None,
        }
    }

    /// Records the leader commit carried by an inbound AppendEntries (#3723),
    /// but only when Raft ACCEPTED the request, so a stale AppendEntries from
    /// a superseded leader or lineage (rejected with `HigherVote`, or a log
    /// `Conflict`) can never raise the irreversible maximum that
    /// [`awaiting_leader_state`](Self::awaiting_leader_state) waits on.
    pub fn observe_leader_commit(
        &self,
        leader_commit: Option<u64>,
        resp: &crate::raft_net::RaftRpcResponse,
    ) {
        if let Some(c) = accepted_leader_commit(leader_commit, resp) {
            self.leader_commit_seen.fetch_max(c, Ordering::SeqCst);
        }
    }

    /// Whether this member's state is not yet authoritative because it still
    /// awaits the leader's state (#3723): a recovery receiver, or a fresh
    /// receiver ([`bootstrap_fresh_receiver`](Self::bootstrap_fresh_receiver))
    /// that has not yet applied through a leader-confirmed commit position. A
    /// receiver paused between catch-up batches, or one holding restored or
    /// snapshot-delivered state with no accepted AppendEntries yet, has
    /// applied *something*, so "applied anything" is not enough. A leader is
    /// confirmed once it has applied an entry of its own term (Raft applies
    /// that only after every earlier committed entry). Once caught up the
    /// answer latches, so a healthy follower that lags the leader by an
    /// in-flight batch is not excluded on every sweep.
    pub fn awaiting_leader_state(&self) -> bool {
        let (applied, leader_applied_own_term) = {
            let m = self.raft.metrics().borrow().clone();
            let applied = m
                .last_applied
                .map(|l| l.index.saturating_add(1))
                .unwrap_or(0);
            let own_term = m.state == openraft::ServerState::Leader
                && m.last_applied.is_some_and(|l| {
                    l.leader_id.term == m.vote.leader_id().term
                        && l.leader_id.node_id == self.node_id
                });
            (applied, own_term)
        };
        // A shutdown or divergence-latched member (e.g. a predecessor left
        // registered while `retire_and_resolve_engine` rebuilds its receiver)
        // no longer tracks the leader, so it is never authoritative,
        // whatever it latched before (#3723 review).
        let defunct = self.is_shutdown() || self.divergence().is_some();
        let awaiting = awaiting_leader_state(
            defunct,
            self.is_recovering(),
            self.caught_up_with_leader.load(Ordering::SeqCst),
            leader_applied_own_term,
            applied,
            self.leader_commit_seen.load(Ordering::SeqCst),
        );
        if !awaiting && !defunct {
            self.caught_up_with_leader.store(true, Ordering::SeqCst);
        }
        awaiting
    }

    /// The voter ids of the membership this member recovered and currently
    /// holds, read from the Raft core's own state. Not from `metrics()`: right
    /// after [`bootstrap_member`](Self::bootstrap_member) returns, the metrics
    /// may still be the initial, EMPTY snapshot until the core publishes, so a
    /// guard reading them could see no voters at all (#3719).
    pub async fn effective_voter_ids(&self) -> anyhow::Result<Vec<NodeId>> {
        Ok(self
            .raft
            .with_raft_state(|s| {
                s.membership_state
                    .effective()
                    .membership()
                    .voter_ids()
                    .collect()
            })
            .await?)
    }

    /// Fails unless this member's Raft state is that of a fresh receiver: no log,
    /// a default vote, and nothing committed, applied or snapshotted.
    pub async fn ensure_fresh_receiver_state(&self) -> anyhow::Result<()> {
        let committed = self.raft.with_raft_state(|s| s.committed).await?;
        let m = self.raft.metrics().borrow().clone();
        anyhow::ensure!(
            m.last_log_index.is_none()
                && m.vote == openraft::Vote::default()
                && committed.is_none()
                && m.last_applied.is_none()
                && m.snapshot.is_none(),
            "partition {}: a fresh receiver must start empty, found last_log_index={:?} \
             vote={:?} committed={committed:?} last_applied={:?} snapshot={:?}",
            self.partition_id,
            m.last_log_index,
            m.vote,
            m.last_applied,
            m.snapshot,
        );
        Ok(())
    }

    /// Awaits this node becoming the *established leader* of the group — its
    /// `current_leader` metric reads self — bounded by `timeout`. Returns whether
    /// leadership was observed within the budget.
    ///
    /// A freshly initialized single-voter group elects itself almost immediately,
    /// but under CPU starvation the openraft leader transition can lag well past a
    /// caller's short retry window. The leader-durable self-promote waits here so
    /// it does not return before leadership is real: otherwise the recovery tick's
    /// post-promote hold-down (a fixed tick budget) can expire while the metric
    /// still lags and re-promote the SAME partition at the next epoch — an
    /// unbounded epoch climb under load. Tying the barrier to the leadership event
    /// (not wall-clock ticks) makes the reclaim epoch deterministic.
    pub async fn wait_for_self_leadership(&self, timeout: std::time::Duration) -> bool {
        let mut metrics = self.raft.metrics();
        let deadline = std::time::Instant::now() + timeout;
        loop {
            if metrics.borrow().current_leader == Some(self.node_id) {
                return true;
            }
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                return false;
            }
            // Wake on the next metrics change or when the budget lapses, whichever
            // comes first — no busy-poll.
            if tokio::time::timeout(remaining, metrics.changed())
                .await
                .is_err()
            {
                return metrics.borrow().current_leader == Some(self.node_id);
            }
        }
    }

    /// Adds `node` as a **learner** (non-voting replica) of this group — the
    /// leader-durable path (ADR 0003). A learner receives the replicated log in the
    /// background but does NOT count toward the write quorum, so the leader (sole
    /// voter) acks without waiting for it. Idempotent in effect: re-adding an
    /// existing learner is a cheap no-op error we swallow. `blocking = false` so the
    /// call returns immediately rather than waiting for the learner to catch up —
    /// catch-up proceeds asynchronously, which is the whole point of the tier.
    pub async fn add_learner(&self, node_id: NodeId, node: BasicNode) -> anyhow::Result<()> {
        match self.raft.add_learner(node_id, node, false).await {
            Ok(_) => Ok(()),
            // Already a member (learner or voter): nothing to do.
            Err(e) if e.to_string().contains("already") => Ok(()),
            Err(e) => Err(anyhow::anyhow!("add_learner({node_id}): {e}")),
        }
    }

    /// Adds `node` as a learner and **blocks until it has caught up** to the
    /// leader's log (openraft `blocking = true`), so a subsequent
    /// [`change_voters_to`](Self::change_voters_to) that promotes it to voter
    /// won't stall the group on a lagging replica. Used by the leadership
    /// hand-off: the incumbent leader brings the returning owner fully in sync
    /// as a learner BEFORE transferring the voting membership to it.
    ///
    /// CAUTION: under a sustained high write rate the learner may never catch up
    /// (the log grows faster than replication) and this call can block
    /// indefinitely — callers MUST wrap it in a timeout and quiesce writes for
    /// the partition while it runs (the Phase C hand-off write-gate). Idempotent
    /// against an already-present member.
    pub async fn add_learner_blocking(
        &self,
        node_id: NodeId,
        node: BasicNode,
    ) -> anyhow::Result<()> {
        match self.raft.add_learner(node_id, node, true).await {
            Ok(_) => Ok(()),
            Err(e) if e.to_string().contains("already") => Ok(()),
            Err(e) => Err(anyhow::anyhow!("add_learner_blocking({node_id}): {e}")),
        }
    }

    /// Replaces this group's voting membership with exactly `voters` (openraft
    /// `change_membership(ReplaceAllVoters, retain = true)`). Every current voter
    /// NOT in `voters` is demoted to a **learner** (retained, not removed), and
    /// if the current leader is among the demoted it steps down — this is how the
    /// hand-off transfers leadership to the returning owner without ever forming
    /// a competing group. Every id in `voters` MUST already be a learner of this
    /// group (call [`add_learner_blocking`](Self::add_learner_blocking) first) or
    /// openraft rejects it with `LearnerNotFound`.
    ///
    /// CAUTION: openraft commits this as a two-step joint change; if the leader
    /// loses leadership or crashes between the joint and the final uniform commit
    /// the group is left in the JOINT config (needs a quorum of BOTH the old and
    /// new voter sets). Callers must treat a mid-flight failure as "joint
    /// suspected" and NOT fall back to forming a fresh competing group (Phase D).
    pub async fn change_voters_to(&self, voters: Vec<NodeId>) -> anyhow::Result<()> {
        self.raft
            .change_membership(voters, true)
            .await
            .map(|_| ())
            .map_err(|e| anyhow::anyhow!("change_voters_to: {e}"))
    }

    /// The replication lag (in log entries) of learner/voter `node_id` behind
    /// this leader's last log index, or `None` if we are not the leader or have
    /// no replication record for `node_id` yet. Used by the hand-off to poll a
    /// learner toward zero lag before promoting it to voter. Cheap: reads the
    /// openraft metrics watch.
    pub fn replication_lag(&self, node_id: NodeId) -> Option<u64> {
        let metrics = self.raft.metrics();
        let m = metrics.borrow();
        if m.state != openraft::ServerState::Leader {
            return None;
        }
        let last = m.last_log_index.unwrap_or(0);
        let repl = m.replication.as_ref()?;
        let matched = repl.get(&node_id)?.as_ref().map(|l| l.index).unwrap_or(0);
        Some(last.saturating_sub(matched))
    }

    /// The matched log index of learner/voter `node_id` on this leader — how far
    /// replication (log stream or a completed snapshot install) has durably
    /// carried it — or `None` if we are not the leader, have no replication
    /// record yet, or the target has matched nothing (a snapshot install still in
    /// flight reports `None` here until it lands). Distinct from
    /// [`replication_lag`](Self::replication_lag): the hand-off catch-up watches
    /// this to tell a learner that is genuinely *advancing* (extend the deadline)
    /// from one that has *stalled* (abort early) — lag alone can't, since under a
    /// moving log head a steadily-catching-up learner shows constant lag.
    pub fn learner_matched(&self, node_id: NodeId) -> Option<u64> {
        let metrics = self.raft.metrics();
        let m = metrics.borrow();
        if m.state != openraft::ServerState::Leader {
            return None;
        }
        let repl = m.replication.as_ref()?;
        repl.get(&node_id)?.as_ref().map(|l| l.index)
    }

    /// Cumulative bytes this leader has streamed to `node_id` during an
    /// `InstallSnapshot`, or `None` if no snapshot chunk has been sent to it yet.
    ///
    /// openraft's leader metrics report only a matched `LogId` per target, which
    /// stays `None` for the *entire* snapshot install — so
    /// [`learner_matched`](Self::learner_matched) cannot distinguish a large
    /// install that is actively transferring from a wedged/dead learner. This
    /// byte counter (bumped per acknowledged chunk in the partition network) is
    /// that missing signal: the hand-off catch-up loop watches it to **extend** the
    /// deadline while an install streams, and to detect a genuinely stalled
    /// transfer (bytes stop advancing) — see `evaluate_catchup`.
    pub fn snapshot_bytes_sent(&self, node_id: NodeId) -> Option<u64> {
        self.snapshot_progress.bytes_sent(node_id)
    }

    /// Replicates `command` (stamped with `now`) through the Raft log and applies
    /// it once committed, returning the events it produced. At RF=1 this commits
    /// as soon as the local log write lands. Routed through the per-partition
    /// [`Batcher`], so a flood of concurrent proposes coalesces into batched
    /// entries; a lone proposer forms a batch of one.
    pub async fn propose(&self, command: Command, now: u64) -> anyhow::Result<Vec<Event>> {
        Ok(self.propose_result_ref(command, now, None).await?.events)
    }

    /// Whether the batcher would stamp the disk-pressure start-admission
    /// shed (#2277) on an engine-start entry proposed now — the exact
    /// predicate it uses ([`start_admission_shed_gate`]), so the tick can skip
    /// proposing `TriggerTimers` whose only due work is held start timers.
    pub async fn start_admission_shed_active(&self) -> bool {
        start_admission_shed_gate(
            &self.batcher.gate_raft,
            self.batcher.gate_transport.as_ref(),
        )
        .await
    }

    /// Whether the batcher would stamp `feature`'s capability envelope on an
    /// entry proposed now — the exact predicate it uses (#1986), so a caller
    /// proposing an entry only to activate a capability never proposes one the
    /// batcher then leaves unstamped (a perpetual no-op proposal loop).
    pub async fn capability_gate_open(&self, feature: &'static str) -> bool {
        cluster_capability_gate(
            &self.batcher.gate_raft,
            self.batcher.gate_transport.as_ref(),
            feature,
        )
        .await
    }

    /// Like [`propose`](Self::propose) but returns the full per-command
    /// [`ReplicatedItem`] so the caller can distinguish a successful apply
    /// (events) from an engine rejection (`error`). Used by the server write path
    /// to map 404/409 statuses through the Raft log.
    pub async fn propose_result(
        &self,
        command: Command,
        now: u64,
    ) -> Result<ReplicatedItem, ProposeError> {
        self.propose_result_ref(command, now, None).await
    }

    /// [`propose_result`](Self::propose_result) for a command carrying a
    /// caller `operationReference` (#1556), replicated on the command envelope.
    pub async fn propose_result_ref(
        &self,
        command: Command,
        now: u64,
        operation_reference: Option<i64>,
    ) -> Result<ReplicatedItem, ProposeError> {
        // #2700: every propose funnels through here, so the caller of the
        // proposing task (the REST request / Falcon frame scope) is
        // replicated with the command; engine-generated proposals (ticks,
        // routing) run outside any scope and carry none.
        self.propose_result_caller_ref(command, now, operation_reference, crate::caller::current())
            .await
    }

    /// [`propose_result_ref`](Self::propose_result_ref) for a command
    /// carrying its authenticated caller (#2700), replicated on the command
    /// envelope next to the `operationReference` so every replica records the
    /// same caller.
    pub async fn propose_result_caller_ref(
        &self,
        command: Command,
        now: u64,
        operation_reference: Option<i64>,
        caller: Option<nanobpmn_engine_core::CallerClaims>,
    ) -> Result<ReplicatedItem, ProposeError> {
        self.batcher
            .submit(command, now, operation_reference, caller)
            .await
    }

    /// Whether this partition's Raft core has entered `Shutdown` — it has
    /// terminated (e.g. on an unrecoverable storage error) and no longer applies
    /// committed entries, so every instance/job routed here is stranded. A healthy
    /// partition is `Learner`/`Follower`/`Candidate`/`Leader`; only a dead one is
    /// `Shutdown`. Read on-demand from the openraft metrics watch (cheap borrow).
    pub fn is_shutdown(&self) -> bool {
        self.raft.metrics().borrow().state == openraft::ServerState::Shutdown
    }

    /// The replica divergence this member fail-stopped on (ADR 0066 slice 5,
    /// #1664), if any. Sticky for the member's life: a diverged member is
    /// `Shutdown` and must be rebuilt — resynced from the leader's snapshot,
    /// never resumed on its own (diverged) state.
    pub fn divergence(&self) -> Option<Divergence> {
        self.digest.divergence()
    }

    /// TEST-ONLY (#1664): latch a divergence on this member without the
    /// apply-path fail-stop, so a test can drive the rebuild/promotion paths
    /// against a diverged member whose engine is otherwise healthy.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn latch_divergence_for_test(&self, d: Divergence) {
        self.digest.set_diverged(d);
    }

    /// This member's latest recorded chain digest claim (#1664): the chain
    /// after its last applied entry. Two replicas that applied the same log
    /// prefix report equal claims.
    pub fn digest_claim(&self) -> Option<DigestClaim> {
        self.digest.latest_claim()
    }

    /// Fully retires this member (#1473) and returns the engine's lifecycle
    /// lock held EXCLUSIVE.
    ///
    /// `Raft::shutdown()` joins the core and the ticker, but NOT the
    /// state-machine worker's detached `build_snapshot` tasks (vendored openraft
    /// `core/sm/worker.rs` spawns them and never joins them), an `apply` parked
    /// on a durability barrier, or an `install_snapshot` parked on
    /// deserialization / the adoption permit. Every one of those holds the
    /// engine's single lifecycle lock SHARED for its whole run (see
    /// [`DeepthiHandle::lifecycle_enter`]), so retirement is just:
    ///
    /// 1. Shut the Raft core down (no new state-machine work is dispatched).
    /// 2. Take the engine's lifecycle lock EXCLUSIVE (bounded by
    ///    [`RETIRE_DRAIN_BOUND`]). Acquiring it retires this member's epoch and
    ///    waits until no shared holder is in flight; any operation that starts
    ///    later is refused before it touches the engine or the snapshot dir.
    /// 3. For a VOLATILE member (no durable log dir), remove its temp snapshot
    ///    dir — nothing can still be writing into it. A DURABLE snapshot dir is
    ///    a recovery point and is never touched.
    ///
    /// The returned guard must be held by the caller through the rebuild's
    /// engine resolution (health probe, durable reconstruction, journal swap)
    /// so deployment fan-out and any other shared holder cannot interleave with
    /// it; drop it BEFORE constructing the successor member (whose construction
    /// may dispatch applies that enter the lock shared).
    ///
    /// Fails closed (`Err`) when a shared holder is still in flight past the
    /// bound: the caller must NOT rebuild over it — the supervisor retries.
    pub async fn retire(&self) -> std::io::Result<LifecycleExclusive> {
        self.retire_within(RETIRE_DRAIN_BOUND).await
    }

    /// [`retire`](Self::retire) with an explicit drain bound.
    pub async fn retire_within(
        &self,
        bound: std::time::Duration,
    ) -> std::io::Result<LifecycleExclusive> {
        self.orphan_stop.stop();
        self.raft.shutdown().await.ok();
        let Ok(exclusive) = tokio::time::timeout(bound, self.sm_engine.lifecycle_exclusive()).await
        else {
            if self.sm_volatile_snap {
                tracing::warn!(
                    partition = self.partition_id,
                    dir = ?self.sm_snapshot_dir,
                    "raft: retiring a member with state-machine work still in flight past the \
                     drain bound; leaving its volatile snapshot dir for the next boot's \
                     orphan sweep (#1473)"
                );
            }
            return Err(std::io::Error::other(format!(
                "raft: partition {} still has state-machine work (apply / snapshot build / \
                 install) holding the engine lifecycle lock {}ms after retirement; refusing \
                 to rebuild over it yet (#1473)",
                self.partition_id,
                bound.as_millis(),
            )));
        };
        if self.sm_volatile_snap {
            let _ = std::fs::remove_dir_all(&self.sm_snapshot_dir);
        }
        Ok(exclusive)
    }

    /// The engine actor this member's state machine drives (#1473).
    pub fn sm_engine(&self) -> &DeepthiHandle {
        &self.sm_engine
    }

    /// Whether this member's lifecycle epoch has been retired.
    pub fn is_retired(&self) -> bool {
        self.sm_engine.lifecycle_epoch() != self.sm_epoch
    }

    /// Test-only: this member's snapshot directory (for the volatile-reclaim
    /// assertions).
    #[cfg(test)]
    pub(crate) fn snapshot_dir(&self) -> &Path {
        &self.sm_snapshot_dir
    }

    /// Test-only: whether this member's snapshot dir is volatile (temp-anchored).
    #[cfg(test)]
    pub(crate) fn has_volatile_snapshot_dir(&self) -> bool {
        self.sm_volatile_snap
    }

    /// This partition's live (non-purged) Raft log byte footprint. `0` for a
    /// volatile (in-memory-log) partition. Read by the compaction governor.
    pub fn log_bytes(&self) -> i64 {
        self.log_bytes.load(Ordering::Relaxed)
    }

    /// Whether this group's committed membership is a JOINT config (more than one
    /// voter set) — the transient two-config state openraft passes through during
    /// `change_membership`. A hand-off that fails while joint means the transfer
    /// may be half-applied (needs a quorum of BOTH sets), so the requester must not
    /// fall back to forming a competing group. Read from the metrics watch.
    pub fn in_joint_config(&self) -> bool {
        let metrics = self.raft.metrics();
        let m = metrics.borrow();
        m.membership_config.membership().get_joint_config().len() > 1
    }

    /// Snapshots this member at its current applied index and purges its log up
    /// to that snapshot, waiting (bounded by `timeout_ms`) for both. Afterwards
    /// a replica that lacks any entry at or below the returned index can only
    /// catch up by installing the snapshot, never by AppendEntries replay
    /// (#2241: a legacy partition-0 log lacks pre-#2229 deployments, so
    /// replaying it would rebuild a replica without them).
    pub async fn compact_to_applied(&self, timeout_ms: u64) -> Result<u64, String> {
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(timeout_ms);
        // A restarted durable member re-applies its persisted log asynchronously
        // after `bootstrap_member`, so `last_applied` may still trail it (even be
        // 0). Wait for it to cover the whole local log: snapshotting early would
        // leave a replayable legacy prefix behind while the caller stamps the
        // member as compacted (fail-open). The metrics watch is only populated
        // once the core has loaded its log state; a round-trip through the core
        // (which flushes metrics at the top of every loop, after startup)
        // guarantees the committed index read below reflects the persisted log.
        //
        // The target is the COMMITTED index, not `last_log_index`: a durable
        // multi-voter log can retain an uncommitted suffix that startup replay
        // never applies, and with this member's outbound RPCs held it cannot
        // commit, so waiting for `last_log_index` would time out and retire the
        // owner on every boot. Entries past the snapshot are applied on top of
        // it, so a replica that installs the snapshot never replays the legacy
        // prefix that lacked deployments.
        let committed = self
            .raft
            .with_raft_state(|st| st.committed.map(|l| l.index).unwrap_or(0))
            .await
            .map_err(|e| format!("read raft state: {e}"))?;
        let mut applied = self.compaction_indices().0;
        loop {
            if applied >= committed {
                break;
            }
            if std::time::Instant::now() >= deadline {
                return Err(format!(
                    "applied index {applied} did not reach the committed index {committed} in \
                     time"
                ));
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            applied = self.compaction_indices().0;
        }
        if applied == 0 {
            return Ok(0);
        }
        // Wait for a FRESH build to be published, not merely for the snapshot
        // index to reach `applied`: an existing snapshot can already sit at
        // `applied` yet lack state that never advanced the Raft index (legacy
        // pre-#2229 deployments), and `trigger().snapshot()` only queues the
        // build. Purging before the new capture is current would let a
        // replica install the stale one.
        let builds_before = self.published_builds.load(Ordering::SeqCst);
        self.raft
            .trigger()
            .snapshot()
            .await
            .map_err(|e| format!("trigger snapshot: {e}"))?;
        while self.published_builds.load(Ordering::SeqCst) <= builds_before
            || self.compaction_indices().1 < applied
        {
            if std::time::Instant::now() >= deadline {
                return Err(format!(
                    "a fresh snapshot at index {applied} was not published in time"
                ));
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        self.raft
            .trigger()
            .purge_log(applied)
            .await
            .map_err(|e| format!("purge log: {e}"))?;
        loop {
            let purged = self.raft.metrics().borrow().purged.map(|l| l.index);
            if purged.is_some_and(|p| p >= applied) {
                return Ok(applied);
            }
            if std::time::Instant::now() >= deadline {
                return Err(format!("log purge did not reach index {applied} in time"));
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    /// Applied-log index and the index the last local snapshot covers, for the
    /// compaction governor. `unsnapshotted = last_applied − snapshot` is the log
    /// tail a snapshot would compact away.
    fn compaction_indices(&self) -> (u64, u64) {
        let metrics = self.raft.metrics();
        let m = metrics.borrow();
        let last_applied = m.last_applied.map(|l| l.index).unwrap_or(0);
        let snapshot = m.snapshot.map(|l| l.index).unwrap_or(0);
        (last_applied, snapshot)
    }
}

/// Log marker a node writes when its FIRST Raft partition is registered
/// ([`RaftRegistry::insert`] on an empty registry). The mixed-binary upgrade
/// harness (#2116) orders it against [`FIRST_TICK_LOG`] in a restarted
/// node's boot log, to prove the node ticked while its registry was empty.
pub const FIRST_REGISTRATION_LOG: &str = "raft registry: first partition registered";

/// Log marker a node's clock-tick loop writes on its FIRST tick, followed by
/// `path=<Raft|Local> registry_empty=<bool>` (#2116): the restarted-node check
/// asserts a Raft node's mid-bootstrap tick took the Raft path (#2054).
pub const FIRST_TICK_LOG: &str = "clock tick: first tick";

/// Test-only env gate (#2116): when set to `1`, [`hold_until_first_tick`]
/// blocks startup Raft bootstrap until the clock-tick loop has completed its
/// first tick ([`mark_first_tick`]), so the mixed-binary harness exercises the
/// empty-registry tick window deterministically instead of by scheduling luck.
pub const HOLD_REGISTRATION_ENV: &str = "NANOBPMN_TEST_HOLD_REGISTRATION_UNTIL_FIRST_TICK";

static FIRST_TICK_DONE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
static FIRST_TICK_NOTIFY: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// Records that the clock-tick loop finished its first tick, releasing any
/// [`hold_until_first_tick`] waiter.
pub fn mark_first_tick() {
    FIRST_TICK_DONE.store(true, std::sync::atomic::Ordering::SeqCst);
    FIRST_TICK_NOTIFY.notify_waiters();
}

/// Waits for [`mark_first_tick`] iff [`HOLD_REGISTRATION_ENV`] is `1`; a
/// no-op otherwise (production never sets it).
pub async fn hold_until_first_tick() {
    if std::env::var(HOLD_REGISTRATION_ENV).as_deref() != Ok("1") {
        return;
    }
    tracing::info!("{HOLD_REGISTRATION_ENV}=1: holding Raft bootstrap until the first clock tick");
    loop {
        // Register interest before checking the flag so a concurrent
        // `notify_waiters` cannot be missed.
        let notified = FIRST_TICK_NOTIFY.notified();
        if FIRST_TICK_DONE.load(std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        notified.await;
    }
}

/// The set of Raft groups this node hosts, keyed by partition id. A node hosts a
/// group for every partition it is a replica of; the falcon handler looks
/// up the target partition here to feed it an inbound RPC, and the write path
/// looks up the partition to propose through its leader. Empty by default — only
/// populated when per-partition Raft is enabled — so the non-Raft path is
/// untouched.
#[derive(Default)]
pub struct RaftRegistry {
    partitions: Mutex<BTreeMap<u64, Arc<RaftPartition>>>,
}

impl RaftRegistry {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Hosts `part`, keyed by its partition id.
    pub fn insert(&self, part: Arc<RaftPartition>) {
        let mut partitions = self.partitions.lock().unwrap_or_else(|e| e.into_inner());
        if partitions.is_empty() {
            tracing::info!("{FIRST_REGISTRATION_LOG} partition={}", part.partition_id);
        }
        partitions.insert(part.partition_id, part);
    }

    /// The hosted group for `partition`, if this node replicates it.
    pub fn get(&self, partition: u64) -> Option<Arc<RaftPartition>> {
        self.partitions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&partition)
            .cloned()
    }

    /// Whether this node hosts no Raft groups (the non-Raft default).
    pub fn is_empty(&self) -> bool {
        self.partitions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty()
    }

    /// A snapshot of every hosted partition, ordered by partition id. Used by the
    /// `/debug/raft` diagnostic endpoint to dump per-partition replication indices.
    pub fn all(&self) -> Vec<Arc<RaftPartition>> {
        let mut parts: Vec<Arc<RaftPartition>> = self
            .partitions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .cloned()
            .collect();
        parts.sort_by_key(|p| p.partition_id);
        parts
    }
}

/// Spawns the per-node **compaction governor**: a periodic task that compacts each
/// hosted partition's Raft log beyond what the entry-count `LogsSinceLast` policy
/// achieves, so committed memory stays bounded under large payloads *and* is
/// reclaimed at idle.
///
/// The entry-count snapshot cadence is blind to payload size and only fires while
/// entries are being applied. Under large variable payloads (~1 MB batched
/// entries) that leaves two gaps this governor closes:
///
/// - **Byte cadence:** when a partition's live log exceeds
///   [`snapshot_bytes_threshold`], trigger a snapshot now rather than waiting for
///   `LogsSinceLast` entries — bounding the committed log (hence RSS) by *bytes*.
/// - **Quiescence compaction:** when a partition stops applying (its
///   `last_applied` is unchanged across a tick) but still has an un-snapshotted
///   log tail, trigger a snapshot so an idle node truncates its payload-bearing
///   log instead of pinning it until the next write.
///
/// Triggering is idempotent (openraft coalesces a redundant request) and runs on
/// every member — leader *and* follower — because each compacts its own local log.
/// After the snapshot, openraft purges below `max_in_snapshot_log_to_keep`. A `0`
/// tick interval (`NANOBPMN_RAFT_COMPACT_TICK_MS=0`) disables the governor.
/// Pure decision for the compaction governor: given a partition's applied/snapshot
/// indices, its live log bytes, the byte threshold, and the `last_applied` observed
/// on the previous tick, decide whether to trigger a snapshot now.
///
/// Triggers when there is an un-snapshotted log tail AND either the log has grown
/// past `byte_threshold` (byte cadence) or the partition applied nothing since the
/// previous tick (quiescence). Returns `false` when the log is already fully
/// snapshotted, so an idle-and-already-compacted partition is never re-triggered.
fn should_compact(
    last_applied: u64,
    snapshot: u64,
    log_bytes: i64,
    byte_threshold: i64,
    prev_applied: Option<u64>,
) -> bool {
    if last_applied.saturating_sub(snapshot) == 0 {
        return false;
    }
    let over_bytes = byte_threshold > 0 && log_bytes >= byte_threshold;
    let quiescent = prev_applied == Some(last_applied);
    over_bytes || quiescent
}

pub fn spawn_compaction_governor(registry: Arc<RaftRegistry>) {
    let tick_ms = compaction_tick_ms();
    if tick_ms == 0 {
        return;
    }
    let byte_threshold = snapshot_bytes_threshold();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_millis(tick_ms));
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // Per-partition `last_applied` observed on the previous tick, to detect
        // quiescence (a partition that applied nothing since last tick).
        let mut prev_applied: BTreeMap<u64, u64> = BTreeMap::new();
        loop {
            interval.tick().await;
            for part in registry.all() {
                let pid = part.partition_id;
                let (last_applied, snapshot) = part.compaction_indices();
                let was = prev_applied.insert(pid, last_applied);
                if should_compact(
                    last_applied,
                    snapshot,
                    part.log_bytes(),
                    byte_threshold,
                    was,
                ) {
                    // Best-effort: a redundant or in-flight trigger is a no-op, and
                    // a transient error (e.g. mid-election) is retried next tick.
                    let _ = part.raft.trigger().snapshot().await;
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    /// #3133: identity replication across failover and snapshot recovery.
    mod identity_replication;

    use nanobpmn_engine_core::ProcessBuilder;

    use super::*;

    /// #2387 review: every STAGED install batch (Begin/Continue/Commit) gets
    /// its own Raft entry, so a `Commit`'s re-emitted unit never shares an
    /// atomic frame with co-batched commands; `Publish` and other commands
    /// still coalesce.
    #[test]
    fn staged_install_batches_are_proposed_alone() {
        use nanobpmn_engine_core::InstallStage as S;
        let install = |stage| {
            ReplicatedCommand::new(
                Command::InstallDeployment {
                    events: Vec::new(),
                    stage,
                    fragment: None,
                },
                0,
            )
        };
        for stage in [
            S::Begin { unit: 1 },
            S::Continue { unit: 1, seq: 1 },
            S::Commit { unit: 1, seq: 2 },
        ] {
            assert!(needs_own_entry(&install(stage)), "{stage:?}");
        }
        assert!(!needs_own_entry(&install(S::Publish)));
        // #2584 review: byte-budgeted fan-out chunks never share a frame.
        assert!(needs_own_entry(&ReplicatedCommand::new(
            Command::BroadcastSignal {
                signal_name: "s".into(),
                variables: Default::default(),
                signal_key: None,
            },
            0,
        )));
        assert!(needs_own_entry(&ReplicatedCommand::new(
            Command::ContinueFanout { key: 1 },
            0,
        )));
        assert!(!needs_own_entry(&ReplicatedCommand::new(
            Command::CancelInstance {
                instance_key: 1,
                terminate_suspended: false,
            },
            0,
        )));
    }

    /// #3428: a pause coalesced with later commands would be exported as one
    /// batch under the last phase only, so every `SetExportingPhase` is
    /// proposed alone — for every phase.
    #[test]
    fn exporting_phase_changes_are_proposed_alone() {
        use nanobpmn_engine_core::ExportingPhase as P;
        for phase in [P::Exporting, P::Paused, P::SoftPaused] {
            assert!(
                needs_own_entry(&ReplicatedCommand::new(
                    Command::SetExportingPhase { phase, revision: 0 },
                    0,
                )),
                "{phase:?}"
            );
        }
    }

    /// #2302 review: a command over the cap-derived limit is rejected to its
    /// caller instead of being appended into an entry no follower can decode;
    /// one within the limit is admitted.
    /// #4020: a client command that outlived its queue deadline is never
    /// proposed: it gets the retryable `Overloaded` rejection, and its lane's
    /// depth and observed wait are kept current for the admission gate.
    #[test]
    fn admit_submission_sheds_a_client_command_past_its_queue_deadline() {
        let cmd = ReplicatedCommand::new(
            Command::CancelInstance {
                instance_key: 1,
                terminate_suspended: false,
            },
            0,
        );
        let lane = Arc::new(LaneStats::default());
        lane.depth.store(2, Ordering::Relaxed);
        let queued = std::time::Instant::now() - std::time::Duration::from_millis(50);
        let (tx, mut rx) = tokio::sync::oneshot::channel();
        let mut subs = Vec::new();
        let stale = Submission {
            item: cmd.clone(),
            resp: tx,
            queued,
            deadline: Some(queued + std::time::Duration::from_millis(10)),
            lane: Some(Arc::clone(&lane)),
        };
        assert_eq!(admit_submission(stale, u64::MAX, &mut subs), 0);
        assert!(subs.is_empty(), "a shed command is never proposed");
        assert!(matches!(rx.try_recv(), Ok(Err(ProposeError::Overloaded))));
        assert_eq!(lane.depth.load(Ordering::Relaxed), 1);
        assert!(lane.last_wait_ms.load(Ordering::Relaxed) >= 50);
        // Engine-generated work (no deadline) is never shed, however old.
        let (tx, _rx) = tokio::sync::oneshot::channel();
        let old = Submission {
            item: cmd,
            resp: tx,
            queued,
            deadline: None,
            lane: Some(Arc::clone(&lane)),
        };
        assert!(admit_submission(old, u64::MAX, &mut subs) > 0);
        assert_eq!(subs.len(), 1);
        assert_eq!(lane.depth.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn admit_submission_rejects_commands_over_the_limit() {
        let cmd = ReplicatedCommand::new(
            Command::CancelInstance {
                instance_key: 1,
                terminate_suspended: false,
            },
            0,
        );
        let size = submission_bytes(&cmd);
        let mut subs = Vec::new();
        let (tx, mut rx) = tokio::sync::oneshot::channel();
        let added = admit_submission(Submission::new(cmd.clone(), tx), size - 1, &mut subs);
        assert_eq!(added, 0);
        assert!(subs.is_empty());
        assert!(matches!(rx.try_recv(), Ok(Err(ProposeError::Other(_)))));
        let (tx, _rx) = tokio::sync::oneshot::channel();
        assert_eq!(
            admit_submission(Submission::new(cmd, tx), size, &mut subs),
            size
        );
        assert_eq!(subs.len(), 1);
    }

    /// #2815: the deploy preflight refuses exactly what admission would reject.
    #[test]
    fn oversized_replicated_command_matches_admission() {
        let command = Command::DeployBundle(nanobpmn_engine_core::DeploymentBundle::default());
        let need = submission_bytes(&ReplicatedCommand::new(command.clone(), u64::MAX));
        assert_eq!(oversized_replicated_command(&command, None, need), None);
        assert_eq!(
            oversized_replicated_command(&command, None, need - 1),
            Some(need)
        );
        let (tx, mut rx) = tokio::sync::oneshot::channel();
        let mut subs = Vec::new();
        let item = ReplicatedCommand::new(command, u64::MAX);
        assert_eq!(
            admit_submission(Submission::new(item, tx), need - 1, &mut subs),
            0
        );
        assert!(matches!(rx.try_recv(), Ok(Err(ProposeError::Other(_)))));
    }

    /// #2815 review: the preflight sizes the AUTHENTICATED caller the propose
    /// replicates, so an attributed command admission would reject (its caller
    /// pushes it over the limit) is refused by the preflight too.
    #[test]
    fn oversized_replicated_command_counts_the_caller_like_admission() {
        let command = Command::DeployBundle(nanobpmn_engine_core::DeploymentBundle::default());
        let caller = nanobpmn_engine_core::CallerClaims::user("alice");
        let bare = submission_bytes(&ReplicatedCommand::new(command.clone(), u64::MAX));
        let mut item = ReplicatedCommand::new(command.clone(), u64::MAX);
        item.caller = Some(caller.clone());
        let need = submission_bytes(&item);
        assert!(need > bare, "the caller is replicated, so it is sized");
        // A limit the unattributed command fits but the attributed one does not.
        let limit = need - 1;
        assert_eq!(oversized_replicated_command(&command, None, limit), None);
        assert_eq!(
            oversized_replicated_command(&command, Some(caller), limit),
            Some(need)
        );
        let (tx, mut rx) = tokio::sync::oneshot::channel();
        let mut subs = Vec::new();
        assert_eq!(
            admit_submission(Submission::new(item, tx), limit, &mut subs),
            0
        );
        assert!(matches!(rx.try_recv(), Ok(Err(ProposeError::Other(_)))));
    }

    /// #2302 adversarial review: admission measures the exact serialized size,
    /// so commands whose `approx_bytes` undercounts the wire — a deploy (counted
    /// as a flat base) and control-character strings (escaped 6x) — are
    /// rejected under a limit their estimate would pass.
    #[test]
    fn admit_submission_uses_exact_serialized_size() {
        let big_deploy = ReplicatedCommand::new(
            Command::DeployProcess(
                ProcessBuilder::new("p".repeat(100_000))
                    .start_event("s")
                    .end_event("e")
                    .connect("s", "e")
                    .build()
                    .unwrap(),
            ),
            0,
        );
        let escaped = ReplicatedCommand::new(
            Command::DeployProcess(
                ProcessBuilder::new("\u{1}".repeat(10_000))
                    .start_event("s")
                    .end_event("e")
                    .connect("s", "e")
                    .build()
                    .unwrap(),
            ),
            0,
        );
        for cmd in [big_deploy, escaped] {
            let exact = serialized_len(&cmd);
            assert!(exact > cmd.approx_bytes() * 2, "estimate undercounts");
            assert_eq!(submission_bytes(&cmd), exact);
            let mut subs = Vec::new();
            let (tx, mut rx) = tokio::sync::oneshot::channel();
            let limit = exact - 1;
            assert_eq!(
                admit_submission(Submission::new(cmd, tx), limit, &mut subs),
                0
            );
            assert!(subs.is_empty());
            assert!(matches!(rx.try_recv(), Ok(Err(ProposeError::Other(_)))));
        }
    }

    fn deploy_command() -> Command {
        let proc = ProcessBuilder::new("p")
            .start_event("s")
            .end_event("e")
            .connect("s", "e")
            .build()
            .expect("valid process");
        Command::DeployProcess(proc)
    }

    /// #1556: a retained pre-#1556 Raft entry carried `operation_reference`
    /// NESTED in the command body. Every such historical variant must promote
    /// it to the envelope field on decode (else re-applying the entry after
    /// upgrade silently loses the reference), the outer field wins when both
    /// are present, and the round trip uses the current (outer) form.
    #[test]
    fn legacy_nested_operation_reference_is_promoted_on_decode() {
        let legacy = [
            r#"{"UpdateJobRetries":{"job_key":7,"retries":3,"operation_reference":11}}"#,
            r#"{"UpdateJobTimeout":{"job_key":7,"timeout":5,"operation_reference":11}}"#,
            r#"{"UpdateJob":{"job_key":7,"retries":2,"operation_reference":11}}"#,
            r#"{"ResolveIncident":{"incident_key":7,"operation_reference":11}}"#,
        ];
        for command in legacy {
            let line = format!(r#"{{"command":{command},"now":1}}"#);
            let decoded: ReplicatedCommand = serde_json::from_str(&line).expect(&line);
            assert_eq!(decoded.operation_reference, Some(11), "{line}");
            let reencoded = serde_json::to_string(&decoded).unwrap();
            let again: ReplicatedCommand = serde_json::from_str(&reencoded).unwrap();
            assert_eq!(again.operation_reference, Some(11), "{reencoded}");
            assert!(
                !serde_json::to_string(&again.command)
                    .unwrap()
                    .contains("operation_reference")
            );

            let line = format!(r#"{{"command":{command},"now":1,"operation_reference":22}}"#);
            let decoded: ReplicatedCommand = serde_json::from_str(&line).unwrap();
            assert_eq!(decoded.operation_reference, Some(22), "outer wins: {line}");
        }
        let plain: ReplicatedCommand =
            serde_json::from_str(r#"{"command":{"ResolveIncident":{"incident_key":7}},"now":1}"#)
                .unwrap();
        assert_eq!(plain.operation_reference, None);
        assert!(plain.terminal_deadlines.is_empty());
    }

    /// #2284: a reconciliation set larger than the replicated command limit
    /// is split into ordered install batches that EACH pass admission, so a
    /// deployment missed during fan-out can always be repaired.
    fn flatten_batches(batches: &[InstallBatch]) -> Vec<nanobpmn_engine_core::Event> {
        batches
            .iter()
            .flat_map(|b| b.events.iter().cloned())
            .collect()
    }

    fn batch_bytes(batch: &InstallBatch) -> u64 {
        submission_bytes(&ReplicatedCommand::new(batch.command(), u64::MAX))
    }

    /// #2387: applies `batches` in order to a fresh partition and checks that
    /// the definitions in `unit` become visible all at once — none of them
    /// after any earlier batch, all of them after the batch that commits —
    /// and that the staged run is `Begin`, `Continue`…, `Commit`.
    fn assert_staged_unit_publishes_atomically(
        batches: &[InstallBatch],
        unit: &[nanobpmn_engine_core::Event],
    ) {
        use nanobpmn_engine_core::{Event as E, InstallStage as S};
        let keys: Vec<u64> = unit
            .iter()
            .filter_map(|e| match e {
                E::ProcessDeployed {
                    process_definition_key,
                    ..
                } => Some(*process_definition_key),
                _ => None,
            })
            .collect();
        assert!(!keys.is_empty());
        let stages: Vec<S> = batches.iter().map(|b| b.stage).collect();
        let begin = stages
            .iter()
            .position(|s| matches!(s, S::Begin { .. }))
            .expect("an over-limit unit is staged");
        let commit = stages
            .iter()
            .position(|s| matches!(s, S::Commit { .. }))
            .expect("a staged unit commits");
        assert!(begin < commit, "{stages:?}");
        assert!(
            stages[begin + 1..commit]
                .iter()
                .all(|s| matches!(s, S::Continue { .. }))
        );
        // Every batch of the unit carries one non-zero unit id (#2387).
        let unit_id = stages[begin].unit();
        assert_ne!(unit_id, 0);
        assert!(stages[begin..=commit].iter().all(|s| s.unit() == unit_id));
        // ...and its consecutive position, so the partition accepts only the
        // unit's next batch (a delayed or duplicated proposal is refused).
        for (pos, stage) in stages[begin..=commit].iter().enumerate() {
            assert_eq!(stage.seq(), pos as u64, "{stages:?}");
        }
        let mut engine = nanobpmn_engine_core::Engine::with_partition(1);
        for (i, batch) in batches.iter().enumerate() {
            engine
                .apply_command(batch.command())
                .expect("an install is never rejected");
            let visible = keys
                .iter()
                .filter(|k| engine.state().process_versions.contains_key(k))
                .count();
            if i < commit {
                assert_eq!(visible, 0, "batch {i} published part of the staged unit");
            } else {
                assert_eq!(visible, keys.len(), "the commit publishes the whole unit");
            }
        }
    }

    /// #2420 near-limit regression: a legacy (already committed) deployment
    /// whose records each fit a `Publish` batch but not the wider staged
    /// envelope could not be staged at all — the staged batch carrying the
    /// record alone was over the limit, so admission refused it and the
    /// reconciler could never install the deployment. With fragmentation
    /// every batch is admitted, for every limit from the record's `Publish`
    /// bound up past its staged bound (the defect class: any record in the
    /// gap), and the unit still publishes whole, only on its marker.
    #[test]
    fn a_near_limit_record_is_fragmented_across_admitted_staged_batches() {
        use nanobpmn_engine_core::{Event as E, InstallStage as S};
        let process = |pdk: u64, id: &str| E::ProcessDeployed {
            deployment_key: 7,
            process_definition_key: pdk,
            version: 1,
            process: ProcessBuilder::new(format!("{id}\"\\{}", "x".repeat(4_000)))
                .start_event("s")
                .end_event("e")
                .connect("s", "e")
                .build()
                .unwrap(),
        };
        let legacy = vec![process(71, "near-a"), process(72, "near-b")];
        let need = |stage: S| {
            submission_bytes(&ReplicatedCommand::new(
                Command::InstallDeployment {
                    events: legacy[..1].to_vec(),
                    stage,
                    fragment: None,
                },
                u64::MAX,
            ))
        };
        let publish_need = need(S::Publish);
        let staged_need = need(S::MarkedContinue {
            unit: u64::MAX,
            seq: u64::MAX,
        });
        assert!(staged_need > publish_need);
        let admits = |batch: &InstallBatch, limit: u64| {
            let (tx, _rx) = tokio::sync::oneshot::channel();
            let item = ReplicatedCommand::new(batch.command(), u64::MAX);
            admit_submission(Submission::new(item, tx), limit, &mut Vec::new()) > 0
        };
        // Without fragmentation the record cannot be staged in the gap: the
        // defect this fixes.
        let stuck = chunk_install_deployment_for(legacy.clone(), publish_need, true, true, false);
        assert!(stuck.iter().any(|b| !admits(b, publish_need)));
        for limit in [
            publish_need,
            publish_need + 1,
            staged_need - 1,
            staged_need + 40,
        ] {
            let batches = chunk_install_deployment_for(legacy.clone(), limit, true, true, true);
            assert!(
                batches.iter().all(|b| admits(b, limit)),
                "limit {limit}: every batch is admitted"
            );
            assert!(batches.iter().all(|b| b.stage.is_marked()));
            // Wherever the unfragmented cut would be refused, the record is
            // fragmented instead (the chunker sizes the staged envelope
            // conservatively, so it may also split just below the edge).
            let unfragmented =
                chunk_install_deployment_for(legacy.clone(), limit, true, true, false);
            if unfragmented.iter().any(|b| !admits(b, limit)) {
                assert!(
                    batches.iter().any(|b| b.fragment.is_some()),
                    "limit {limit}: the near-limit record is fragmented"
                );
            }
            for batch in &batches {
                let item = ReplicatedCommand::new(batch.command(), 1);
                let want = if batch.fragment.is_some() {
                    ENTRY_VERSION_FRAGMENT_INSTALL
                } else {
                    ENTRY_VERSION_MARKED_INSTALL
                };
                assert_eq!(item.entry_version, want);
                let wire = serde_json::to_string(&item).unwrap();
                let decoded: ReplicatedCommand = serde_json::from_str(&wire).unwrap();
                assert_eq!(decoded.command, batch.command());
            }
            // Applied in order, nothing is visible before the marker, and
            // the marker publishes exactly the legacy deployment.
            let mut engine = nanobpmn_engine_core::Engine::with_partition(1);
            let last = batches.len() - 1;
            for (i, batch) in batches.iter().enumerate() {
                let out = engine.apply_command(batch.command()).unwrap();
                assert!(!out.is_empty(), "limit {limit}: batch {i} was refused");
                let visible = [71u64, 72]
                    .iter()
                    .filter(|k| engine.state().process_versions.contains_key(k))
                    .count();
                assert_eq!(visible, if i == last { 2 } else { 0 }, "batch {i}");
            }
            let mut whole = nanobpmn_engine_core::Engine::with_partition(1);
            whole
                .apply_command(Command::InstallDeployment {
                    events: legacy.clone(),
                    stage: S::Publish,
                    fragment: None,
                })
                .unwrap();
            assert_eq!(engine.state().processes, whole.state().processes);
        }
        // Below the marker boundary fragments are never proposed.
        for (staging, marker) in [(false, true), (true, false)] {
            let batches =
                chunk_install_deployment_for(legacy.clone(), publish_need, staging, marker, true);
            assert!(batches.iter().all(|b| b.fragment.is_none()));
        }
    }

    #[test]
    fn install_deployment_batches_each_fit_the_admission_limit() {
        let def = |id: &str, pad: usize| nanobpmn_engine_core::Event::ProcessDeployed {
            // One deployment per record, so the set CAN be split (#2284
            // round 8: a single deployment never is, unless it alone is
            // oversized).
            deployment_key: id.trim_start_matches('p').parse::<u64>().unwrap() + 1,
            process_definition_key: 2,
            version: 1,
            process: ProcessBuilder::new(format!("{id}{}", "x".repeat(pad)))
                .start_event("s")
                .end_event("e")
                .connect("s", "e")
                .build()
                .unwrap(),
        };
        let events: Vec<_> = (0..6).map(|i| def(&format!("p{i}"), 4_000)).collect();
        let whole = ReplicatedCommand::new(
            Command::InstallDeployment {
                events: events.clone(),
                stage: Default::default(),
                fragment: None,
            },
            0,
        );
        let limit = submission_bytes(&whole) / 3;
        let batches = chunk_install_deployment(events.clone(), limit);
        assert!(batches.len() >= 3, "{} batches", batches.len());
        for batch in &batches {
            let item = ReplicatedCommand::new(batch.command(), u64::MAX);
            let mut subs = Vec::new();
            let (tx, _rx) = tokio::sync::oneshot::channel();
            assert!(
                admit_submission(Submission::new(item, tx), limit, &mut subs) > 0,
                "every batch passes admission"
            );
        }
        // Order is preserved exactly.
        assert_eq!(flatten_batches(&batches), events);
        // Under a generous limit it stays one batch; empty input yields none.
        assert_eq!(chunk_install_deployment(events.clone(), u64::MAX).len(), 1);
        assert!(chunk_install_deployment(Vec::new(), limit).is_empty());
    }

    /// #2284 round 8 / 13: records of one deployment, interleaved with
    /// another's in the seed, are never published AHEAD of what the seed
    /// placed before them: a too-large interleaved unit is cut in seed order,
    /// and since the seed emits every form / DRG before any process, a
    /// process never lands before its own deployment's records.
    #[test]
    fn install_batches_never_publish_a_process_before_its_deployment() {
        use nanobpmn_engine_core::Event as E;
        let process = |dk: u64, id: &str| E::ProcessDeployed {
            deployment_key: dk,
            process_definition_key: dk * 10,
            version: 1,
            process: ProcessBuilder::new(format!("{id}{}", "x".repeat(3_000)))
                .start_event("s")
                .end_event("e")
                .connect("s", "e")
                .build()
                .unwrap(),
        };
        let form = |dk: u64| E::FormDeployed {
            deployment_key: dk,
            form_key: dk * 10 + 1,
            version: 1,
            form_id: format!("f{dk}"),
            resource_name: "f.form".to_string(),
            schema: "y".repeat(3_000),
            version_tag: None,
        };
        let drg = |k: u64| E::DecisionRequirementsDeployed {
            deployment_key: 0,
            decision_requirements_key: k,
            version: 1,
            drg: nanobpmn_engine_core::dmn::DecisionRequirementsGraph {
                id: format!("drg{k}"),
                name: "z".repeat(3_000),
                namespace: String::new(),
                decisions: Vec::new(),
                xml: String::new(),
            },
        };
        let decision = |k: u64| E::DecisionDeployed {
            deployment_key: 0,
            decision_requirements_key: k,
            decision_key: k + 1,
            decision_id: format!("d{k}"),
            decision_name: "d".to_string(),
            version: 1,
        };
        // Reconciler shape: DRGs (+decisions) and forms, then every process.
        let events = vec![
            drg(100),
            decision(100),
            form(1),
            form(2),
            process(1, "a"),
            process(2, "b"),
        ];
        let one = |evs: Vec<E>| {
            submission_bytes(&ReplicatedCommand::new(
                Command::InstallDeployment {
                    events: evs,
                    stage: Default::default(),
                    fragment: None,
                },
                u64::MAX,
            ))
        };
        // Room for roughly one deployment per batch.
        let limit = one(vec![process(1, "a"), form(1)]) + 2_000;
        let batches = chunk_install_deployment(events.clone(), limit);
        assert!(batches.len() >= 2, "{} batches", batches.len());
        let flat: Vec<E> = flatten_batches(&batches);
        assert_eq!(flat, events, "seed order must be preserved");
        let batch_of = |pred: &dyn Fn(&E) -> bool| {
            batches
                .iter()
                .position(|b| b.events.iter().any(pred))
                .unwrap()
        };
        for dk in [1u64, 2] {
            let p = batch_of(
                &|e| matches!(e, E::ProcessDeployed { deployment_key, .. } if *deployment_key == dk),
            );
            let f = batch_of(
                &|e| matches!(e, E::FormDeployed { deployment_key, .. } if *deployment_key == dk),
            );
            assert!(
                f <= p,
                "deployment {dk}'s process published before its form"
            );
        }
        let d = batch_of(&|e| matches!(e, E::DecisionRequirementsDeployed { .. }));
        let c = batch_of(&|e| matches!(e, E::DecisionDeployed { .. }));
        assert!(d <= c, "a DRG lands no later than its decisions");
        // Nothing lost or duplicated, and every batch passes admission.
        assert_eq!(
            batches.iter().map(|b| b.events.len()).sum::<usize>(),
            events.len()
        );
        for batch in &batches {
            assert!(batch_bytes(batch) <= limit);
        }
    }

    /// #2827 review: a reconcile batch holding the enforcement policy is
    /// stamped with its cluster version, so chunk sizing must budget that
    /// stamp. Swept across the boundary, every batch the chunker cuts from a
    /// `Synced` + policy seed passes Raft admission at the same limit.
    #[test]
    fn chunk_install_deployment_budgets_the_enforcement_policy_stamp() {
        use nanobpmn_engine_core::identity::{
            IdentityRecord, IdentityState, authz::AuthorizationPolicy,
        };
        let policy = AuthorizationPolicy {
            authorizations_enabled: true,
            multi_tenancy_checks_enabled: true,
        };
        let state = IdentityState {
            enforcement: policy,
            ..Default::default()
        };
        let seed: Vec<Event> = state
            .sync_records()
            .into_iter()
            .map(|record| Event::IdentityChanged {
                record,
                revision: 0,
            })
            .collect();
        assert!(matches!(
            seed.last(),
            Some(Event::IdentityChanged {
                revision: 0,
                record: IdentityRecord::EnforcementPolicySet(_),
                ..
            })
        ));
        let admits = |batch: &InstallBatch, limit: u64| {
            let (tx, _rx) = tokio::sync::oneshot::channel();
            let item = ReplicatedCommand::new(batch.command(), u64::MAX);
            admit_submission(Submission::new(item, tx), limit, &mut Vec::new()) > 0
        };
        let whole = submission_bytes(&ReplicatedCommand::new(
            Command::InstallDeployment {
                events: seed.clone(),
                stage: nanobpmn_engine_core::InstallStage::Publish,
                fragment: None,
            },
            u64::MAX,
        ));
        // The per-record charge covers everything the record adds to an
        // admitted entry, stamp included, in both measures (red without the
        // stamp reservation: the bare record undercounts by the stamp).
        for event in &seed {
            let (rec_exact, rec_approx) = install_record_bytes(event);
            for stage in [
                nanobpmn_engine_core::InstallStage::Publish,
                nanobpmn_engine_core::InstallStage::Begin { unit: u64::MAX },
            ] {
                let entry = |events: Vec<Event>| {
                    ReplicatedCommand::new(
                        Command::InstallDeployment {
                            events,
                            stage,
                            fragment: None,
                        },
                        u64::MAX,
                    )
                };
                let (empty, with) = (entry(Vec::new()), entry(vec![event.clone()]));
                assert!(
                    serialized_len(&with) <= serialized_len(&empty) + rec_exact,
                    "{event:?}: exact charge covers the record and its stamp"
                );
                assert!(
                    with.approx_bytes() <= empty.approx_bytes() + rec_approx,
                    "{event:?}: approx charge covers the record and its stamp"
                );
            }
        }
        for (staging, marker) in [(false, false), (true, false), (true, true)] {
            for limit in whole.saturating_sub(64)..whole + 64 {
                let batches =
                    chunk_install_deployment_for(seed.clone(), limit, staging, marker, false);
                // Only limits that admit each record alone are meaningful.
                let single_ok = seed.iter().all(|e| {
                    chunk_install_deployment_for(vec![e.clone()], limit, staging, marker, false)
                        .iter()
                        .all(|b| admits(b, limit))
                });
                if !single_ok {
                    continue;
                }
                assert!(
                    batches.iter().all(|b| admits(b, limit)),
                    "staging={staging} marker={marker} limit {limit}: every batch is admitted"
                );
            }
        }
    }

    /// #2284 round 10: interleaved deployments must not be reordered — a
    /// caller published before its callee would let a create between batches
    /// raise a called-element incident.
    #[test]
    fn chunk_install_deployment_keeps_seed_order_across_interleaved_deployments() {
        use nanobpmn_engine_core::Event as E;
        let process = |dk: u64, id: &str| E::ProcessDeployed {
            deployment_key: dk,
            process_definition_key: dk * 10,
            version: 1,
            process: ProcessBuilder::new(format!("{id}{}", "x".repeat(3_000)))
                .start_event("s")
                .end_event("e")
                .connect("s", "e")
                .build()
                .unwrap(),
        };
        let form = |dk: u64| E::FormDeployed {
            deployment_key: dk,
            form_key: dk * 10 + 1,
            version: 1,
            form_id: format!("f{dk}"),
            resource_name: "f.form".to_string(),
            schema: "y".repeat(3_000),
            version_tag: None,
        };
        let events = vec![
            form(2),
            process(1, "callee"),
            process(2, "caller"),
            process(3, "other"),
        ];
        let one = |evs: Vec<E>| {
            submission_bytes(&ReplicatedCommand::new(
                Command::InstallDeployment {
                    events: evs,
                    stage: Default::default(),
                    fragment: None,
                },
                u64::MAX,
            ))
        };
        // Room for the interleaved unit but not for the extra deployment too.
        let limit = one(events[..3].to_vec()) + 1_000;
        let batches = chunk_install_deployment(events.clone(), limit);
        assert!(batches.len() >= 2, "{batches:?}");
        // Every batch boundary is a prefix cut of the seed.
        let flat: Vec<E> = flatten_batches(&batches);
        assert_eq!(flat, events, "seed order must be preserved");
        for batch in &batches {
            assert!(batch_bytes(batch) <= limit);
        }
        // #2284 round 13: an interleaved unit too large for ONE batch must
        // still be cut in seed order — falling back to whole groups would
        // publish the caller's deployment (form + caller) before its callee.
        let tight = one(events[..2].to_vec()) + 100;
        assert!(one(events[..3].to_vec()) > tight);
        let batches = chunk_install_deployment(events.clone(), tight);
        let flat: Vec<E> = flatten_batches(&batches);
        assert_eq!(flat, events, "over-limit unit must keep seed order");
        // #2387: the over-limit unit is STAGED, so no cut publishes part of
        // it: a create between any two of its batches sees none of it.
        assert_staged_unit_publishes_atomically(&batches, &events[..3]);
        for batch in &batches {
            assert!(batch_bytes(batch) <= tight);
        }
    }

    #[test]
    fn two_attempts_at_an_identical_seed_get_distinct_unit_ids() {
        // #2387: overlapping reconciler runs of the same seed must be fenced
        // from each other, so their staged ids must differ.
        let records = vec![(Event::DeploymentInstallStagingCleared {}, 1, 1)];
        let a = install_unit_id(install_attempt_nonce(), &records);
        let b = install_unit_id(install_attempt_nonce(), &records);
        assert_ne!(a, b);
        assert_ne!(a, 0);
        assert_ne!(b, 0);
    }

    /// #2387 (the #2364 review shape): an interleaved seed
    /// `[form(D2), caller(D1), callee(D1), other(D2)]` too large for one
    /// batch used to be cut in seed order, publishing `[form, caller]`
    /// before `[callee, other]`, so a create between the commits started a
    /// caller whose callee was missing. It is now staged and published by
    /// its last batch; so is a single legacy deployment that alone exceeds
    /// the limit. Independent units still publish batch by batch.
    #[test]
    fn an_over_limit_install_unit_is_staged_and_published_by_its_last_batch() {
        use nanobpmn_engine_core::{Event as E, InstallStage as S};
        let process = |dk: u64, pdk: u64, id: &str| E::ProcessDeployed {
            deployment_key: dk,
            process_definition_key: pdk,
            version: 1,
            process: ProcessBuilder::new(format!("{id}{}", "x".repeat(3_000)))
                .start_event("s")
                .end_event("e")
                .connect("s", "e")
                .build()
                .unwrap(),
        };
        let form = |dk: u64| E::FormDeployed {
            deployment_key: dk,
            form_key: dk * 10 + 1,
            version: 1,
            form_id: format!("f{dk}"),
            resource_name: "f.form".to_string(),
            schema: "y".repeat(3_000),
            version_tag: None,
        };
        let one = |evs: Vec<E>| {
            submission_bytes(&ReplicatedCommand::new(
                Command::InstallDeployment {
                    events: evs,
                    stage: S::Publish,
                    fragment: None,
                },
                u64::MAX,
            ))
        };
        let seed = vec![
            form(2),
            process(1, 11, "caller"),
            process(1, 12, "callee"),
            process(2, 21, "other"),
            process(3, 31, "independent"),
        ];
        let limit = one(seed[..2].to_vec()) + 200;
        let batches = chunk_install_deployment(seed.clone(), limit);
        assert_eq!(flatten_batches(&batches), seed, "seed order is kept");
        for batch in &batches {
            assert!(batch_bytes(batch) <= limit, "{:?}", batch.stage);
        }
        assert_staged_unit_publishes_atomically(&batches, &seed[..4]);
        // The independent deployment after the unit publishes on its own.
        let last = batches.last().expect("batches");
        assert_eq!(last.stage, S::Publish);
        assert_eq!(last.events, seed[4..].to_vec());
        // Staged batches replicate under the staged entry version, which a
        // pre-#2387 replica rejects instead of publishing them at once.
        for batch in &batches {
            let item = ReplicatedCommand::new(batch.command(), 1);
            let want = if batch.stage == S::Publish {
                ENTRY_VERSION_DEPLOYMENT_INSTALL
            } else {
                ENTRY_VERSION_STAGED_INSTALL
            };
            assert_eq!(item.entry_version, want);
            let wire = serde_json::to_string(&item).unwrap();
            let decoded: ReplicatedCommand = serde_json::from_str(&wire).unwrap();
            assert_eq!(decoded.command, batch.command());
        }

        // One legacy deployment that alone exceeds the limit: staged too.
        let legacy = vec![form(4), process(4, 41, "big-a"), process(4, 42, "big-b")];
        let limit = one(legacy[..2].to_vec()) + 200;
        let batches = chunk_install_deployment(legacy.clone(), limit);
        assert_eq!(flatten_batches(&batches), legacy);
        for batch in &batches {
            assert!(batch_bytes(batch) <= limit);
        }
        assert_staged_unit_publishes_atomically(&batches, &legacy);

        // #2387 mixed-version: below the staging upgrade boundary (some
        // member does not advertise `FEATURE_STAGED_DEPLOYMENT_INSTALL`) the
        // SAME cut is proposed in the previous format — every batch a
        // `Publish` under the pre-#2387 entry version, none of which a
        // pre-staging replica would refuse or misread.
        for input in [seed.clone(), legacy.clone()] {
            let limit = one(input[..2].to_vec()) + 200;
            let staged = chunk_install_deployment_for(input.clone(), limit, true, false, false);
            let legacy_fmt = chunk_install_deployment_for(input.clone(), limit, false, true, true);
            assert!(staged.iter().any(|b| b.stage != S::Publish), "staged above");
            assert_eq!(staged.len(), legacy_fmt.len());
            for (a, b) in staged.iter().zip(&legacy_fmt) {
                assert_eq!(a.events, b.events, "the same cut on both sides");
                assert_eq!(b.stage, S::Publish, "no staged batch below the boundary");
                assert!(batch_bytes(b) <= limit, "a downgraded batch still fits");
                let item = ReplicatedCommand::new(b.command(), 1);
                assert_eq!(item.entry_version, ENTRY_VERSION_DEPLOYMENT_INSTALL);
            }
            assert_eq!(flatten_batches(&legacy_fmt), input);
            // #2423: above the commit-marker boundary the SAME cut is
            // proposed in the marker-published family, under its own entry
            // version, and every batch still fits the limit.
            let marked = chunk_install_deployment_for(input.clone(), limit, true, true, false);
            assert_eq!(marked.len(), staged.len());
            for (m, s) in marked.iter().zip(&staged) {
                assert_eq!(m.events, s.events, "the same cut in both families");
                // Same position; the unit id is a fresh per-attempt nonce.
                assert_eq!(m.stage.seq(), s.stage.seq());
                assert_eq!(
                    m.stage.with_marker(false).is_publish(),
                    s.stage.is_publish()
                );
                assert_eq!(
                    std::mem::discriminant(&m.stage),
                    std::mem::discriminant(&s.stage.with_marker(true))
                );
                assert_eq!(m.stage.is_marked(), !s.stage.is_publish());
                assert!(batch_bytes(m) <= limit, "a marked batch still fits");
                let item = ReplicatedCommand::new(m.command(), 1);
                let want = if m.stage.is_marked() {
                    ENTRY_VERSION_MARKED_INSTALL
                } else {
                    ENTRY_VERSION_DEPLOYMENT_INSTALL
                };
                assert_eq!(item.entry_version, want);
            }
        }
    }

    /// #2284 round 8: deploy admission sizes the WHOLE deployment as one
    /// install envelope, so it refuses a bundle whose records each fit but
    /// together could only be installed (and published) piecemeal.
    #[test]
    fn oversized_install_record_measures_the_whole_deployment() {
        let def = |id: &str| nanobpmn_engine_core::Event::ProcessDeployed {
            deployment_key: 1,
            process_definition_key: 2,
            version: 1,
            process: ProcessBuilder::new(format!("{id}{}", "x".repeat(4_000)))
                .start_event("s")
                .end_event("e")
                .connect("s", "e")
                .build()
                .unwrap(),
        };
        let both = vec![def("a"), def("b")];
        let single = submission_bytes(&ReplicatedCommand::new(
            Command::InstallDeployment {
                events: vec![def("a")],
                stage: Default::default(),
                fragment: None,
            },
            u64::MAX,
        ));
        let limit = single + 100;
        assert!(oversized_install_record(&both[..1], limit, 0).is_none());
        assert!(oversized_install_record(&both, limit, 0).is_some());
    }

    /// #2387: a record that fits a `Publish` batch but not the wider staged
    /// envelope could be cut alone into a staged batch that admission then
    /// rejects, leaving its unit stuck staged forever. Deploy admission must
    /// refuse it: the check's bound is the staged single-record batch, and
    /// at that bound a staged batch carrying the record is admitted.
    #[test]
    fn oversized_install_record_refuses_a_record_that_fits_publish_but_not_staged() {
        use nanobpmn_engine_core::InstallStage;
        let ev = nanobpmn_engine_core::Event::ProcessDeployed {
            deployment_key: 1,
            process_definition_key: 2,
            version: 1,
            process: ProcessBuilder::new(format!("p{}", "x".repeat(4_000)))
                .start_event("s")
                .end_event("e")
                .connect("s", "e")
                .build()
                .unwrap(),
        };
        let item = |stage: InstallStage| {
            ReplicatedCommand::new(
                Command::InstallDeployment {
                    events: vec![ev.clone()],
                    stage,
                    fragment: None,
                },
                u64::MAX,
            )
        };
        let admits = |stage: InstallStage, limit: u64| {
            let (tx, _rx) = tokio::sync::oneshot::channel();
            admit_submission(Submission::new(item(stage), tx), limit, &mut Vec::new()) > 0
        };
        let widest = [
            InstallStage::Begin { unit: u64::MAX },
            InstallStage::Continue {
                unit: u64::MAX,
                seq: u64::MAX,
            },
            InstallStage::Commit {
                unit: u64::MAX,
                seq: u64::MAX,
            },
        ];
        let publish_need = submission_bytes(&item(InstallStage::Publish));
        let staged_need = widest
            .iter()
            .map(|s| submission_bytes(&item(*s)))
            .max()
            .unwrap();
        assert!(staged_need > publish_need, "the staged envelope is wider");
        // The gap: Publish admits it, a staged batch of it alone does not.
        let limit = staged_need - 1;
        assert!(admits(InstallStage::Publish, limit));
        assert!(widest.iter().any(|s| !admits(*s, limit)));
        let flagged = oversized_install_record(std::slice::from_ref(&ev), limit, 0);
        assert!(
            flagged.is_some(),
            "a record that fits Publish but not staged must be refused"
        );
        // Once it fits every staged envelope it is accepted, and every staged
        // batch carrying it alone is admitted.
        let bound = oversized_install_record(std::slice::from_ref(&ev), 0, 0).unwrap();
        assert!(oversized_install_record(std::slice::from_ref(&ev), bound, 0).is_none());
        assert!(widest.iter().all(|s| admits(*s, bound)));
    }

    /// #2284 (round 6): an indivisible deployment record whose install
    /// envelope exceeds the limit is detected exactly at the admission
    /// boundary, so deploy can refuse it before partition 0 commits.
    #[test]
    fn oversized_install_record_matches_admission_at_the_boundary() {
        let ev = nanobpmn_engine_core::Event::ProcessDeployed {
            deployment_key: 1,
            process_definition_key: 2,
            version: 1,
            process: ProcessBuilder::new(format!("p{}", "x".repeat(4_000)))
                .start_event("s")
                .end_event("e")
                .connect("s", "e")
                .build()
                .unwrap(),
        };
        let item = ReplicatedCommand::new(
            Command::InstallDeployment {
                events: vec![ev.clone()],
                stage: Default::default(),
                fragment: None,
            },
            u64::MAX,
        );
        let need = submission_bytes(&item);
        let admits = |limit: u64| {
            let (tx, _rx) = tokio::sync::oneshot::channel();
            let item = ReplicatedCommand::new(
                Command::InstallDeployment {
                    events: vec![ev.clone()],
                    stage: Default::default(),
                    fragment: None,
                },
                u64::MAX,
            );
            admit_submission(Submission::new(item, tx), limit, &mut Vec::new()) > 0
        };
        // Below the Publish bound the check agrees with admission; it is
        // never laxer than admission anywhere.
        for limit in [need.saturating_sub(64), need - 1, need, need + 64] {
            let flagged = oversized_install_record(std::slice::from_ref(&ev), limit, 0).is_some();
            if !admits(limit) {
                assert!(flagged, "limit {limit} (need {need})");
            }
        }
        assert!(oversized_install_record(std::slice::from_ref(&ev), need - 1, 0).is_some());
        // Headroom only makes the check stricter.
        assert!(oversized_install_record(std::slice::from_ref(&ev), need, 1).is_some());
        // Non-deployment records are ignored.
        let other = nanobpmn_engine_core::Event::ProcessInstanceCreated {
            instance_key: 1,
            process_id: "x".repeat(10_000),
            variables: Default::default(),
            created_at: 0,
            tags: Vec::new(),
            business_id: None,
            process_definition_key: 0,
            version: 0,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
        };
        assert!(oversized_install_record(&[other], 16, 0).is_none());
    }

    /// #2284: the entry format version is derived from the command. A legacy
    /// entry stays byte-identical (no version field); an install entry carries
    /// version 2; and a decoded entry whose version is unknown or disagrees
    /// with its command fails closed instead of being applied.
    #[test]
    fn entry_version_is_derived_from_the_command_and_validated_on_decode() {
        let legacy = ReplicatedCommand::new(Command::cancel_instance(42), 10);
        assert_eq!(legacy.entry_version, ENTRY_VERSION_LEGACY);
        let legacy_json = serde_json::to_string(&legacy).unwrap();
        assert!(!legacy_json.contains("entry_version"), "{legacy_json}");

        let install = ReplicatedCommand::new(
            Command::InstallDeployment {
                events: Vec::new(),
                stage: Default::default(),
                fragment: None,
            },
            10,
        );
        assert_eq!(install.entry_version, ENTRY_VERSION_DEPLOYMENT_INSTALL);
        let install_json = serde_json::to_string(&install).unwrap();
        assert!(
            install_json.contains(r#""entry_version":2"#),
            "{install_json}"
        );
        let decoded: ReplicatedCommand = serde_json::from_str(&install_json).unwrap();
        assert_eq!(decoded.entry_version, ENTRY_VERSION_DEPLOYMENT_INSTALL);
        assert!(install.approx_bytes() > legacy.approx_bytes());

        // An install without its version, a legacy command claiming the
        // install version, and an unknown future version are all rejected.
        let rejected = [
            r#"{"command":{"InstallDeployment":{"events":[]}},"now":1}"#.to_string(),
            // #2387: a staged install claiming the unstaged version (what a
            // pre-#2387 proposer could never write, and a stripped stage
            // would silently publish).
            r#"{"command":{"InstallDeployment":{"events":[],"stage":{"Begin":{"unit":1}}}},"now":1,"entry_version":2}"#
                .to_string(),
            r#"{"command":{"InstallDeployment":{"events":[]}},"now":1,"entry_version":3}"#
                .to_string(),
            r#"{"command":{"ResolveIncident":{"incident_key":7}},"now":1,"entry_version":2}"#
                .to_string(),
            r#"{"command":{"ResolveIncident":{"incident_key":7}},"now":1,"entry_version":4}"#
                .to_string(),
        ];
        // The staged payload above is well-formed: under its own version it
        // decodes, so its rejection at version 2 is the version guard (and
        // not a payload decode error).
        let staged_ok = r#"{"command":{"InstallDeployment":{"events":[],"stage":{"Begin":{"unit":1}}}},"now":1,"entry_version":3}"#;
        let staged: ReplicatedCommand = serde_json::from_str(staged_ok).unwrap();
        assert_eq!(staged.entry_version, ENTRY_VERSION_STAGED_INSTALL);
        for line in rejected {
            assert!(
                serde_json::from_str::<ReplicatedCommand>(&line).is_err(),
                "must fail closed: {line}"
            );
        }
    }

    /// #2404: an entry enabling the `start-dispatch-ack-v1` latch is stamped
    /// with its committed cluster version; an entry stamped with a version
    /// past this build (a cluster upgraded beyond it, then rolled back) fails
    /// closed with the downgrade error instead of being applied with its
    /// unknown latch flags ignored. Decoding happens when a node reloads its
    /// log, so such a node refuses to start.
    #[test]
    fn committed_cluster_version_past_this_build_fails_closed() {
        let mut enabled = ReplicatedCommand::new(Command::cancel_instance(42), 10);
        enabled.start_dispatch_ack = true;
        let json = serde_json::to_string(&enabled).unwrap();
        assert!(json.contains(r#""cluster_version":1"#), "{json}");
        assert!(enabled.approx_bytes() >= json.len() as u64);
        let decoded: ReplicatedCommand = serde_json::from_str(&json).unwrap();
        assert!(decoded.start_dispatch_ack);

        let plain = ReplicatedCommand::new(Command::cancel_instance(42), 10);
        assert!(
            !serde_json::to_string(&plain)
                .unwrap()
                .contains("cluster_version")
        );

        // Derived from `SUPPORTED_CLUSTER_VERSION`, so a later latch bump
        // keeps this probing "one past this build".
        let future_version = SUPPORTED_CLUSTER_VERSION + 1;
        let future = format!(
            r#"{{"command":{{"ResolveIncident":{{"incident_key":7}}}},"now":1,"start_dispatch_ack":true,"cluster_version":{future_version},"some_future_latch":true}}"#
        );
        let err = serde_json::from_str::<ReplicatedCommand>(&future)
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default();
        assert!(
            err.contains(&format!("committed cluster version {future_version}"))
                && err.contains("downgrading is not supported"),
            "{err}"
        );

        for inconsistent in [
            r#"{"command":{"ResolveIncident":{"incident_key":7}},"now":1,"start_dispatch_ack":true}"#,
            r#"{"command":{"ResolveIncident":{"incident_key":7}},"now":1,"cluster_version":1}"#,
        ] {
            let err = serde_json::from_str::<ReplicatedCommand>(inconsistent)
                .err()
                .map(|e| e.to_string())
                .unwrap_or_default();
            assert!(err.contains("does not match its latch flags"), "{err}");
        }
    }

    /// #2370: every entry this build proposes carries its command under the
    /// call-tree key; an entry under `command` (every pre-#2370 leader's wire
    /// shape) decodes as per-instance semantics and re-encodes byte-identically;
    /// an entry with neither or both keys fails closed.
    #[test]
    fn budget_semantics_is_stamped_and_validated_on_decode() {
        let current = ReplicatedCommand::new(Command::cancel_instance(42), 10);
        assert_eq!(current.budget_semantics, BUDGET_SEMANTICS_CALL_TREE);
        let json = serde_json::to_string(&current).unwrap();
        assert!(json.starts_with(r#"{"call_tree_command":"#), "{json}");
        assert!(!json.contains(r#""command":"#), "{json}");
        let decoded: ReplicatedCommand = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded.budget_semantics, BUDGET_SEMANTICS_CALL_TREE);
        assert!(current.approx_bytes() >= json.len() as u64);

        let legacy_line = r#"{"command":{"ResolveIncident":{"incident_key":7}},"now":1}"#;
        let legacy: ReplicatedCommand = serde_json::from_str(legacy_line).unwrap();
        assert_eq!(legacy.budget_semantics, BUDGET_SEMANTICS_PER_INSTANCE);
        assert_eq!(serde_json::to_string(&legacy).unwrap(), legacy_line);
        let mut stamped = legacy.clone();
        stamped.budget_semantics = BUDGET_SEMANTICS_CALL_TREE;
        assert!(stamped.approx_bytes() > legacy.approx_bytes());
        assert!(stamped.approx_bytes() >= serde_json::to_string(&stamped).unwrap().len() as u64);
        assert_eq!(
            budget_scope_for(legacy.budget_semantics),
            Some(nanobpmn_engine_core::BudgetScope::Instance)
        );
        assert_eq!(
            budget_scope_for(BUDGET_SEMANTICS_CURRENT),
            Some(nanobpmn_engine_core::BudgetScope::CallTree)
        );
        for bad in [
            r#"{"now":1}"#,
            r#"{"command":{"ResolveIncident":{"incident_key":7}},"call_tree_command":{"ResolveIncident":{"incident_key":7}},"now":1}"#,
        ] {
            assert!(
                serde_json::from_str::<ReplicatedCommand>(bad).is_err(),
                "must fail closed: {bad}"
            );
        }
        let mut unknown = legacy;
        unknown.budget_semantics = BUDGET_SEMANTICS_CURRENT + 1;
        assert!(
            serde_json::to_string(&unknown).is_err(),
            "never encodes a guessed shape"
        );
    }

    /// The previous release's (v0.15.0) replicated-entry decoder, verbatim
    /// from `git show v0.15.0:server/crates/nano-server-raft/src/raft.rs`
    /// (#2370 cross-release test). It ignores unknown fields and requires
    /// `command`, which is exactly what the call-tree stamp relies on.
    mod previous_release {
        use super::LegacyCommand;

        #[derive(serde::Deserialize)]
        #[allow(dead_code, reason = "verbatim previous-release wire shape")]
        pub(super) struct ReplicatedCommandWire {
            pub(super) command: LegacyCommand,
            pub(super) now: u64,
            #[serde(default)]
            pub(super) operation_reference: Option<i64>,
            #[serde(default)]
            pub(super) terminal_deadlines:
                std::collections::BTreeMap<nanobpmn_engine_core::Key, u64>,
            #[serde(default)]
            pub(super) remote_buffered_delivery: bool,
            #[serde(default)]
            pub(super) event_gateway_runtime: bool,
            #[serde(default)]
            pub(super) message_correlation_ack_v2: bool,
        }

        #[derive(serde::Deserialize)]
        pub(super) struct ReplicatedBatch {
            pub(super) items: Vec<ReplicatedCommandWire>,
        }
    }

    /// #2370 HEAD -> previous release: every entry a HEAD leader writes is
    /// REJECTED by the previous release's decoder (fail closed), so an old
    /// follower can never apply a call-tree entry with per-instance budgets.
    /// Before the stamp moved into the command key this test was red: the old
    /// decoder silently dropped an additive `budget_semantics` field.
    #[test]
    fn previous_release_decoder_rejects_every_head_entry() {
        for command in [
            Command::create_instance("chain-parent"),
            Command::cancel_instance(42),
            deploy_command(),
        ] {
            let batch = ReplicatedBatch::new(vec![ReplicatedCommand::new(command, 1)]);
            let bytes = serde_json::to_vec(&batch).unwrap();
            assert!(
                serde_json::from_slice::<previous_release::ReplicatedBatch>(&bytes).is_err(),
                "previous release must fail closed on {}",
                String::from_utf8_lossy(&bytes)
            );
        }
        // Previous release -> HEAD still works: a per-instance entry decodes on both.
        let mut legacy = ReplicatedCommand::new(Command::cancel_instance(42), 1);
        legacy.budget_semantics = BUDGET_SEMANTICS_PER_INSTANCE;
        let bytes = serde_json::to_vec(&ReplicatedBatch::new(vec![legacy])).unwrap();
        assert!(serde_json::from_slice::<previous_release::ReplicatedBatch>(&bytes).is_ok());
        assert!(serde_json::from_slice::<ReplicatedBatch>(&bytes).is_ok());
    }

    /// #1856 review: the batcher's size estimate counts the envelope deadline
    /// map, and each entry's estimate is an upper bound on its real
    /// serialized size, so a stamped batch cannot overshoot
    /// `NANOBPMN_RAFT_MAX_ENTRY_BYTES` unnoticed.
    #[test]
    fn replicated_command_size_estimate_counts_terminal_deadlines() {
        let plain = ReplicatedCommand::new(Command::cancel_instance(42), 10);
        assert_eq!(
            plain.approx_bytes(),
            plain.command.approx_bytes() + CALL_TREE_COMMAND_KEY_EXTRA_BYTES
        );
        let mut stamped = plain.clone();
        for k in 0..1_000u64 {
            stamped
                .terminal_deadlines
                .insert(u64::MAX - k, u64::MAX - k);
        }
        let wire = |c: &ReplicatedCommand| serde_json::to_string(c).unwrap().len() as u64;
        assert!(stamped.approx_bytes() - plain.approx_bytes() >= wire(&stamped) - wire(&plain));
        stamped.strip_terminal_deadlines();
        assert_eq!(stamped.approx_bytes(), plain.approx_bytes());
    }

    /// #1570: `ReplicatedCommand::terminal_deadlines` is additive on the wire:
    /// omitted when empty (byte-identical to pre-#1570 entries), round-trips
    /// when populated, and decodes as empty on legacy entries without the field.
    #[test]
    fn replicated_command_terminal_deadlines_is_additive_on_the_wire() {
        let plain = ReplicatedCommand::new(Command::cancel_instance(42), 10);
        let plain_json = serde_json::to_string(&plain).unwrap();
        assert!(
            !plain_json.contains("terminal_deadlines"),
            "empty map omitted on wire: {plain_json}"
        );
        let decoded_plain: ReplicatedCommand = serde_json::from_str(&plain_json).unwrap();
        assert!(decoded_plain.terminal_deadlines.is_empty());

        let mut stamped = plain;
        stamped.terminal_deadlines.insert(7, 12_345);
        stamped.terminal_deadlines.insert(9, 67_890);
        let stamped_json = serde_json::to_string(&stamped).unwrap();
        assert!(stamped_json.contains("terminal_deadlines"));
        let decoded: ReplicatedCommand = serde_json::from_str(&stamped_json).unwrap();
        assert_eq!(decoded.terminal_deadlines.get(&7), Some(&12_345));
        assert_eq!(decoded.terminal_deadlines.get(&9), Some(&67_890));
    }

    /// #1949: the remote-buffered-delivery stamp is additive on the wire — an
    /// unstamped (or pre-#1949) entry carries no field and decodes as the
    /// legacy local-only `false`; a stamped one round-trips, and the size
    /// estimate never undercounts it.
    #[test]
    fn replicated_command_remote_buffered_delivery_is_additive_on_the_wire() {
        let plain = ReplicatedCommand::new(Command::cancel_instance(42), 10);
        let plain_json = serde_json::to_string(&plain).unwrap();
        assert!(
            !plain_json.contains("remote_buffered_delivery"),
            "{plain_json}"
        );
        let decoded_plain: ReplicatedCommand = serde_json::from_str(&plain_json).unwrap();
        assert!(!decoded_plain.remote_buffered_delivery);

        let mut stamped = plain.clone();
        stamped.enable_remote_buffered_delivery();
        let stamped_json = serde_json::to_string(&stamped).unwrap();
        let decoded: ReplicatedCommand = serde_json::from_str(&stamped_json).unwrap();
        assert!(decoded.remote_buffered_delivery);
        let extra = (stamped_json.len() - plain_json.len()) as u64;
        assert!(
            stamped.approx_bytes() - plain.approx_bytes() >= extra,
            "estimate undercounts the stamp ({extra} bytes)"
        );
    }

    /// #2004: the event-gateway-runtime stamp is additive on the wire — an
    /// unstamped (or pre-#2004) entry carries no field and decodes as the
    /// legacy `false`; a stamped one round-trips, and the size estimate never
    /// undercounts it.
    #[test]
    fn replicated_command_event_gateway_runtime_is_additive_on_the_wire() {
        let plain = ReplicatedCommand::new(Command::cancel_instance(42), 10);
        let plain_json = serde_json::to_string(&plain).unwrap();
        assert!(
            !plain_json.contains("event_gateway_runtime"),
            "{plain_json}"
        );
        let decoded_plain: ReplicatedCommand = serde_json::from_str(&plain_json).unwrap();
        assert!(!decoded_plain.event_gateway_runtime);

        let mut stamped = plain.clone();
        stamped.enable_event_gateway_runtime();
        let stamped_json = serde_json::to_string(&stamped).unwrap();
        let decoded: ReplicatedCommand = serde_json::from_str(&stamped_json).unwrap();
        assert!(decoded.event_gateway_runtime);
        let extra = (stamped_json.len() - plain_json.len()) as u64;
        assert!(
            stamped.approx_bytes() - plain.approx_bytes() >= extra,
            "estimate undercounts the stamp ({extra} bytes)"
        );
    }

    /// #2037: the `message_correlation_ack_v2` envelope bit is additive on
    /// the wire (omitted when off, absent decodes as off) and counted by the
    /// batcher's size estimate.
    #[test]
    fn replicated_command_message_correlation_ack_v2_is_additive_on_the_wire() {
        let plain = ReplicatedCommand::new(Command::cancel_instance(42), 10);
        let plain_json = serde_json::to_string(&plain).unwrap();
        assert!(
            !plain_json.contains("message_correlation_ack_v2"),
            "{plain_json}"
        );
        let decoded_plain: ReplicatedCommand = serde_json::from_str(&plain_json).unwrap();
        assert!(!decoded_plain.message_correlation_ack_v2);

        let mut stamped = plain.clone();
        stamped.enable_message_correlation_ack_v2();
        let stamped_json = serde_json::to_string(&stamped).unwrap();
        let decoded: ReplicatedCommand = serde_json::from_str(&stamped_json).unwrap();
        assert!(decoded.message_correlation_ack_v2);
        let extra = (stamped_json.len() - plain_json.len()) as u64;
        assert!(
            stamped.approx_bytes() - plain.approx_bytes() >= extra,
            "estimate undercounts the stamp ({extra} bytes)"
        );
    }

    /// #2244: a deployment's resource metadata is resolved in the SAME engine
    /// turn as its apply and returned with the proposal's result. Concurrent
    /// redeploys of one process id (which the batcher may coalesce into one
    /// entry, and which a new leader after a failover may apply between a
    /// deploy's apply and a later read-back) must each report THEIR OWN
    /// `(key, version)` — never a sibling's. A post-apply read of state (the
    /// pre-#2244 shape) reports only the latest version for all of them.
    #[tokio::test]
    async fn concurrent_redeploys_each_resolve_their_own_metadata() {
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let part = Arc::new(
            RaftPartition::bootstrap_single(0, 0, "http://self".into(), engine.clone())
                .await
                .expect("bootstrap single-voter raft"),
        );
        // Distinct content per deploy so every one mints a new version.
        let bundle = |i: usize| {
            let proc = ProcessBuilder::new("p")
                .start_event("s")
                .end_event(format!("e{i}"))
                .connect("s", format!("e{i}"))
                .build()
                .expect("valid process");
            Command::DeployBundle(nanobpmn_engine_core::DeploymentBundle {
                processes: vec![proc],
                decisions: Vec::new(),
                forms: Vec::new(),
                resources: Vec::new(),
            })
        };
        const N: usize = 8;
        let mut tasks = Vec::with_capacity(N);
        for i in 0..N {
            let part = part.clone();
            let command = bundle(i);
            tasks.push(tokio::spawn(async move {
                part.propose_result(command, 100).await
            }));
        }
        let mut versions = BTreeSet::new();
        for t in tasks {
            let item = t.await.expect("join").expect("propose");
            assert!(item.error.is_none(), "deploy rejected: {:?}", item.error);
            let (own_key, own_version) = item
                .events
                .iter()
                .find_map(|e| match e {
                    Event::ProcessDeployed {
                        process_definition_key,
                        version,
                        ..
                    } => Some((*process_definition_key, *version)),
                    _ => None,
                })
                .expect("each distinct deploy mints a version");
            let resolution = item.deployment.expect("deploy carries its resolution");
            assert_eq!(
                resolution.processes,
                vec![("p".to_string(), own_key, own_version)],
                "resolution must be the deploy's own, not a concurrent sibling's"
            );
            versions.insert(own_version);
        }
        assert_eq!(versions.len(), N, "every deploy minted a distinct version");
        // The pre-#2244 post-apply read would have reported the latest version
        // for every deploy — the mixing this guards against.
        let latest = engine
            .with(|j| j.state().processes.get("p").map(|d| d.version))
            .await;
        assert_eq!(latest, versions.last().copied());

        // An idempotent redeploy emits no definition event yet still resolves
        // to the existing (latest) metadata, atomically.
        // Concurrent proposals need not apply in task-index order, so first
        // establish a known latest bundle sequentially, then redeploy it.
        let known = part.propose_result(bundle(N), 150).await.expect("propose");
        let known_resolution = known.deployment.expect("resolution");
        assert!(
            known
                .events
                .iter()
                .any(|e| matches!(e, Event::ProcessDeployed { .. }))
        );
        let again = part.propose_result(bundle(N), 200).await.expect("propose");
        assert!(
            !again
                .events
                .iter()
                .any(|e| matches!(e, Event::ProcessDeployed { .. })),
            "identical redeploy must be idempotent"
        );
        assert_eq!(again.deployment.expect("resolution"), known_resolution);
        // A non-deployment command carries no resolution.
        let other = part
            .propose_result(Command::create_instance("p"), 300)
            .await
            .expect("propose");
        assert!(other.deployment.is_none());
    }

    /// #1570: proposing `CancelInstance` through `RaftPartition::propose`
    /// stamps the leader's soft-job deadline onto the replicated entry so the
    /// committed `Event::JobCanceled` carries the real lock deadline.
    #[tokio::test]
    async fn raft_propose_cancel_instance_stamps_soft_job_deadline() {
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let part = RaftPartition::bootstrap_single(0, 0, "http://self".into(), engine.clone())
            .await
            .expect("bootstrap single-voter raft");

        let proc = ProcessBuilder::new("soft_cancel")
            .start_event("s")
            .service_task("t", "work")
            .end_event("e")
            .connect("s", "t")
            .connect("t", "e")
            .build()
            .expect("valid process");
        part.propose(Command::DeployProcess(proc), 100)
            .await
            .expect("deploy");
        let created = part
            .propose(Command::create_instance("soft_cancel"), 200)
            .await
            .expect("create");
        let instance_key = created
            .iter()
            .find_map(|e| match e {
                Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
                _ => None,
            })
            .expect("instance created");

        // Leader-local (soft) activation — never replicated.
        let job_key = engine
            .with(|journal| {
                let activated = journal.activate_jobs("work", "w1", 1, 5_000, 300);
                assert_eq!(activated.len(), 1);
                activated[0].key
            })
            .await;

        let canceled = part
            .propose(Command::cancel_instance(instance_key), 400)
            .await
            .expect("cancel");
        let recorded_deadline = canceled.iter().find_map(|e| match e {
            Event::JobCanceled {
                job_key: k,
                deadline,
                ..
            } if *k == job_key => Some(*deadline),
            _ => None,
        });
        assert_eq!(
            recorded_deadline,
            Some(Some(5_300)),
            "leader-stamped soft-job deadline must survive Raft propose/apply"
        );

        part.raft.shutdown().await.expect("clean shutdown");
    }

    #[test]
    fn engine_error_status_maps_by_key_mutation_rejections() {
        // #1306: the single source of truth that lets every durable by-key
        // mutation routed through `apply_partition_command` surface the SAME HTTP
        // status whether it was applied directly or replicated through Raft.
        use nanobpmn_engine_core::EngineError as E;
        let cases: &[(E, u16)] = &[
            (E::InstanceNotFound { instance_key: 1 }, 404),
            (
                E::InstanceTransitionInvalid {
                    instance_key: 1,
                    from: "Terminated",
                    to: "Suspended",
                },
                409,
            ),
            (E::IncidentNotFound { incident_key: 1 }, 404),
            (
                E::IncidentNotResolvable {
                    incident_key: 1,
                    reason: "no retries".into(),
                },
                409,
            ),
            (E::ScopeNotFound { scope_key: 1 }, 400),
            (E::UserTaskNotFound { user_task_key: 1 }, 404),
            (E::UserTaskNotActive { user_task_key: 1 }, 409),
            (E::UserTaskAlreadyAssigned { user_task_key: 1 }, 409),
            (
                E::AdHocSubProcessNotFound {
                    ad_hoc_instance_key: 1,
                },
                404,
            ),
            (
                E::AdHocUnknownElement {
                    instance_key: 1,
                    element_id: "x".into(),
                },
                404,
            ),
            (
                E::AdHocNoActivationTargets {
                    ad_hoc_instance_key: 1,
                },
                400,
            ),
            (
                E::TargetProcessDefinitionNotFound {
                    process_definition_key: 1,
                },
                404,
            ),
            (
                E::MappingSourceElementNotFound {
                    instance_key: 1,
                    element_id: "a".into(),
                },
                400,
            ),
            (
                E::UnsupportedMigration {
                    instance_key: 1,
                    element_id: "e".into(),
                    reason: "x".into(),
                },
                409,
            ),
            // Open-parallel/inclusive-join migration rejections (deadlock /
            // early-fire): centralizing the mapping here must not drop the
            // coverage the deleted `open_parallel_join_rejections_are_conflicts`
            // test gave these two variants.
            (
                E::MigratedParallelJoinArityChanged {
                    instance_key: 1,
                    source_element_id: "a".into(),
                    target_element_id: "b".into(),
                    source_incoming_count: 2,
                    target_incoming_count: 3,
                },
                409,
            ),
            (
                E::MigratedJoinFlowMissing {
                    instance_key: 1,
                    source_element_id: "a".into(),
                    target_element_id: "b".into(),
                    flow_source_element_id: "c".into(),
                    flow_ordinal: 0,
                },
                409,
            ),
            (
                E::MigratedGatewayRouteMissing {
                    instance_key: 1,
                    source_element_id: "a".into(),
                    target_element_id: "b".into(),
                    flow_index: 0,
                },
                409,
            ),
        ];
        for (err, want) in cases {
            assert_eq!(
                engine_error_status(err).0,
                *want,
                "{err:?} must map to {want}"
            );
        }
    }

    #[test]
    fn engine_error_status_maps_modify_migrate_rejections() {
        // #1374: every modification / migration rejection the engine surface
        // defines maps to its Zeebe status class here, once — never the 500
        // fallback.
        use nanobpmn_engine_core::EngineError as E;
        let pid = || "p".to_string();
        let cases: Vec<(E, u16)> = vec![
            (
                E::ElementNotFound {
                    instance_key: 1,
                    element_id: "x".into(),
                },
                400,
            ),
            (
                E::ElementInstanceNotFound {
                    instance_key: 1,
                    element_instance_key: 2,
                },
                400,
            ),
            (
                E::ModificationInstructionNotYetSupported {
                    instance_key: 1,
                    instruction: "move_instructions",
                },
                400,
            ),
            (
                E::ModificationInstructionInvalid {
                    instance_key: 1,
                    process_id: pid(),
                    reason: "r".into(),
                },
                400,
            ),
            (
                E::AmbiguousFlowScope {
                    instance_key: 1,
                    process_id: pid(),
                    element_id: "x".into(),
                },
                400,
            ),
            (
                E::AncestorScopeNotFound {
                    instance_key: 1,
                    process_id: pid(),
                    ancestor_element_instance_key: 9,
                },
                400,
            ),
            (
                E::AncestorNotAnAncestor {
                    instance_key: 1,
                    process_id: pid(),
                    element_id: "x".into(),
                    ancestor_element_instance_key: 9,
                },
                400,
            ),
            (
                E::ElementNotActivatable {
                    instance_key: 1,
                    process_id: pid(),
                    element_id: "x".into(),
                    reason: "r".into(),
                },
                400,
            ),
            (
                E::InstanceNotActive {
                    instance_key: 1,
                    process_id: pid(),
                    state: "SUSPENDED",
                },
                409,
            ),
            (
                E::MigrationFlowScopeChanged {
                    instance_key: 1,
                    element_id: "x".into(),
                    source_flow_scope_id: None,
                    target_flow_scope_id: Some("sub".into()),
                },
                409,
            ),
            (
                E::MigrationMultiInstanceMismatch {
                    instance_key: 1,
                    source_element_id: "a".into(),
                    source_element_type: "MULTI_INSTANCE_BODY".into(),
                    target_element_id: "b".into(),
                    target_element_type: "SERVICE_TASK".into(),
                },
                409,
            ),
            (
                E::MigrationLoopCharacteristicsChanged {
                    instance_key: 1,
                    source_element_id: "a".into(),
                    target_element_id: "b".into(),
                },
                409,
            ),
            (
                E::MigrationCatchEventDetached {
                    instance_key: 1,
                    element_id: "a".into(),
                    target_element_id: "b".into(),
                    catch_event_id: "t1".into(),
                    target_catch_event_id: "t2".into(),
                },
                409,
            ),
            (
                E::MigrationCatchEventsMerged {
                    instance_key: 1,
                    element_id: "a".into(),
                    target_catch_event_id: "t2".into(),
                    source_catch_event_ids: vec!["t1".into(), "t1b".into()],
                },
                409,
            ),
            (
                E::MigrationCompensationBoundaryTypeChanged {
                    instance_key: 1,
                    process_id: "p".into(),
                    source_boundary_id: "b1".into(),
                    target_boundary_id: "b2".into(),
                    target_event_type: "TIMER",
                },
                400,
            ),
            (
                E::MigrationCompensationFlowScopeChanged {
                    instance_key: 1,
                    process_id: "p".into(),
                    source_flow_scope_id: "p".into(),
                    target_flow_scope_id: "sub".into(),
                },
                409,
            ),
            (
                E::MigrationCatchEventSubscriptionFailed {
                    instance_key: 1,
                    element_id: "a".into(),
                    target_element_id: "b".into(),
                    reason: "boom".into(),
                },
                409,
            ),
            (
                E::StartEventExpressionInvalid {
                    process_id: "p".into(),
                    element_id: "s".into(),
                    reason: "boom".into(),
                },
                400,
            ),
            (
                E::InvalidProcessModel {
                    process_id: "p".into(),
                    reason: "boom".into(),
                },
                400,
            ),
        ];
        for (err, want) in cases {
            let (got, msg) = engine_error_status(&err);
            assert_eq!(got, want, "{err:?} -> {got} ({msg})");
            assert_eq!(msg, err.to_string());
        }
    }

    #[test]
    fn engine_error_status_for_command_preserves_complete_job_adhoc_contract() {
        // #1308: `AdHocUnknownElement` is status-polymorphic across endpoints —
        // 404 for `ActivateAdHocActivities` (an unknown container/element is
        // "not found"), but 400 for `CompleteJob` (the agentic completion
        // referenced an unknown activation target — invalid data). The shared
        // command-agnostic `engine_error_status` cannot serve both, so the
        // replicated apply path keys the mapping on the command kind. Without
        // this, a replicated `CompleteJob` hitting `AdHocUnknownElement` is
        // mis-reported as 404 "job not found", falsely claiming the job is
        // missing — the exact divergence from the non-Raft direct contract.
        use nanobpmn_engine_core::EngineError as E;

        let adhoc_unknown = E::AdHocUnknownElement {
            instance_key: 1,
            element_id: "x".into(),
        };
        // Default / ActivateAdHocActivities contract: 404.
        assert_eq!(engine_error_status(&adhoc_unknown).0, 404);
        assert_eq!(
            engine_error_status_for("activate_ad_hoc_sub_process_activities", &adhoc_unknown).0,
            404,
        );
        // CompleteJob contract: 400 (invalid data), matching `complete_job_impl`.
        assert_eq!(
            engine_error_status_for("complete_job", &adhoc_unknown).0,
            400
        );

        // The rest of the `CompleteJob` ad-hoc / business-id direct contract the
        // shared mapping would otherwise drop to 500 (unmapped) or mis-route.
        let complete_job_cases: &[(E, u16)] = &[
            (E::AdHocActivateWithCompletion { job_key: 1 }, 400),
            (E::BusinessIdInvalid { chars: 0 }, 400),
            (E::BusinessIdOnChildInstance { instance_key: 1 }, 409),
            (E::BusinessIdAlreadyAssigned { instance_key: 1 }, 409),
        ];
        for (err, want) in complete_job_cases {
            assert_eq!(
                engine_error_status_for("complete_job", err).0,
                *want,
                "complete_job {err:?} must map to {want}"
            );
        }

        // A command-kind-agnostic error (e.g. `JobNotFound`) is unaffected by the
        // override and still maps identically through both functions.
        let job_not_found = E::JobNotFound { job_key: 7 };
        assert_eq!(
            engine_error_status_for("complete_job", &job_not_found).0,
            engine_error_status(&job_not_found).0,
        );
    }

    #[test]
    fn propose_error_classifies_forward_to_leader_as_retryable_leader() {
        // #1306: a non-leader `client_write` surfaces openraft's `ForwardToLeader`,
        // which `from_client_write` must classify as the retryable
        // `ProposeError::Leader` (→ HTTP 503) — not collapse to `Other` (→ 500).
        // This guards the classification the forwarded-503 contract relies on.
        use openraft::error::{ClientWriteError, ForwardToLeader, RaftError};

        let fwd = RaftError::APIError(ClientWriteError::ForwardToLeader(ForwardToLeader {
            leader_id: Some(2),
            leader_node: Some(BasicNode {
                addr: "127.0.0.1:9002".into(),
            }),
        }));
        assert!(
            matches!(ProposeError::from_client_write(fwd), ProposeError::Leader),
            "ForwardToLeader must classify as the retryable Leader variant"
        );

        // A leadership hint with no known leader is still a leadership race.
        let fwd_no_leader = RaftError::APIError(
            ClientWriteError::<NodeId, BasicNode>::ForwardToLeader(ForwardToLeader {
                leader_id: None,
                leader_node: None,
            }),
        );
        assert!(
            matches!(
                ProposeError::from_client_write(fwd_no_leader),
                ProposeError::Leader
            ),
            "ForwardToLeader with no leader hint must still classify as Leader"
        );

        // A non-leader fatal error (a change-membership conflict) is NOT a
        // leadership race: it must fall to `Other`, not be mislabeled retryable.
        use openraft::error::{ChangeMembershipError, InProgress};
        let fatal = RaftError::APIError(ClientWriteError::<NodeId, BasicNode>::from(
            ChangeMembershipError::InProgress(InProgress {
                committed: None,
                membership_log_id: None,
            }),
        ));
        assert!(
            matches!(
                ProposeError::from_client_write(fatal),
                ProposeError::Other(_)
            ),
            "a non-ForwardToLeader error must classify as Other, not Leader"
        );
    }

    #[test]
    fn should_compact_only_with_unsnapshotted_tail() {
        let thresh = 128 * 1024 * 1024;
        // Fully snapshotted -> never compact, even if quiescent or over bytes.
        assert!(!should_compact(100, 100, thresh + 1, thresh, Some(100)));
        // Un-snapshotted tail + over byte threshold -> compact (byte cadence).
        assert!(should_compact(200, 100, thresh, thresh, None));
        // Under byte threshold but not quiescent (applied advanced) -> hold.
        assert!(!should_compact(200, 100, thresh - 1, thresh, Some(150)));
        // Quiescent (applied unchanged since last tick) with a tail -> compact.
        assert!(should_compact(200, 100, 0, thresh, Some(200)));
        // First observation (no prior) under threshold, not quiescent -> hold.
        assert!(!should_compact(200, 100, 0, thresh, None));
        // Byte threshold disabled (0): only quiescence triggers.
        assert!(!should_compact(200, 100, i64::MAX, 0, Some(150)));
        assert!(should_compact(200, 100, i64::MAX, 0, Some(200)));
    }

    #[test]
    fn reap_superseded_snapshots_removes_stale_artifacts_and_keeps_current() {
        // #1488: the prompt-reaping helper. A snapshot dir holding the current
        // snapshot plus the stale shapes a real replica accrues — an un-tagged
        // pre-#1473 file, a predecessor-generation file, a same-generation
        // orphan — must be reduced to just the current file, while the durable
        // pointer and foreign files survive.
        let dir = std::env::temp_dir().join(format!(
            "nano-reap-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::create_dir_all(&dir).expect("create snapshot dir");
        let keep = dir.join("snap-installed-g3-9.bin");
        let stale = [
            dir.join("snap-7.bin"),              // pre-#1473 un-tagged
            dir.join("snap-g1-3.bin"),           // predecessor generation
            dir.join("snap-installed-g2-8.bin"), // superseded install
            dir.join("snap-g3-8.bin"),           // same-generation orphan
        ];
        for path in stale.iter().chain(std::iter::once(&keep)) {
            std::fs::write(path, b"snapshot-bytes").expect("write snapshot file");
        }
        let ptr = dir.join("current-snapshot.json");
        std::fs::write(&ptr, b"{}").expect("write pointer");
        let foreign = dir.join("notes.txt");
        std::fs::write(&foreign, b"not ours").expect("write foreign file");
        let incoming = dir.join(format!("incoming-{}-0.tmp", std::process::id()));
        std::fs::write(&incoming, b"partial").expect("write in-flight partial");

        let in_flight = Arc::new(Mutex::new(std::collections::BTreeSet::new()));
        // A file a concurrent build is still writing (registered in flight)
        // must survive the reap; once its guard drops it is reapable again.
        let building = dir.join("snap-g3-10.bin");
        std::fs::write(&building, b"partial build").expect("write in-flight build");
        let guard = InFlightSnapshot::register(&in_flight, &building);
        // The streaming writer's `.tmp` staging file (snapstream.rs renames it
        // into place) is registered alongside its final path and must likewise
        // survive the reap — it matches the `snap-` prefix, so an unregistered
        // one would be deleted out from under the writer's reopen/rename.
        let staging = dir.join("snap-g3-10.tmp");
        std::fs::write(&staging, b"partial build staging").expect("write staging file");
        let staging_guard = InFlightSnapshot::register(&in_flight, &staging);
        // Likewise an install's promoted-but-unpublished file.
        let promoted = dir.join("snap-installed-g3-11.bin");
        std::fs::write(&promoted, b"promoted").expect("write promoted install");
        let promoted_guard = InFlightSnapshot::register(&in_flight, &promoted);

        reap_superseded_snapshots(&dir, &keep, &in_flight, 0, 0);
        assert!(building.exists(), "an in-flight build is never reaped");
        assert!(
            staging.exists(),
            "an in-flight build's .tmp staging file is never reaped"
        );
        assert!(promoted.exists(), "an unpublished install is never reaped");
        drop(guard);
        drop(staging_guard);
        drop(promoted_guard);
        assert!(
            in_flight
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_empty(),
            "guards deregister on drop"
        );
        reap_superseded_snapshots(&dir, &keep, &in_flight, 0, 0);
        assert!(
            !building.exists(),
            "a superseded build is reaped once published"
        );
        assert!(
            !staging.exists(),
            "a leftover .tmp staging file is reaped once its guard drops"
        );
        assert!(
            !promoted.exists(),
            "a superseded install is reaped once published"
        );

        assert!(keep.exists(), "the current snapshot survives");
        for path in &stale {
            assert!(!path.exists(), "stale artifact reaped: {path:?}");
        }
        assert!(ptr.exists(), "the durable pointer is never reaped");
        assert!(foreign.exists(), "a foreign file is never reaped");
        assert!(
            incoming.exists(),
            "an in-flight receive is never reaped out from under openraft"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn a_build_reap_never_deletes_a_concurrently_published_install() {
        // #1488 review regression for the interleaving: a local build's sweep
        // runs while a follower install has published and returned (dropping
        // its in-flight guard); the build's `keep` names only its OWN file, so
        // without the per-partition snapshot publication lock the sweep deletes
        // the install's file even though `current-snapshot.json` references it
        // — leaving recovery without that snapshot after the covered log is
        // purged. The test drives the exact interleaving deterministically: a
        // barrier parks the build just BEFORE it takes the publication lock,
        // the install publishes and returns (dropping its guard), and only
        // then is the build released into its publish+sweep.
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        engine
            .with(|j| {
                j.apply_command_at(deploy_command(), 1)
                    .expect("deploy applies")
                    .1
                    .blocking_wait();
            })
            .await;
        let mut sm: Arc<PartitionStateMachine> =
            Arc::new(PartitionStateMachine::new_temp(engine.clone(), 0).expect("snapshot dir"));
        let dir = sm.snapshot_dir.clone();

        // The install's snapshot body comes from a throwaway builder on the
        // same engine; its published file is the stale artifact the racing
        // sweep later reaps.
        let mut donor_builder = sm.get_snapshot_builder().await;
        let mut donor = donor_builder.build_snapshot().await.expect("donor build");
        let donor_meta = donor.meta.clone();
        let mut donor_bytes = Vec::new();
        {
            use tokio::io::AsyncReadExt;
            donor
                .snapshot
                .read_to_end(&mut donor_bytes)
                .await
                .expect("read donor snapshot");
        }
        let donor_file = sm
            .current_snapshot
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|s| s.path.clone())
            .expect("the donor build published");
        assert!(
            donor_file.exists(),
            "the donor snapshot is on disk before the race"
        );

        // The build's member is constructed BEFORE the receive starts: a
        // continuation member (shares the receive epoch — recv_idx and the
        // in-flight set — so a later receive is registered for it too), so its
        // construction sweep runs on a dir with no live incoming file.
        let build_engine = engine.clone();
        let build_member = Arc::new(
            sm.new_continuation_for_test(build_engine)
                .expect("continuation snapshot dir"),
        );

        // The receive starts now — registered in flight on the shared set, so
        // the build's publish sweep below cannot delete it mid-stream (the
        // second regression this round covers).
        let mut received = sm
            .begin_receiving_snapshot()
            .await
            .expect("begin receiving snapshot");
        {
            use tokio::io::AsyncWriteExt;
            received
                .write_all(&donor_bytes)
                .await
                .expect("write snapshot body");
            received.flush().await.expect("flush snapshot body");
        }

        // The racing build: parks at the barrier just before its publish.
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let build_barrier = Arc::clone(&barrier);
        let build = tokio::spawn(async move {
            let mut sm = build_member;
            let mut builder = sm.get_snapshot_builder().await;
            builder.test_writer_barrier = Some(build_barrier);
            builder.build_snapshot().await.expect("racing build");
            sm
        });

        // The install publishes and returns while the build is parked before
        // its own publish. Its adoption is skipped: this replica shares the
        // engine whose state the snapshot was captured from, and the
        // checkpoint permit the adoption would take is held by the paused
        // build's own capture path — the race under test is the PUBLISH side
        // (pointer + reap), which runs in full.
        let install_sm = sm.clone();
        let install_meta = donor_meta.clone();
        let install = tokio::spawn(async move {
            install_sm
                .install_snapshot_skip_adoption_for_test(&install_meta, received)
                .await
                .expect("install snapshot");
            install_sm
        });
        let install_sm = install.await.expect("install task");
        let installed = install_sm
            .current_snapshot
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|s| s.path.clone())
            .expect("the install published a current snapshot");
        assert!(
            installed.exists(),
            "the installed snapshot is on disk before the build's sweep"
        );
        assert!(
            !install_sm
                .in_flight_snapshots
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains(&installed),
            "the install's in-flight guard dropped when it returned"
        );

        // Release the build into its publish+sweep: the exact interleaving
        // that used to delete the published install — the build's `keep`
        // names only its own file and the install's guard is gone, so only
        // the publication lock (which serializes the install's publish with
        // this sweep) keeps the pointer's file alive.
        barrier.wait().await;
        let build_sm = build.await.expect("build task");

        // The build is newer, so it wins the pointer; the install's file is
        // reaped as superseded. The invariant under test: the pointer names
        // the build's file and that file is physically present — recovery
        // never references a reaped file.
        let ptr = read_snapshot_ptr(&dir).expect("a durable pointer is published");
        let build_file = build_sm
            .current_snapshot
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|s| s.path.clone())
            .expect("the build published");
        assert_eq!(
            ptr.path, build_file,
            "the durable pointer names the newer build's snapshot"
        );
        assert!(
            ptr.path.exists(),
            "the pointer's snapshot file survives every reap"
        );
        assert!(
            !installed.exists(),
            "the superseded install is reaped once the newer build publishes"
        );
        assert!(
            !donor_file.exists(),
            "the superseded donor snapshot is reaped"
        );
    }

    /// Shared fixture for the publication-race regressions (#1488 review): a
    /// replica with a published donor snapshot, a continuation member to run
    /// the racing build on, and a received (not yet installed) copy of the
    /// donor body.
    async fn publication_race_fixture() -> (
        Arc<PartitionStateMachine>,
        PathBuf,
        SnapshotMeta<NodeId, BasicNode>,
        Arc<PartitionStateMachine>,
        Box<SnapshotFile>,
    ) {
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        engine
            .with(|j| {
                j.apply_command_at(deploy_command(), 1)
                    .expect("deploy applies")
                    .1
                    .blocking_wait();
            })
            .await;
        let mut sm: Arc<PartitionStateMachine> =
            Arc::new(PartitionStateMachine::new_temp(engine.clone(), 0).expect("snapshot dir"));
        let dir = sm.snapshot_dir.clone();
        let mut donor_builder = sm.get_snapshot_builder().await;
        let mut donor = donor_builder.build_snapshot().await.expect("donor build");
        let donor_meta = donor.meta.clone();
        let mut donor_bytes = Vec::new();
        {
            use tokio::io::AsyncReadExt;
            donor
                .snapshot
                .read_to_end(&mut donor_bytes)
                .await
                .expect("read donor snapshot");
        }
        let build_member = Arc::new(
            sm.new_continuation_for_test(engine)
                .expect("continuation snapshot dir"),
        );
        let mut received = sm
            .begin_receiving_snapshot()
            .await
            .expect("begin receiving snapshot");
        {
            use tokio::io::AsyncWriteExt;
            received
                .write_all(&donor_bytes)
                .await
                .expect("write snapshot body");
            received.flush().await.expect("flush snapshot body");
        }
        (sm, dir, donor_meta, build_member, received)
    }

    #[tokio::test]
    async fn a_competing_publisher_waits_for_the_publication_lock() {
        // #1488 review regression: park a build INSIDE the publication lock
        // (pointer + cache published, reap not yet run) and prove a concurrent
        // install cannot publish until the build releases the lock. Removing
        // either `snapshot_publish_lock` acquisition makes the install finish
        // inside the window and fails this test.
        let (sm, dir, donor_meta, build_member, received) = publication_race_fixture().await;
        let reached = Arc::new(tokio::sync::Barrier::new(2));
        let release = Arc::new(tokio::sync::Barrier::new(2));
        let (b_reached, b_release) = (Arc::clone(&reached), Arc::clone(&release));
        let build = tokio::spawn(async move {
            let mut sm = build_member;
            let mut builder = sm.get_snapshot_builder().await;
            builder.test_publish_barrier = Some((b_reached, b_release));
            builder.build_snapshot().await.expect("racing build");
            sm
        });
        reached.wait().await;

        let install_sm = sm.clone();
        let install = tokio::spawn(async move {
            install_sm
                .install_snapshot_skip_adoption_for_test(&donor_meta, received)
                .await
                .expect("install snapshot");
        });
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert!(
            !install.is_finished(),
            "the install must not publish while the build holds the publication lock"
        );
        release.wait().await;
        let _build_sm = build.await.expect("build task");
        install.await.expect("install task");

        let ptr = read_snapshot_ptr(&dir).expect("a durable pointer is published");
        assert!(
            ptr.path.exists(),
            "the pointer's snapshot file survives every reap"
        );
    }

    /// #1664 review: a snapshot build captured BEFORE a divergence latch
    /// trips, released into publication AFTER it, must not publish — the
    /// diverged state can never become the durable boot baseline again.
    #[tokio::test]
    async fn a_build_captured_before_a_divergence_never_publishes_after_it() {
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        engine
            .with(|j| {
                j.apply_command_at(deploy_command(), 1)
                    .expect("deploy applies")
                    .1
                    .blocking_wait();
            })
            .await;
        let mut sm: Arc<PartitionStateMachine> =
            Arc::new(PartitionStateMachine::new_temp(engine.clone(), 0).expect("snapshot dir"));
        let dir = sm.snapshot_dir.clone();
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let mut builder = sm.get_snapshot_builder().await;
        builder.test_writer_barrier = Some(Arc::clone(&barrier));
        let build = tokio::spawn(async move { builder.build_snapshot().await });
        // Divergence latches (and quarantines) while the build is parked.
        let chain = ChainDigest::genesis(1);
        let _ = sm
            .fail_stop_divergence(Divergence {
                index: 1,
                detected_at: 2,
                leader: chain,
                local: chain.fold(1, 0, &[]),
            })
            .await;
        barrier.wait().await;
        let built = build.await.expect("build task");
        assert!(built.is_err(), "a latched divergence refuses publication");
        assert!(
            read_snapshot_ptr(&dir).is_none(),
            "no boot-baseline pointer is published after the latch"
        );
    }

    /// #1691: the divergence latch is crash-durable. A member restarted on a
    /// diverged replica's dir refuses to adopt its local state (a diverged
    /// chain can be self-consistent, so replay verification alone would pass),
    /// and only an authoritative leader snapshot install clears the marker.
    ///
    /// #1691 review (round 4): this runs on an INDEPENDENT durable journal —
    /// reopened from its directory after a deterministic shutdown — so the
    /// boot-time fence is the only thing between the refusal and the diverged
    /// journal (the old fixture shared one in-memory journal between both
    /// state machines, so `fail_stop_divergence` had already fenced the
    /// "restarted" engine before the boot attempt), and the resync's
    /// `checkpoint_base` really publishes the adopted base (an in-memory
    /// journal no-ops it).
    #[tokio::test]
    async fn a_restart_after_a_divergence_refuses_local_state_until_resync() {
        let journal_dir = unique_log_dir("1691-resync");
        std::fs::create_dir_all(&journal_dir).expect("journal dir");
        let snap_dir = journal_dir.join("snapshots");
        let chain = ChainDigest::genesis(1);
        let divergence = Divergence {
            index: 1,
            detected_at: 2,
            leader: chain,
            local: chain.fold(1, 0, &[]),
        };
        // The leader's authoritative snapshot (an in-memory donor), to be
        // "received" by the diverged replica below. Written in the real
        // streaming on-disk format (#1337), the bytes `install_snapshot`
        // actually consumes.
        let donor = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        donor
            .with(|j| {
                j.apply_command_at(deploy_command(), 1)
                    .expect("donor deploy applies")
                    .1
                    .blocking_wait();
            })
            .await;
        let (capture, cold_keys, stores) = donor
            .with(|j| j.streaming_snapshot_parts().expect("donor capture"))
            .await;
        let donor_body = journal_dir.join("leader-snapshot.bin");
        {
            let header = nano_server_storage::seglog::snapshot_envelope_header_line(
                &journal_dir,
                capture.state().snapshot_format_version(),
            )
            .expect("snapshot header");
            nano_server_storage::snapstream::write_streaming_snapshot_from_stores(
                &donor_body,
                &header,
                0,
                None,
                capture,
                &cold_keys,
                stores,
                false,
            )
            .expect("write leader snapshot body");
        }
        let leader_bytes = std::fs::read(&donor_body).expect("read leader snapshot body");
        let leader_meta = SnapshotMeta {
            last_log_id: Some(LogId::new(openraft::CommittedLeaderId::new(1, 1), 7)),
            last_membership: StoredMembership::default(),
            snapshot_id: "leader-7".to_string(),
        };

        // Phase 1: a DURABLE replica applies an entry, detects a divergence,
        // and fail-stops — persisting the marker at its stable journal dir.
        {
            let engine = durable_engine(&journal_dir);
            engine
                .with(|j| {
                    j.apply_command_at(deploy_command(), 1)
                        .expect("deploy applies")
                        .1
                        .blocking_wait();
                })
                .await;
            let sm = PartitionStateMachine::new(
                engine.clone(),
                0,
                snap_dir.clone(),
                Some(journal_dir.clone()),
                0,
                false,
                Arc::new(AtomicU64::new(u64::MAX)),
            )
            .expect("state machine");
            let _ = sm.fail_stop_divergence(divergence.clone()).await;
            assert_eq!(
                read_divergence_marker(&divergence_marker_path(Some(&journal_dir), &snap_dir, 0))
                    .and_then(Result::ok),
                Some(divergence),
                "the divergence is persisted at the stable per-partition dir"
            );
            drop(sm);
            shutdown_engine(engine).await;
        }

        // Phase 2: RESTART over the same durable journal. The reopened journal
        // starts UNFENCED (the fence is in-memory only) — the crash-durable
        // marker is the only thing refusing the boot.
        let engine2 = durable_engine(&journal_dir);
        assert!(
            !engine2.with(|j| j.is_fenced()).await,
            "a reopened journal starts unfenced: only the marker fences the boot"
        );
        let mut restarted = Arc::new(
            PartitionStateMachine::new(
                engine2.clone(),
                0,
                snap_dir.clone(),
                Some(journal_dir.clone()),
                0,
                false,
                Arc::new(AtomicU64::new(u64::MAX)),
            )
            .expect("restarted state machine"),
        );
        assert!(restarted.digest.divergence().is_none());
        let refused = restarted
            .restore_newest_boot_state()
            .await
            .expect_err("a diverged replica must not resume its local state");
        assert!(refused.to_string().contains("#1691"), "{refused}");
        assert!(
            engine2.with(|j| j.is_fenced()).await,
            "a refused boot fences the engine against direct writes"
        );
        assert!(
            engine2
                .with(|j| j.apply_command_at(deploy_command(), 2).map(|_| ()))
                .await
                .is_err(),
            "the fenced journal rejects commands after the refused boot"
        );
        // A corrupt marker still fails closed.
        std::fs::write(
            divergence_marker_path(Some(&journal_dir), &snap_dir, 0),
            b"{not json",
        )
        .expect("corrupt");
        assert!(restarted.restore_newest_boot_state().await.is_err());

        // Phase 3: authoritative leader resync. The install ADOPTS the leader's
        // state over the fence (an authoritative adoption supersedes it) and
        // checkpoints it as the journal's durable recovery base, then durably
        // clears the marker.
        let mut received = restarted
            .begin_receiving_snapshot()
            .await
            .expect("begin receiving snapshot");
        {
            use tokio::io::AsyncWriteExt;
            received
                .write_all(&leader_bytes)
                .await
                .expect("write snapshot body");
            received.flush().await.expect("flush snapshot body");
        }
        restarted
            .install_snapshot(&leader_meta, received)
            .await
            .expect("leader resync installs over the fence");
        assert!(
            read_divergence_marker(&divergence_marker_path(Some(&journal_dir), &snap_dir, 0))
                .is_none(),
            "cleared by resync"
        );
        assert!(
            !engine2.with(|j| j.is_fenced()).await,
            "the adopted authoritative state supersedes the fence"
        );
        // The adopted state serves commands...
        engine2
            .with(|j| {
                let (_, commit) = j
                    .apply_command_at(deploy_command(), 3)
                    .expect("a command applies after the resync");
                commit
            })
            .await
            .wait()
            .await;
        // ...and the journal's recovery base now covers the adopted snapshot:
        // a SECOND restart (another independent reopen) boots clean and still
        // serves commands.
        drop(restarted);
        shutdown_engine(engine2).await;
        let engine3 = durable_engine(&journal_dir);
        assert!(
            !engine3.with(|j| j.is_fenced()).await,
            "the resync left no fence behind"
        );
        let rebooted = PartitionStateMachine::new(
            engine3.clone(),
            0,
            snap_dir.clone(),
            Some(journal_dir.clone()),
            0,
            false,
            Arc::new(AtomicU64::new(u64::MAX)),
        )
        .expect("rebooted state machine");
        rebooted
            .restore_newest_boot_state()
            .await
            .expect("boots after resync");
        engine3
            .with(|j| {
                let (_, commit) = j
                    .apply_command_at(deploy_command(), 4)
                    .expect("a command applies after the second restart");
                commit
            })
            .await
            .wait()
            .await;
        drop(rebooted);
        shutdown_engine(engine3).await;
        let _ = std::fs::remove_dir_all(&journal_dir);
    }

    /// #1691 review: the marker must survive until the leader's state is
    /// ADOPTED and checkpointed. A snapshot published without adoption (the
    /// crash/adoption-failure window) leaves the divergent journal on disk, so
    /// the marker must still fence the next boot.
    #[tokio::test]
    async fn a_resync_interrupted_before_adoption_keeps_the_marker() {
        let (restarted, _dir, leader_meta, diverged, received) = publication_race_fixture().await;
        let chain = ChainDigest::genesis(1);
        let _ = diverged
            .fail_stop_divergence(Divergence {
                index: 1,
                detected_at: 2,
                leader: chain,
                local: chain.fold(1, 0, &[]),
            })
            .await;
        // A recovery-only member (#1701) stays in recovery across it too.
        restarted.recovering.store(true, Ordering::SeqCst);
        restarted
            .install_snapshot_skip_adoption_for_test(&leader_meta, received)
            .await
            .expect("publication without adoption");
        assert!(
            read_divergence_marker(restarted.marker()).is_some(),
            "an unadopted resync must not clear the marker"
        );
        assert!(
            restarted.recovering.load(Ordering::SeqCst),
            "an unadopted resync never leaves recovery mode"
        );
        assert!(restarted.restore_newest_boot_state().await.is_err());
    }

    /// #1691 review: owned journals opened from one `SharedWriter` share a
    /// directory, so the marker (and its staging file) are namespaced by
    /// partition — one partition's divergence never refuses a sibling's boot
    /// and a sibling's resync never clears another partition's fence.
    #[test]
    fn divergence_markers_are_namespaced_by_partition() {
        let dir = MarkerTestDir::new();
        let shared = Some(dir.path());
        let snaps = dir.path().join("unused-snapshots");
        let p0 = divergence_marker_path(shared, &snaps, 0);
        let p1 = divergence_marker_path(shared, &snaps, 1);
        assert_ne!(p0, p1);
        assert_ne!(
            divergence_marker_staging_path(&p0),
            divergence_marker_staging_path(&p1),
            "staging files are namespaced too"
        );
        let chain = ChainDigest::genesis(1);
        let d = Divergence {
            index: 1,
            detected_at: 2,
            leader: chain,
            local: chain.fold(1, 0, &[]),
        };
        persist_divergence_fence(&p0, &d).expect("persist p0");
        assert!(read_divergence_marker(&p1).is_none(), "sibling unaffected");
        clear_divergence_marker(&p1).expect("clear p1");
        assert_eq!(
            read_divergence_marker(&p0).and_then(Result::ok),
            Some(d),
            "a sibling's clear leaves this partition's fence"
        );
    }

    /// #1691 review: every bootstrap constructor resolves the SAME canonical
    /// marker for a partition (anchored at the engine journal's durable dir,
    /// whatever its Raft log/snapshot dir), and a marked journal fails every
    /// one of them closed with a typed, operator-actionable
    /// [`DivergedBootRefused`] — fencing the engine. No marker → normal boot.
    #[tokio::test]
    async fn every_bootstrap_constructor_refuses_a_marked_partition() {
        let journal_dir = unique_log_dir("1691-ctors");
        let raft_dir = unique_log_dir("1691-ctors-raft");
        std::fs::create_dir_all(&journal_dir).expect("journal dir");
        let expected = divergence_marker_path(Some(&journal_dir), Path::new("/ignored"), 0);
        let chain = ChainDigest::genesis(1);
        let d = Divergence {
            index: 1,
            detected_at: 2,
            leader: chain,
            local: chain.fold(1, 0, &[]),
        };
        persist_divergence_fence(&expected, &d).expect("persist marker");

        fn assert_refused(r: anyhow::Result<RaftPartition>, expected: &Path, what: &str) {
            let err = match r {
                Ok(_) => panic!("{what}: a marked partition must not boot"),
                Err(e) => e,
            };
            let refused = err
                .downcast_ref::<DivergedBootRefused>()
                .unwrap_or_else(|| panic!("{what}: untyped refusal: {err:#}"));
            assert_eq!(refused.partition_id, 0, "{what}");
            assert_eq!(refused.marker, expected, "{what}: one canonical marker");
            let msg = refused.to_string();
            assert!(
                msg.contains("partition 0") && msg.contains("Remedy"),
                "{msg}"
            );
        }

        for what in ["single_durable", "member", "fresh_receiver", "single"] {
            let engine = durable_engine(&journal_dir);
            let r = match what {
                "single_durable" => {
                    RaftPartition::bootstrap_single_durable(
                        0,
                        0,
                        "n0".to_string(),
                        engine.clone(),
                        &raft_dir,
                    )
                    .await
                }
                "member" => {
                    RaftPartition::bootstrap_member(
                        0,
                        0,
                        engine.clone(),
                        Arc::new(NullTransport),
                        Some(raft_dir.clone()),
                        false,
                    )
                    .await
                }
                "fresh_receiver" => {
                    RaftPartition::bootstrap_fresh_receiver(
                        0,
                        0,
                        engine.clone(),
                        Arc::new(NullTransport),
                        false,
                    )
                    .await
                }
                _ => RaftPartition::bootstrap_single(0, 0, "n0".to_string(), engine.clone()).await,
            };
            assert_refused(r, &expected, what);
            assert!(
                engine.with(|j| j.is_fenced()).await,
                "{what}: a refused boot fences the engine"
            );
            shutdown_engine(engine).await;
        }

        // No marker → the same durable boot proceeds normally.
        clear_divergence_marker(&expected).expect("clear marker");
        let engine = durable_engine(&journal_dir);
        let part = RaftPartition::bootstrap_single_durable(
            0,
            0,
            "n0".to_string(),
            engine.clone(),
            &raft_dir,
        )
        .await
        .expect("an unmarked partition boots");
        assert!(!engine.with(|j| j.is_fenced()).await);
        part.raft.shutdown().await.ok();
        drop(part);
        shutdown_engine(engine).await;
        let _ = std::fs::remove_dir_all(&journal_dir);
        let _ = std::fs::remove_dir_all(&raft_dir);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn compact_to_applied_forces_an_empty_replica_onto_the_snapshot() {
        // #2241: after the owner compacts its (legacy) log, an empty replica
        // cannot replay that log from index 1 — it must install the snapshot.
        use crate::raft_net::LocalCluster;
        let cluster = LocalCluster::default();
        let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
        let leader_engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let leader =
            RaftPartition::bootstrap_member(0, 0, leader_engine, transport.clone(), None, false)
                .await
                .expect("boot leader");
        cluster.register(0, 0, leader.raft.clone());
        let mut members = BTreeMap::new();
        members.insert(0, BasicNode::new("local-0"));
        leader.initialize(members).await.expect("form group");
        assert!(
            wait_until(3_000, || leader.raft.metrics().borrow().current_leader
                == Some(0))
            .await,
            "leader elected"
        );
        leader
            .propose(deploy_command(), 1_000)
            .await
            .expect("deploy");
        let applied = leader.compaction_indices().0;
        assert!(applied > 0);
        let compacted = leader.compact_to_applied(5_000).await.expect("compact");
        assert_eq!(compacted, applied);
        assert!(
            leader
                .raft
                .metrics()
                .borrow()
                .purged
                .is_some_and(|p| p.index >= applied),
            "the log is purged through the applied index"
        );

        let follower_engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let follower =
            RaftPartition::bootstrap_member(1, 0, follower_engine, transport.clone(), None, true)
                .await
                .expect("boot follower");
        cluster.register(0, 1, follower.raft.clone());
        leader
            .add_learner(1, BasicNode::new("local-1"))
            .await
            .expect("add learner");
        assert!(
            wait_until(10_000, || follower
                .raft
                .metrics()
                .borrow()
                .snapshot
                .is_some_and(|s| s.index >= applied))
            .await,
            "the empty replica catches up through the owner's snapshot"
        );
        leader.raft.shutdown().await.ok();
        follower.raft.shutdown().await.ok();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn compact_to_applied_publishes_a_fresh_snapshot_over_a_same_index_one() {
        // #2241: an existing snapshot can already sit at the applied index yet
        // lack state that never advanced the Raft index (legacy deployments).
        // Compaction must wait for a NEW build to be published, not return as
        // soon as the old snapshot's index matches.
        let transport: Arc<dyn RaftTransport> = Arc::new(NullTransport);
        let leader = RaftPartition::bootstrap_member(
            0,
            0,
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            transport,
            None,
            false,
        )
        .await
        .expect("boot");
        let mut members = BTreeMap::new();
        members.insert(0, BasicNode::new("local-0"));
        leader.initialize(members).await.expect("form group");
        assert!(
            wait_until(3_000, || leader.raft.metrics().borrow().current_leader
                == Some(0))
            .await,
            "leader elected"
        );
        leader
            .propose(deploy_command(), 1_000)
            .await
            .expect("deploy");
        let applied = leader.compaction_indices().0;
        leader.raft.trigger().snapshot().await.expect("snapshot");
        assert!(
            wait_until(5_000, || leader.compaction_indices().1 >= applied).await,
            "a same-index snapshot exists before compaction"
        );
        let builds_before = leader.published_builds.load(Ordering::SeqCst);
        assert_eq!(leader.compaction_indices().0, applied, "no new entries");
        leader.compact_to_applied(5_000).await.expect("compact");
        assert!(
            leader.published_builds.load(Ordering::SeqCst) > builds_before,
            "compaction returned before a fresh snapshot was published"
        );
        leader.raft.shutdown().await.ok();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_held_member_replicates_nothing_until_released() {
        // #2241: a legacy partition-0 owner is booted with outbound replication
        // held, so a resyncing replica cannot replay its legacy log before it
        // is compacted; once compacted and released the replica installs the
        // snapshot.
        use crate::raft_net::LocalCluster;
        let cluster = LocalCluster::default();
        let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
        let leader = RaftPartition::bootstrap_member_held(
            0,
            0,
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            transport.clone(),
            None,
            false,
        )
        .await
        .expect("boot leader");
        assert!(!leader.outbound_released());
        cluster.register(0, 0, leader.raft.clone());
        let mut members = BTreeMap::new();
        members.insert(0, BasicNode::new("local-0"));
        leader.initialize(members).await.expect("form group");
        assert!(
            wait_until(3_000, || leader.raft.metrics().borrow().current_leader
                == Some(0))
            .await,
            "leader elected"
        );
        leader
            .propose(deploy_command(), 1_000)
            .await
            .expect("deploy");
        let follower = RaftPartition::bootstrap_member(
            1,
            0,
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            transport.clone(),
            None,
            true,
        )
        .await
        .expect("boot follower");
        cluster.register(0, 1, follower.raft.clone());
        leader
            .add_learner(1, BasicNode::new("local-1"))
            .await
            .expect("add learner");
        assert!(
            !wait_until(1_000, || follower
                .raft
                .metrics()
                .borrow()
                .last_log_index
                .is_some())
            .await,
            "a held member must not ship any log entry"
        );
        let applied = leader.compact_to_applied(5_000).await.expect("compact");
        leader.release_outbound().await.expect("release");
        assert!(
            wait_until(10_000, || follower
                .raft
                .metrics()
                .borrow()
                .snapshot
                .is_some_and(|s| s.index >= applied))
            .await,
            "the released replica catches up through the owner's snapshot"
        );
        leader.raft.shutdown().await.ok();
        follower.raft.shutdown().await.ok();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn compact_to_applied_on_a_rebooted_durable_member_covers_its_whole_log() {
        // #2241: a restarted durable member re-applies its persisted (legacy)
        // log asynchronously after boot. Compacting at once must wait for that,
        // never report Ok(0) over an uncompacted log the caller then marks done.
        let raft_dir = unique_log_dir("2241-reboot-compact-raft");
        let transport: Arc<dyn RaftTransport> = Arc::new(NullTransport);
        let first = RaftPartition::bootstrap_member(
            0,
            0,
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            transport.clone(),
            Some(raft_dir.clone()),
            false,
        )
        .await
        .expect("boot");
        let mut members = BTreeMap::new();
        members.insert(0, BasicNode::new("local-0"));
        first.initialize(members).await.expect("form group");
        assert!(
            wait_until(3_000, || first.raft.metrics().borrow().current_leader
                == Some(0))
            .await,
            "leader elected"
        );
        first
            .propose(deploy_command(), 1_000)
            .await
            .expect("deploy");
        let last_log = first.raft.metrics().borrow().last_log_index.unwrap_or(0);
        assert!(last_log > 0);
        first.raft.shutdown().await.ok();
        drop(first);

        // Reboot the pre-initialized durable group and compact immediately.
        let rebooted = RaftPartition::bootstrap_member(
            0,
            0,
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            transport,
            Some(raft_dir.clone()),
            false,
        )
        .await
        .expect("reboot");
        let compacted = rebooted.compact_to_applied(10_000).await.expect("compact");
        assert!(
            compacted >= last_log,
            "compaction covers the whole persisted log: {compacted} < {last_log}"
        );
        assert!(
            rebooted
                .raft
                .metrics()
                .borrow()
                .purged
                .is_some_and(|p| p.index >= last_log),
            "the legacy log is purged, so no replica can replay it"
        );
        rebooted.raft.shutdown().await.ok();
        let _ = std::fs::remove_dir_all(&raft_dir);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn compact_to_applied_on_a_rebooted_member_with_an_uncommitted_suffix_succeeds() {
        // #2241: a multi-voter durable log can retain an uncommitted suffix
        // that startup replay never applies. Compaction must target the
        // committed index, not the last log index, or the held legacy owner
        // times out and is retired on every boot.
        let raft_dir = unique_log_dir("2241-uncommitted-suffix-raft");
        let transport: Arc<dyn RaftTransport> = Arc::new(NullTransport);
        let first = RaftPartition::bootstrap_member(
            0,
            0,
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            transport.clone(),
            Some(raft_dir.clone()),
            false,
        )
        .await
        .expect("boot");
        let mut members = BTreeMap::new();
        members.insert(0, BasicNode::new("local-0"));
        first.initialize(members).await.expect("form group");
        assert!(
            wait_until(3_000, || first.raft.metrics().borrow().current_leader
                == Some(0))
            .await,
            "leader elected"
        );
        first
            .propose(deploy_command(), 1_000)
            .await
            .expect("deploy");
        // Add an unreachable voter: the joint-config entry is appended but can
        // never commit (node 1 never acks), leaving an uncommitted suffix.
        first
            .raft
            .add_learner(1, BasicNode::new("local-1"), false)
            .await
            .expect("add learner");
        let raft = first.raft.clone();
        let change = tokio::spawn(async move {
            let voters: std::collections::BTreeSet<u64> = [0, 1].into_iter().collect();
            raft.change_membership(voters, false).await
        });
        let committed_before = first
            .raft
            .with_raft_state(|st| st.committed.map(|l| l.index).unwrap_or(0))
            .await
            .expect("state");
        assert!(
            wait_until(3_000, || first
                .raft
                .metrics()
                .borrow()
                .last_log_index
                .unwrap_or(0)
                > committed_before)
            .await,
            "an uncommitted suffix exists"
        );
        let last_log = first.raft.metrics().borrow().last_log_index.unwrap_or(0);
        change.abort();
        first.raft.shutdown().await.ok();
        drop(first);

        let rebooted = RaftPartition::bootstrap_member(
            0,
            0,
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            transport,
            Some(raft_dir.clone()),
            false,
        )
        .await
        .expect("reboot");
        let compacted = rebooted
            .compact_to_applied(5_000)
            .await
            .expect("compaction must not wait for the uncommitted suffix");
        assert!(
            compacted >= committed_before && compacted < last_log,
            "compacted through the committed prefix only: {compacted} (committed \
             {committed_before}, last log {last_log})"
        );
        rebooted.raft.shutdown().await.ok();
        let _ = std::fs::remove_dir_all(&raft_dir);
    }

    /// #1701: a divergence-marked partition heals ITSELF through the public
    /// recovery bootstrap constructor — no operator wipe. The recovery member
    /// starts fenced and empty, refuses log entries, and accepts only the
    /// leader's snapshot; once that is adopted + checkpointed the marker is
    /// cleared, the fence lifted, and the member applies the leader's log as a
    /// normal replica.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_marked_partition_self_heals_from_the_leader_snapshot() {
        use crate::raft_net::LocalCluster;
        let journal_dir = unique_log_dir("1701-heal");
        std::fs::create_dir_all(&journal_dir).expect("journal dir");
        let marker = divergence_marker_path(Some(&journal_dir), Path::new("/ignored"), 0);

        let cluster = LocalCluster::default();
        let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
        // Leader: a sole voter that commits, snapshots and PURGES its log, so a
        // returning replica can only catch up from the snapshot.
        let leader_engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let leader =
            RaftPartition::bootstrap_member(0, 0, leader_engine, transport.clone(), None, false)
                .await
                .expect("boot leader");
        cluster.register(0, 0, leader.raft.clone());
        let mut members = BTreeMap::new();
        members.insert(0, BasicNode::new("local-0"));
        leader.initialize(members).await.expect("form group");
        assert!(
            wait_until(3_000, || leader.raft.metrics().borrow().current_leader
                == Some(0))
            .await,
            "leader elected"
        );
        leader
            .propose(deploy_command(), 1_000)
            .await
            .expect("deploy");
        let applied = leader
            .raft
            .metrics()
            .borrow()
            .last_applied
            .expect("leader applied");
        leader.raft.trigger().snapshot().await.expect("snapshot");
        assert!(
            wait_until(5_000, || leader
                .raft
                .metrics()
                .borrow()
                .snapshot
                .is_some_and(|s| s.index >= applied.index))
            .await,
            "leader snapshot built"
        );
        leader
            .raft
            .trigger()
            .purge_log(applied.index)
            .await
            .expect("purge");
        assert!(
            wait_until(5_000, || leader.raft.metrics().borrow().purged.is_some()).await,
            "leader log purged"
        );

        // The diverged replica: a durable journal carrying LOCAL state, plus
        // the crash-durable marker a fail-stop left behind.
        let engine = durable_engine(&journal_dir);
        engine
            .with(|j| {
                j.apply_command_at(deploy_command(), 1)
                    .expect("local deploy applies")
                    .1
                    .blocking_wait();
            })
            .await;
        let chain = ChainDigest::genesis(1);
        persist_divergence_fence(
            &marker,
            &Divergence {
                index: 1,
                detected_at: 2,
                leader: chain,
                local: chain.fold(1, 0, &[]),
            },
        )
        .expect("persist marker");
        // Every NORMAL constructor still refuses it (#1691).
        let refused =
            RaftPartition::bootstrap_fresh_receiver(1, 0, engine.clone(), transport.clone(), true)
                .await
                .err()
                .expect("a fresh receiver refuses a marked partition");
        assert!(refused.downcast_ref::<DivergedBootRefused>().is_some());

        // The server's receiver path heals instead of refusing.
        let recovering = RaftPartition::bootstrap_receiver_healing(
            1,
            0,
            engine.clone(),
            transport.clone(),
            true,
        )
        .await
        .expect("the recovery receiver boots a marked partition");
        assert!(recovering.is_recovering());
        assert!(
            engine.with(|j| j.is_fenced()).await,
            "local state is fenced until the snapshot is adopted"
        );
        assert!(
            engine
                .with(|j| j.apply_command_at(deploy_command(), 2).map(|_| ()))
                .await
                .is_err(),
            "the known-diverged journal is never extended"
        );
        cluster.register(0, 1, recovering.raft.clone());
        leader
            .add_learner(1, BasicNode::new("local-1"))
            .await
            .expect("add learner");

        assert!(
            wait_until(10_000, || !recovering.is_recovering()).await,
            "the recovery member adopts the leader's snapshot"
        );
        assert!(read_divergence_marker(&marker).is_none(), "marker cleared");
        assert!(!engine.with(|j| j.is_fenced()).await, "fence lifted");
        assert!(!recovering.is_shutdown());

        // It now continues as a normal replica, applying the leader's log.
        leader
            .propose(deploy_command(), 2_000)
            .await
            .expect("deploy 2");
        let target = leader
            .raft
            .metrics()
            .borrow()
            .last_applied
            .expect("applied")
            .index;
        assert!(
            wait_until(5_000, || recovering
                .raft
                .metrics()
                .borrow()
                .last_applied
                .is_some_and(|l| l.index >= target))
            .await,
            "the healed member applies entries after the resync"
        );
        assert!(!recovering.is_shutdown());

        leader.raft.shutdown().await.ok();
        recovering.raft.shutdown().await.ok();
        drop(recovering);
        shutdown_engine(engine).await;
        let _ = std::fs::remove_dir_all(&journal_dir);
    }

    /// #1701: a recovery-only member refuses every log entry BEFORE touching
    /// the engine (local state is never extended), and the recovery
    /// constructor refuses — without fencing — a partition that has no marker.
    #[tokio::test]
    async fn a_recovery_member_refuses_entries_and_needs_a_marker() {
        let journal_dir = unique_log_dir("1701-refuse");
        std::fs::create_dir_all(&journal_dir).expect("journal dir");
        let engine = durable_engine(&journal_dir);
        let err = RaftPartition::bootstrap_recovery_receiver(
            0,
            0,
            engine.clone(),
            Arc::new(NullTransport),
            false,
        )
        .await
        .err()
        .expect("no marker, no recovery boot");
        assert!(err.to_string().contains("no divergence marker"), "{err}");
        assert!(
            !engine.with(|j| j.is_fenced()).await,
            "a healthy partition is never fenced by a refused recovery boot"
        );

        // State-machine level: a recovering member refuses an entry apply
        // and the engine is not touched (no instance is deployed).
        let sm = Arc::new(PartitionStateMachine::new_temp(engine.clone(), 0).expect("sm"));
        sm.recovering.store(true, Ordering::SeqCst);
        let before = engine.with(|j| j.raft_applied()).await;
        let r = apply_entry(&sm, 1, vec![ReplicatedCommand::new(deploy_command(), 1)]).await;
        assert!(r.is_err(), "a recovery member refuses entries");
        assert_eq!(engine.with(|j| j.raft_applied()).await, before);
        assert!(sm.inner.lock().expect("meta").last_applied.is_none());
        drop(sm);
        shutdown_engine(engine).await;
        let _ = std::fs::remove_dir_all(&journal_dir);
    }

    /// The divergence gate runs BEFORE any fallible bootstrap setup (#1691
    /// review): with a valid marker AND an unusable snapshot directory (a
    /// regular file where `create_dir_all` must fail), every constructor still
    /// refuses with the typed [`DivergedBootRefused`] and fences the engine —
    /// a snapshot-setup failure must never abort the boot before the
    /// known-diverged journal is fenced.
    #[tokio::test]
    async fn a_marked_partition_is_fenced_even_when_snapshot_setup_fails() {
        let journal_dir = unique_log_dir("1691-fence-before-setup");
        let raft_dir = unique_log_dir("1691-fence-before-setup-raft");
        std::fs::create_dir_all(&journal_dir).expect("journal dir");
        let marker = divergence_marker_path(Some(&journal_dir), Path::new("/ignored"), 0);
        let chain = ChainDigest::genesis(1);
        let d = Divergence {
            index: 1,
            detected_at: 2,
            leader: chain,
            local: chain.fold(1, 0, &[]),
        };
        persist_divergence_fence(&marker, &d).expect("persist marker");

        // An unusable snapshot/log dir: a regular FILE, so `create_dir_all` and
        // the log-store open both fail on it.
        let blocker = unique_log_dir("1691-fence-before-setup-blocker");
        std::fs::write(&blocker, b"not a dir").expect("blocker file");

        for what in ["single_durable", "member", "fresh_receiver", "single"] {
            let engine = durable_engine(&journal_dir);
            let r = match what {
                "single_durable" => {
                    RaftPartition::bootstrap_single_durable(
                        0,
                        0,
                        "n0".to_string(),
                        engine.clone(),
                        &blocker,
                    )
                    .await
                }
                "member" => {
                    RaftPartition::bootstrap_member(
                        0,
                        0,
                        engine.clone(),
                        Arc::new(NullTransport),
                        Some(blocker.clone()),
                        false,
                    )
                    .await
                }
                "fresh_receiver" => {
                    RaftPartition::bootstrap_fresh_receiver(
                        0,
                        0,
                        engine.clone(),
                        Arc::new(NullTransport),
                        false,
                    )
                    .await
                }
                _ => RaftPartition::bootstrap_single(0, 0, "n0".to_string(), engine.clone()).await,
            };
            let err = match r {
                Ok(_) => panic!("{what}: a marked partition must not boot"),
                Err(e) => e,
            };
            let refused = err
                .downcast_ref::<DivergedBootRefused>()
                .unwrap_or_else(|| {
                    panic!("{what}: the gate must fire before setup fails: {err:#}")
                });
            assert_eq!(refused.partition_id, 0, "{what}");
            assert_eq!(refused.marker, marker, "{what}: one canonical marker");
            assert!(
                engine.with(|j| j.is_fenced()).await,
                "{what}: a known-diverged journal is fenced even when snapshot setup would fail"
            );
            shutdown_engine(engine).await;
        }

        let _ = std::fs::remove_dir_all(&journal_dir);
        let _ = std::fs::remove_dir_all(&raft_dir);
        let _ = std::fs::remove_file(&blocker);
    }

    /// A per-test scratch dir under the system temp dir, removed on drop.
    struct MarkerTestDir(PathBuf);
    impl MarkerTestDir {
        fn new() -> Self {
            static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            let p = std::env::temp_dir().join(format!(
                "nano-marker-test-{}-{}",
                std::process::id(),
                N.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            ));
            std::fs::create_dir_all(&p).expect("mkdir");
            Self(p)
        }
        fn path(&self) -> &Path {
            &self.0
        }
    }
    impl Drop for MarkerTestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// #1691 review: marker publication failure still leaves a durable fence
    /// (an empty fallback marker) that refuses the next boot.
    #[test]
    fn a_failed_marker_publication_still_fences_the_boot() {
        let dir = MarkerTestDir::new();
        let chain = ChainDigest::genesis(1);
        let d = Divergence {
            index: 1,
            detected_at: 2,
            leader: chain,
            local: chain.fold(1, 0, &[]),
        };
        // A directory squatting the tmp path makes the detailed write fail.
        let marker = divergence_marker_path(Some(dir.path()), dir.path(), 0);
        std::fs::create_dir(divergence_marker_staging_path(&marker)).expect("squat tmp");
        assert!(persist_divergence_fence(&marker, &d).is_err());
        assert!(
            matches!(read_divergence_marker(&marker), Some(Err(_))),
            "the fallback marker fails closed"
        );
    }

    /// #1691 review: a marker lookup error is not "absent".
    #[test]
    fn a_marker_lookup_error_fails_closed() {
        let dir = MarkerTestDir::new();
        let file = dir.path().join("not-a-dir");
        std::fs::write(&file, b"x").expect("file");
        // `<file>/divergence-marker-p0.json` → ENOTDIR, not NotFound.
        let under_file = divergence_marker_path(Some(&file), &file, 0);
        assert!(matches!(read_divergence_marker(&under_file), Some(Err(_))));
        let marker = divergence_marker_path(Some(dir.path()), dir.path(), 0);
        assert!(read_divergence_marker(&marker).is_none());
        clear_divergence_marker(&marker).expect("absent clear still syncs");
    }

    /// #1664 review: a divergence quarantine keeps BOTH the pointer and the
    /// snapshot body it names, and neither is reclaimed by the next
    /// constructor sweep on the same durable dir (forensics retention).
    #[tokio::test]
    async fn a_quarantined_snapshot_survives_the_next_constructor_sweep() {
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        engine
            .with(|j| {
                j.apply_command_at(deploy_command(), 1)
                    .expect("deploy applies")
                    .1
                    .blocking_wait();
            })
            .await;
        let sm: Arc<PartitionStateMachine> =
            Arc::new(PartitionStateMachine::new_temp(engine.clone(), 0).expect("snapshot dir"));
        let dir = sm.snapshot_dir.clone();
        let mut builder = Arc::clone(&sm).get_snapshot_builder().await;
        builder.build_snapshot().await.expect("build publishes");
        let body = read_snapshot_ptr(&dir).expect("pointer published").path;
        let body_name = body
            .file_name()
            .and_then(|n| n.to_str())
            .expect("body name")
            .to_owned();
        let chain = ChainDigest::genesis(1);
        let _ = sm
            .fail_stop_divergence(Divergence {
                index: 1,
                detected_at: 7,
                leader: chain,
                local: chain.fold(1, 0, &[]),
            })
            .await;
        drop(sm);
        // The next member on the same dir runs the constructor sweep.
        let next = PartitionStateMachine::new(
            engine.clone(),
            0,
            dir.clone(),
            None,
            0,
            false,
            Arc::new(AtomicU64::new(u64::MAX)),
        )
        .expect("next member");
        assert!(
            read_snapshot_ptr(&dir).is_none(),
            "no live baseline remains"
        );
        assert!(
            dir.join(quarantined_name(7, "current-snapshot.json"))
                .is_file(),
            "the quarantined pointer is retained"
        );
        assert!(
            dir.join(quarantined_name(7, &body_name)).is_file(),
            "the quarantined body survives the constructor sweep"
        );
        assert!(!body.exists(), "the body left the reclaimable namespace");
        drop(next);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn an_older_build_never_regresses_a_newer_installed_snapshot() {
        // #1488 review regression: a build captured at index N reaches
        // publication after an install at M > N published. The build must not
        // replace the pointer/cache nor reap the installed file (OpenRaft may
        // already purge through M); it hands back the newer snapshot instead.
        let (sm, dir, donor_meta, _build_member, received) = publication_race_fixture().await;
        let mut newer_meta = donor_meta.clone();
        // The donor build captured no applied log id (None); any Some(..) is
        // strictly newer than both it and the racing build's capture.
        newer_meta.last_log_id = Some(LogId::new(openraft::CommittedLeaderId::new(1, 0), 100));
        newer_meta.snapshot_id = format!("{}-newer", newer_meta.snapshot_id);

        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let build_barrier = Arc::clone(&barrier);
        // Build on the SAME state machine the install publishes to: the
        // non-regression check reads its published-snapshot cache. Capture
        // the builder BEFORE spawning/installing so it deterministically
        // records the pre-install (older) applied index.
        let mut build_sm = sm.clone();
        let mut builder = build_sm.get_snapshot_builder().await;
        builder.test_writer_barrier = Some(build_barrier);
        let build =
            tokio::spawn(async move { builder.build_snapshot().await.expect("racing build") });

        sm.install_snapshot_skip_adoption_for_test(&newer_meta, received)
            .await
            .expect("install snapshot");
        let installed = sm
            .current_snapshot
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|s| s.path.clone())
            .expect("the install published");

        barrier.wait().await;
        let built = build.await.expect("build task");
        assert_eq!(
            built.meta.last_log_id, newer_meta.last_log_id,
            "the stale build hands back the newer published snapshot"
        );
        let ptr = read_snapshot_ptr(&dir).expect("a durable pointer is published");
        assert_eq!(ptr.path, installed, "the pointer never regresses");
        assert!(
            installed.exists(),
            "the newer installed snapshot is never reaped"
        );
        let current = sm
            .current_snapshot
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|s| s.meta.last_log_id);
        assert_eq!(
            current,
            Some(newer_meta.last_log_id),
            "the cache never regresses"
        );
    }

    #[test]
    fn snapshot_alert_threshold_defaults_positive() {
        // #1488: the alert threshold helper. The env var is read per call; the
        // test env never sets it, so this asserts the documented default (1 GiB,
        // ~2000x the healthy per-partition snapshot size observed in the #100
        // soak) — high enough that ordinary growth never pages, low enough that
        // a multi-GB follower blowup fires immediately.
        assert_eq!(
            snapshot_alert_bytes_threshold(),
            1024 * 1024 * 1024,
            "the default alert ceiling is 1 GiB"
        );
    }

    #[tokio::test]
    async fn install_snapshot_publishes_size_metric_and_reaps_superseded_files() {
        // #1488 end-to-end at the state-machine surface: a follower installing a
        // snapshot publishes the per-partition/per-replica size series AND
        // promptly reaps the superseded snapshot files already in its dir.
        let src = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        src.with(|j| {
            j.apply_command_at(deploy_command(), 1)
                .expect("deploy applies")
                .1
                .blocking_wait();
        })
        .await;
        let mut src_sm: Arc<PartitionStateMachine> =
            Arc::new(PartitionStateMachine::new_temp(src.clone(), 0).expect("snapshot dir"));
        let mut builder = src_sm.get_snapshot_builder().await;
        let snap = builder.build_snapshot().await.expect("build snapshot");
        let mut reader = snap.snapshot;
        let mut bytes = Vec::new();
        {
            use tokio::io::AsyncReadExt;
            reader
                .read_to_end(&mut bytes)
                .await
                .expect("read snapshot body");
        }

        // The follower: an empty replica whose snapshot dir already holds a
        // superseded artifact (as a lagging follower's would after earlier
        // installs / crashed receives). Its replica label is unique to this
        // test, so neither the source build's `{node="0"}` series nor any
        // parallel test can satisfy (or clobber) the destination assertion.
        const DST_NODE: NodeId = 1_488_550_001;
        let dst = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let mut dst_sm: Arc<PartitionStateMachine> = Arc::new(
            PartitionStateMachine::new(
                dst.clone(),
                0,
                PartitionStateMachine::temp_snapshot_dir(0),
                None,
                DST_NODE,
                false,
                Arc::new(AtomicU64::new(u64::MAX)),
            )
            .expect("snapshot dir"),
        );
        let series =
            format!("nanobpm_raft_snapshot_file_bytes{{node=\"{DST_NODE}\",partition=\"0\"}}");
        assert!(
            !crate::metrics::gather().contains(&series),
            "the destination series must be absent before install"
        );
        let stale = dst_sm.snapshot_dir.join("snap-g1-1.bin");
        std::fs::write(&stale, b"stale").expect("write stale snapshot");

        let mut received = dst_sm
            .begin_receiving_snapshot()
            .await
            .expect("begin receiving snapshot");
        {
            use tokio::io::AsyncWriteExt;
            received
                .write_all(&bytes)
                .await
                .expect("write snapshot body");
            received.flush().await.expect("flush snapshot body");
        }
        dst_sm
            .install_snapshot(&snap.meta, received)
            .await
            .expect("install snapshot");

        // The superseded file is reaped promptly, the installed snapshot is the
        // only one left, and the per-partition/per-replica gauge carries the
        // installed file's size for this replica.
        assert!(
            !stale.exists(),
            "the superseded snapshot was reaped at install time"
        );
        let remaining: Vec<_> = std::fs::read_dir(&dst_sm.snapshot_dir)
            .expect("list snapshot dir")
            .flatten()
            .filter_map(|e| {
                e.file_name()
                    .to_str()
                    .map(str::to_owned)
                    .filter(|n| n.starts_with("snap-"))
            })
            .collect();
        assert_eq!(
            remaining.len(),
            1,
            "exactly the installed snapshot remains, got {remaining:?}"
        );
        let gauge = crate::metrics::gather();
        let expected = format!("{series} {}", bytes.len());
        assert!(
            gauge.contains(&expected),
            "the per-replica size series is published ({expected}):\n{gauge}"
        );
    }

    #[test]
    fn snapshot_build_concurrency_defaults_and_floors() {
        // Env-free default is 2 concurrent builds (steady-state co-hosted partitions
        // rarely coincide thanks to the jitter, so a small cap is unobtrusive).
        // The env var is read at process start via the OnceLock, so here we only
        // assert the pure default + floor of the helper.
        let c = snapshot_build_concurrency();
        assert!(c >= 1, "concurrency must be floored at 1, got {c}");
        // The semaphore is sized from the same helper, so it always has >=1 permit
        // (acquire_many(concurrency) for the exclusive recovery path can succeed).
        // Probe a freshly constructed one: the process-global instance is shared
        // with concurrently running tests whose snapshot builds hold its permits,
        // so its *available* count is not a capacity measure.
        assert_eq!(new_snapshot_build_sem().available_permits(), c as usize);
    }

    #[test]
    fn snapshot_recovery_engages_on_large_sm_not_small() {
        use std::time::Duration;
        let thresh = snapshot_recovery_bytes_threshold();
        assert!(thresh > 0, "recovery byte threshold must be positive");

        // A lean steady-state snapshot (well under the threshold) leaves the
        // build-concurrency limiter + cadence stretch disengaged.
        crate::metrics::observe_snapshot_build(Duration::ZERO, Duration::ZERO, 1024);
        assert!(
            !snapshot_recovery_engaged(),
            "small SM ({} bytes) must not engage recovery gating (threshold {thresh})",
            crate::metrics::last_snapshot_bytes(),
        );

        // A large resident SM (a returning owner draining a deep reclaim backlog)
        // crosses the threshold and engages both fixes.
        crate::metrics::observe_snapshot_build(Duration::ZERO, Duration::ZERO, thresh + 1);
        assert!(
            snapshot_recovery_engaged(),
            "large SM ({} bytes) must engage recovery gating (threshold {thresh})",
            crate::metrics::last_snapshot_bytes(),
        );

        // Reset the process-global gauge so we don't perturb other tests.
        crate::metrics::observe_snapshot_build(Duration::ZERO, Duration::ZERO, 0);
    }

    #[test]
    fn snapshot_jitter_is_bounded_centered_and_desynchronizes_partitions() {
        let base = 5000u64;
        let pct = 25u64;
        let range = base * pct / 100; // ±1250

        // Bounded: every partition stays within ± range of the base.
        let vals: Vec<u64> = (0..12)
            .map(|p| jitter_snapshot_logs(base, pct, p))
            .collect();
        for (p, &v) in vals.iter().enumerate() {
            assert!(
                v >= base - range && v <= base + range,
                "partition {p} jittered to {v}, outside [{}, {}]",
                base - range,
                base + range
            );
        }

        // Deterministic: same inputs → same output.
        assert_eq!(vals[3], jitter_snapshot_logs(base, pct, 3));

        // Desynchronizes: the 12 co-hosted partitions do not all share one
        // threshold — the whole point of the jitter. Expect a wide spread.
        let mut sorted = vals.clone();
        sorted.sort_unstable();
        sorted.dedup();
        assert!(
            sorted.len() >= 10,
            "expected the 12 partitions to spread across distinct thresholds, got {sorted:?}"
        );

        // Roughly centered: the mean offset should be near zero, not skewed to
        // one side (which would defeat the "average cadence unchanged" property).
        let sum: i64 = vals.iter().map(|&v| v as i64 - base as i64).sum();
        let mean = sum / vals.len() as i64;
        assert!(
            mean.abs() < range as i64 / 2,
            "jitter mean {mean} too skewed"
        );

        // pct == 0 disables jitter for an exact, test-pinnable base.
        for p in 0..12 {
            assert_eq!(jitter_snapshot_logs(base, 0, p), base);
        }

        // Never returns 0 even with an absurdly small base (openraft would reject
        // a zero snapshot threshold).
        assert!(jitter_snapshot_logs(1, 90, 7) >= 1);
    }

    #[test]
    fn creation_and_activation_are_low_priority_intake() {
        use std::collections::BTreeMap;
        // Fresh demand entering the system — process creation AND job activation
        // (a poll) — takes the low-priority lane. Putting activation on the high
        // lane lets a flood of empty polls from idle workers starve creation,
        // which is exactly what Zeebe avoids by NOT whitelisting JobBatch.ACTIVATE.
        assert!(is_creation_intake(&Command::CreateInstance {
            process_id: "p".into(),
            variables: BTreeMap::new(),
            tags: vec![],
            business_id: None,
            process_definition_key: None,
            version: None,
        }));
        assert!(is_creation_intake(&Command::activate_jobs(
            "t", "w", 1, 1, 0
        )));
        // #932: conditional-start evaluation creates instances — creation intake.
        assert!(is_creation_intake(
            &Command::EvaluateConditionalStartEvents {
                variables: BTreeMap::new(),
                process_definition_key: None,
            }
        ));

        // The drain / progress path (finalization, cancellation, maintenance)
        // takes the high-priority lane; its volume is bounded by low-lane
        // admission, so it can never permanently starve a create.
        assert!(!is_creation_intake(&Command::complete_job_with(
            1,
            BTreeMap::new()
        )));
        assert!(!is_creation_intake(&Command::fail_job(1, 0, "e")));
        assert!(!is_creation_intake(&Command::ExpireJobs { now: 0 }));
        assert!(!is_creation_intake(&Command::TriggerTimers { now: 0 }));
        assert!(!is_creation_intake(&Command::cancel_instance(1)));
        assert!(!is_creation_intake(&deploy_command()));
    }

    /// #1574 review: the lifecycle guard a member-bound engine op takes must
    /// survive CANCELLATION of the calling future. The orphan drainer/watcher
    /// run under a shutdown `select!`; if the stop branch wins after the actor
    /// callback was queued, the outer future is dropped — the guard must live
    /// in the QUEUED CLOSURE so the queued update still finishes under the
    /// shared hold, and retirement's exclusive lock waits for it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cancelled_member_engine_op_holds_its_guard_until_the_job_runs() {
        use std::sync::mpsc;
        use std::time::Duration;

        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let epoch = engine.lifecycle_epoch();
        let (entered_tx, entered_rx) = mpsc::channel::<()>();
        let (release_tx, release_rx) = mpsc::channel::<()>();

        // Occupy the actor with a blocking job so the next job stays QUEUED.
        let blocker = tokio::spawn({
            let engine = engine.clone();
            async move {
                engine
                    .with(move |_| {
                        entered_tx.send(()).ok();
                        release_rx.recv().ok();
                    })
                    .await;
            }
        });
        entered_rx
            .recv()
            .expect("the blocking job is running on the actor");

        // Queue the member-bound op, then CANCEL its future mid-flight (the
        // shutdown select! dropping the drainer/watcher future). Poll it on a
        // task so it enters the lifecycle lock and queues its actor callback.
        let (job_ran_tx, job_ran_rx) = mpsc::channel::<()>();
        let (guard_held_tx, guard_held_rx) = mpsc::channel::<()>();
        let op = tokio::spawn({
            let engine = engine.clone();
            async move {
                with_member_engine_observed(
                    &engine,
                    epoch,
                    move |_| {
                        job_ran_tx.send(()).ok();
                    },
                    move || {
                        guard_held_tx.send(()).ok();
                    },
                )
                .await;
            }
        });
        // The op holds the shared guard and its callback sits QUEUED behind
        // the blocker. Now CANCEL the op's future (the shutdown select!
        // dropping the drainer/watcher): any guard the FUTURE holds dies with
        // it, while the queued callback's fate is the question under test.
        guard_held_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("the op entered the lifecycle lock");
        op.abort();
        assert!(
            op.await.unwrap_err().is_cancelled(),
            "the op task was cancelled mid-flight"
        );

        // The cancelled future must NOT have released the guard: retirement's
        // exclusive lock is still blocked behind the queued job's shared hold.
        let retire_probe = tokio::spawn({
            let engine = engine.clone();
            async move { engine.lifecycle_exclusive().await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            !retire_probe.is_finished(),
            "a cancelled op must not release the lifecycle guard before its queued job runs"
        );
        // The probe holds the write slot (write-preferring lock); keep it as
        // the retirement under test.
        let retire = retire_probe;

        // Unblock the actor: the queued job runs under its guard, THEN
        // retirement's exclusive lock is granted.
        release_tx.send(()).expect("release the blocking job");
        blocker.await.expect("blocker task");
        job_ran_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("the queued job still ran after its caller was cancelled");
        let exclusive = tokio::time::timeout(Duration::from_secs(5), retire)
            .await
            .expect("retirement completes once the queued job ran")
            .expect("retire task");
        // The job ran BEFORE the exclusive was granted: the epoch only
        // advances under the exclusive lock, which could not be taken while
        // the job's guard lived.
        assert_eq!(
            engine.lifecycle_epoch(),
            epoch + 1,
            "retirement advanced the epoch only after the queued job finished"
        );
        drop(exclusive);
    }

    /// #1574 review: the orphan drainer holds the engine + a Batcher (→ Raft)
    /// while the journal inside that engine owns the drainer's channel sender,
    /// so `rx.recv()` never yields `None`. The orphan tasks must still exit on
    /// every shutdown path — a direct `raft.shutdown()`, `retire()`, and a plain
    /// drop of the partition — or they keep the Raft alive forever.
    #[tokio::test]
    async fn orphan_propose_tasks_exit_on_shutdown() {
        async fn assert_exits(tasks: [tokio::task::JoinHandle<()>; 2], path: &str) {
            for task in tasks {
                tokio::time::timeout(std::time::Duration::from_secs(10), task)
                    .await
                    .unwrap_or_else(|_| panic!("orphan task still alive after {path}"))
                    .expect("orphan task exits cleanly");
            }
        }
        let boot = || async {
            RaftPartition::bootstrap_single(
                0,
                0,
                "addr".into(),
                DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            )
            .await
            .expect("boot")
        };

        let mut part = boot().await;
        let tasks = std::mem::replace(
            &mut part.orphan_tasks,
            [tokio::spawn(async {}), tokio::spawn(async {})],
        );
        part.raft.shutdown().await.expect("clean shutdown");
        assert_exits(tasks, "raft.shutdown()").await;

        let mut part = boot().await;
        let tasks = std::mem::replace(
            &mut part.orphan_tasks,
            [tokio::spawn(async {}), tokio::spawn(async {})],
        );
        drop(part.retire().await.expect("retire"));
        assert_exits(tasks, "retire()").await;

        let mut part = boot().await;
        let tasks = std::mem::replace(
            &mut part.orphan_tasks,
            [tokio::spawn(async {}), tokio::spawn(async {})],
        );
        drop(part);
        assert_exits(tasks, "drop(RaftPartition)").await;
    }

    /// A fresh receiver is provably empty, and the emptiness guard fails closed
    /// on a member that carries a lineage (issue #1454): a receiver with a
    /// committed prefix would present a new leader with a divergent committed
    /// lineage.
    #[tokio::test]
    async fn fresh_receiver_starts_empty_and_the_guard_rejects_a_lineage() {
        let fresh = RaftPartition::bootstrap_fresh_receiver(
            1,
            0,
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            Arc::new(NullTransport),
            false,
        )
        .await
        .expect("a fresh receiver boots empty");
        fresh
            .ensure_fresh_receiver_state()
            .await
            .expect("fresh receiver state is empty");
        fresh.raft.shutdown().await.ok();

        // An initialized single voter carries a log, a vote and a committed entry.
        let led = RaftPartition::bootstrap_single(
            0,
            0,
            "http://self".into(),
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
        )
        .await
        .expect("bootstrap single-voter raft");
        let mut rejected = false;
        for _ in 0..300 {
            if led.ensure_fresh_receiver_state().await.is_err() {
                rejected = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(rejected, "a member with a lineage is not a fresh receiver");
        led.raft.shutdown().await.ok();
    }

    #[tokio::test]
    async fn single_voter_replicates_and_applies_a_command() {
        let part = RaftPartition::bootstrap_single(
            0,
            0,
            "http://self".into(),
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
        )
        .await
        .expect("bootstrap single-voter raft");

        // Deploy through the Raft log, then create an instance through it.
        let deploy_events = part.propose(deploy_command(), 1_000).await.expect("deploy");
        assert!(
            deploy_events
                .iter()
                .any(|e| matches!(e, Event::ProcessDeployed { .. })),
            "the deploy command replicated and applied (got {deploy_events:?})"
        );

        let create_events = part
            .propose(
                Command::CreateInstance {
                    process_id: "p".into(),
                    variables: Default::default(),
                    tags: Vec::new(),
                    business_id: None,
                    process_definition_key: None,
                    version: None,
                },
                2_000,
            )
            .await
            .expect("create");
        assert!(
            create_events
                .iter()
                .any(|e| matches!(e, Event::ProcessInstanceCreated { .. })),
            "the create command replicated and applied (got {create_events:?})"
        );

        // The Raft metrics confirm this node is the leader of a committed log.
        let metrics = part.raft.metrics().borrow().clone();
        assert_eq!(metrics.current_leader, Some(0));
        assert!(
            metrics.last_applied.map(|l| l.index).unwrap_or(0) >= 2,
            "at least the deploy + create entries committed and applied"
        );

        part.raft.shutdown().await.expect("clean shutdown");
    }

    #[tokio::test]
    async fn snapshot_captures_compact_state_and_installs_into_a_fresh_replica() {
        // A source state machine accrues live state directly through its engine
        // actor (the same effect `apply` has), then snapshots it. It holds one
        // auto-completing instance (start->end "p", terminal on create) AND one
        // that parks on a service-task job (stays Active), so the install path is
        // exercised for both a terminal shell and a live instance.
        let wait_proc = ProcessBuilder::new("w")
            .start_event("s")
            .service_task("t", "work")
            .end_event("e")
            .connect("s", "t")
            .connect("t", "e")
            .build()
            .expect("valid process");
        let src = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        src.with(|j| {
            j.apply_command_at(deploy_command(), 1)
                .expect("deploy applies")
                .1
                .blocking_wait();
        })
        .await;
        src.with(move |j| {
            j.apply_command_at(Command::DeployProcess(wait_proc), 2)
                .expect("deploy wait proc applies")
                .1
                .blocking_wait();
        })
        .await;
        src.with(|j| {
            j.apply_command_at(
                Command::CreateInstance {
                    process_id: "p".into(),
                    variables: Default::default(),
                    tags: Vec::new(),
                    business_id: None,
                    process_definition_key: None,
                    version: None,
                },
                3,
            )
            .expect("create applies")
            .1
            .blocking_wait();
        })
        .await;
        let active_key = src
            .with(|j| {
                let (ev, _) = j
                    .apply_command_at(
                        Command::CreateInstance {
                            process_id: "w".into(),
                            variables: Default::default(),
                            tags: Vec::new(),
                            business_id: None,
                            process_definition_key: None,
                            version: None,
                        },
                        4,
                    )
                    .expect("create applies");
                ev.iter().find_map(|e| e.instance_key()).unwrap()
            })
            .await;

        let mut src_sm: Arc<PartitionStateMachine> =
            Arc::new(PartitionStateMachine::new_temp(src.clone(), 0).expect("snapshot dir"));
        let mut builder = src_sm.get_snapshot_builder().await;
        let snap = builder.build_snapshot().await.expect("build snapshot");

        // The body is a compact chunked snapshot on disk (#1337), not an event
        // log: streaming it back reassembles a self-contained EngineSnapshot.
        let mut reader = snap.snapshot;
        let mut bytes = Vec::new();
        {
            use tokio::io::AsyncReadExt;
            reader
                .read_to_end(&mut bytes)
                .await
                .expect("read snapshot body");
        }
        let _: nanobpmn_engine_core::EngineSnapshot =
            nano_server_storage::snapstream::read_streaming_engine_snapshot_from(
                std::io::Cursor::new(&bytes),
            )
            .expect("snapshot body is a streaming state capture");

        // A brand-new, empty replica installs the snapshot and ends up with
        // byte-for-byte identical engine state — the cross-node catch-up path.
        // Drive the receive→write→install sequence openraft's chunked transfer
        // performs: begin a receiving file, stream the body in, then install.
        let dst = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let mut dst_sm: Arc<PartitionStateMachine> =
            Arc::new(PartitionStateMachine::new_temp(dst.clone(), 0).expect("snapshot dir"));
        let mut received = dst_sm
            .begin_receiving_snapshot()
            .await
            .expect("begin receiving snapshot");
        {
            use tokio::io::AsyncWriteExt;
            received
                .write_all(&bytes)
                .await
                .expect("write snapshot body");
            received.flush().await.expect("flush snapshot body");
        }
        dst_sm
            .install_snapshot(&snap.meta, received)
            .await
            .expect("install snapshot");

        let src_state = src.with(|j| j.state().clone()).await;
        let dst_state = dst.with(|j| j.state().clone()).await;
        // The deployed definitions transfer verbatim in the snapshot.
        assert_eq!(
            src_state.processes, dst_state.processes,
            "the deployed definitions transferred in the snapshot"
        );
        assert!(
            !dst_state.processes.is_empty(),
            "the deployed definition transferred in the snapshot"
        );
        // Install sheds the source's terminal shells (they are done and already
        // durable in the read model at the source; they never flow through this
        // replica's exporter), but the live instance transfers intact.
        assert!(
            dst_state.instances.contains_key(&active_key),
            "the in-flight instance transferred and stays resident after install"
        );
        assert_eq!(
            dst_state.instances.len(),
            1,
            "only the in-flight instance is resident; the terminal shell was shed"
        );
    }

    /// #3927 review: a replica that recorded the `subscription-process-id-v1`
    /// latch and installs a pre-latch (v0.27.0) leader's snapshot persists the
    /// latch must survive a RESTART that restores from that snapshot (the
    /// covered log compacted away) — not only in memory — AND every snapshot
    /// this replica later forwards as leader: the install rewrites the body
    /// with the latch, so a fresh receiver of the forwarded body gets it too.
    #[tokio::test]
    async fn installed_legacy_snapshot_keeps_the_subscription_latch_across_restart() {
        // Leader: a pre-latch state.
        let src = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let src_sm: Arc<PartitionStateMachine> =
            Arc::new(PartitionStateMachine::new_temp(src.clone(), 0).expect("snapshot dir"));
        let mut src_sm = src_sm;
        let mut builder = src_sm.get_snapshot_builder().await;
        let snap = builder.build_snapshot().await.expect("build snapshot");
        let mut reader = snap.snapshot;
        let mut bytes = Vec::new();
        {
            use tokio::io::AsyncReadExt;
            reader.read_to_end(&mut bytes).await.expect("read body");
        }
        let body: nanobpmn_engine_core::EngineSnapshot =
            nano_server_storage::snapstream::read_streaming_engine_snapshot_from(
                std::io::Cursor::new(&bytes),
            )
            .expect("decode body");
        assert!(
            !body.state.subscription_process_id_latched,
            "a pre-latch body"
        );

        // Follower: already recorded the latch (an in-memory journal, durable
        // Raft snapshot storage).
        let dst = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        dst.with(|j| {
            let mut latched = j.engine_snapshot();
            latched.state.subscription_process_id_latched = true;
            j.restore_engine_from_snapshot(latched).expect("latch");
        })
        .await;
        let mut dst_sm: Arc<PartitionStateMachine> =
            Arc::new(PartitionStateMachine::new_temp(dst.clone(), 0).expect("snapshot dir"));
        let mut received = dst_sm
            .begin_receiving_snapshot()
            .await
            .expect("begin receiving");
        {
            use tokio::io::AsyncWriteExt;
            received.write_all(&bytes).await.expect("write body");
            received.flush().await.expect("flush body");
        }
        dst_sm
            .install_snapshot(&snap.meta, received)
            .await
            .expect("install snapshot");
        assert!(
            dst.with(|j| j.state().subscription_process_id_latched)
                .await,
            "the install keeps the latch in memory"
        );

        // Restart: a fresh in-memory journal over the same snapshot dir.
        let restarted = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let reopened = dst_sm
            .new_continuation_for_test(restarted.clone())
            .expect("reopen snapshot dir");
        reopened
            .restore_from_current_snapshot()
            .await
            .expect("boot restore");
        assert!(
            restarted
                .with(|j| j.state().subscription_process_id_latched)
                .await,
            "a restart from the installed legacy snapshot must keep the latch"
        );

        // Forward: this replica becomes leader and ships its current snapshot
        // to a FRESH receiver with no latch of its own. The forwarded body
        // must carry the latch itself.
        let fwd = dst_sm
            .get_current_snapshot()
            .await
            .expect("current snapshot")
            .expect("a published snapshot");
        let mut fwd_reader = fwd.snapshot;
        let mut fwd_bytes = Vec::new();
        {
            use tokio::io::AsyncReadExt;
            fwd_reader
                .read_to_end(&mut fwd_bytes)
                .await
                .expect("read forwarded body");
        }
        let fwd_body: nanobpmn_engine_core::EngineSnapshot =
            nano_server_storage::snapstream::read_streaming_engine_snapshot_from(
                std::io::Cursor::new(&fwd_bytes),
            )
            .expect("decode forwarded body");
        assert!(
            fwd_body.state.subscription_process_id_latched,
            "the forwarded snapshot body carries the latch"
        );
        let fresh = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let mut fresh_sm: Arc<PartitionStateMachine> =
            Arc::new(PartitionStateMachine::new_temp(fresh.clone(), 0).expect("snapshot dir"));
        let mut fresh_received = fresh_sm
            .begin_receiving_snapshot()
            .await
            .expect("begin receiving");
        {
            use tokio::io::AsyncWriteExt;
            fresh_received
                .write_all(&fwd_bytes)
                .await
                .expect("write body");
            fresh_received.flush().await.expect("flush body");
        }
        fresh_sm
            .install_snapshot(&fwd.meta, fresh_received)
            .await
            .expect("fresh install");
        assert!(
            fresh
                .with(|j| j.state().subscription_process_id_latched)
                .await,
            "a fresh receiver of the forwarded snapshot gets the latch"
        );
        let fresh_restarted = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        fresh_sm
            .new_continuation_for_test(fresh_restarted.clone())
            .expect("reopen snapshot dir")
            .restore_from_current_snapshot()
            .await
            .expect("fresh boot restore");
        assert!(
            fresh_restarted
                .with(|j| j.state().subscription_process_id_latched)
                .await,
            "the fresh receiver keeps the latch across its own restart"
        );
    }

    /// #1337 durability proof at the Raft surface: a snapshot built from a
    /// journal whose instances are **cold** (wholly off-heap in the spill store)
    /// must stream them straight from disk — never materializing the cold set in
    /// RAM — and a fresh replica installing that snapshot must recover every cold
    /// instance. Deterministic: the cold spill is forced synchronously, the
    /// snapshot is built and installed through the real chunked transfer, and the
    /// assertions run on the installed state (no sleeps, no retries).
    #[tokio::test]
    async fn snapshot_streams_cold_instances_to_a_fresh_replica() {
        use nanobpmn_engine_core::Value;
        let wait_proc = ProcessBuilder::new("wc")
            .start_event("s")
            .service_task("t", "work")
            .end_event("e")
            .connect("s", "t")
            .connect("t", "e")
            .build()
            .expect("valid process");

        // Source journal with a cold-spill tier wired, three instances forced
        // wholly off-heap.
        let store = Arc::new(
            nano_server_storage::varspill::VarSpillStore::open(None).expect("in-memory store"),
        );
        let mut src_journal = Journal::in_memory_partition(0);
        src_journal.set_cold_spill(Arc::clone(&store), 1, 0);
        let src = DeepthiHandle::spawn(src_journal, 0, None);
        src.with(move |j| {
            j.apply_command_at(Command::DeployProcess(wait_proc), 1)
                .expect("deploy applies")
                .1
                .blocking_wait();
        })
        .await;
        let mut cold_keys = Vec::new();
        for i in 0..3u64 {
            let key = src
                .with(move |j| {
                    let mut vars = BTreeMap::new();
                    vars.insert("data".to_string(), Value::Str(format!("cold-{i}")));
                    let (ev, _) = j
                        .apply_command_at(
                            Command::CreateInstance {
                                process_id: "wc".into(),
                                variables: vars,
                                tags: Vec::new(),
                                business_id: None,
                                process_definition_key: None,
                                version: None,
                            },
                            10 + i,
                        )
                        .expect("create applies");
                    ev.iter().find_map(|e| e.instance_key()).unwrap()
                })
                .await;
            cold_keys.push(key);
        }
        // Force every instance wholly off-heap (cold). Precondition for the test:
        // the snapshot must recover instances that are NOT resident.
        let spilled = src.with(|j| j.force_cold_spill_all()).await;
        assert_eq!(spilled, 3, "all three instances went cold");
        assert_eq!(src.with(|j| j.cold_count()).await, 3);
        for key in &cold_keys {
            let key = *key;
            assert!(
                src.with(move |j| j.instance(key).is_none()).await,
                "precondition: instance {key} is off-heap"
            );
        }

        // Build the snapshot (streams the cold set from the store, bounded memory).
        let mut src_sm: Arc<PartitionStateMachine> =
            Arc::new(PartitionStateMachine::new_temp(src.clone(), 0).expect("snapshot dir"));
        let mut builder = src_sm.get_snapshot_builder().await;
        let snap = builder.build_snapshot().await.expect("build snapshot");

        // Ship it through the real chunked receive path into a fresh replica.
        let mut reader = snap.snapshot;
        let mut bytes = Vec::new();
        {
            use tokio::io::AsyncReadExt;
            reader.read_to_end(&mut bytes).await.expect("read body");
        }
        let dst = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let mut dst_sm: Arc<PartitionStateMachine> =
            Arc::new(PartitionStateMachine::new_temp(dst.clone(), 0).expect("snapshot dir"));
        let mut received = dst_sm
            .begin_receiving_snapshot()
            .await
            .expect("begin receiving");
        {
            use tokio::io::AsyncWriteExt;
            received.write_all(&bytes).await.expect("write body");
            received.flush().await.expect("flush body");
        }
        dst_sm
            .install_snapshot(&snap.meta, received)
            .await
            .expect("install snapshot");

        // Every cold instance recovered onto the fresh replica, with its payload.
        let dst_state = dst.with(|j| j.state().clone()).await;
        for key in &cold_keys {
            let inst = dst_state
                .instances
                .get(key)
                .unwrap_or_else(|| panic!("cold instance {key} recovered onto the replica"));
            assert!(
                matches!(inst.variables.get("data"), Some(Value::Str(_))),
                "cold instance {key} recovered with its variables"
            );
        }
    }

    /// Fail-closed Raft snapshot build (the #1331 companion to the journal's
    /// fail-closed rotation): when the off-heap fold fails, `get_snapshot_builder`
    /// captures `None` and `build_snapshot` must return a `StorageError` and
    /// publish NOTHING — no snapshot body, no durable current-snapshot pointer.
    /// Otherwise openraft would purge the covered log on a successful build,
    /// permanently discarding the only copy of the omitted cold/spilled state.
    #[tokio::test]
    async fn build_snapshot_fails_closed_when_the_off_heap_fold_failed() {
        let src = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let src_sm: Arc<PartitionStateMachine> =
            Arc::new(PartitionStateMachine::new_temp(src.clone(), 0).expect("snapshot dir"));
        let snap_dir = src_sm.snapshot_dir.clone();

        // A builder whose capture is `None` — what `get_snapshot_builder` would
        // have produced had the streaming capture already been consumed.
        let mut builder = PartitionSnapshotBuilder {
            sm: src_sm.clone(),
            captured: None,
            last_applied: None,
            last_membership: StoredMembership::default(),
            test_writer_barrier: None,
            test_publish_barrier: None,
        };
        let err = match builder.build_snapshot().await {
            Ok(_) => panic!("an incomplete capture must fail the snapshot build"),
            Err(err) => err,
        };
        assert!(
            err.to_string().contains("already consumed"),
            "the error names the consumed capture, got: {err}"
        );

        // Nothing was published: no durable pointer, no snapshot body on disk.
        assert!(
            !snapshot_ptr_path(&snap_dir).is_file(),
            "no current-snapshot pointer may be written for a failed build"
        );
        assert!(
            std::fs::read_dir(&snap_dir)
                .map(|mut d| d.next().is_none())
                .unwrap_or(true),
            "no snapshot file may be left behind for a failed build"
        );

        // Control: a complete capture builds and publishes normally, so the
        // fail-closed guard does not break the happy path.
        let captured = src.with(|j| j.streaming_snapshot_parts()).await;
        let mut ok_builder = PartitionSnapshotBuilder {
            sm: src_sm.clone(),
            captured,
            last_applied: None,
            last_membership: StoredMembership::default(),
            test_writer_barrier: None,
            test_publish_barrier: None,
        };
        ok_builder
            .build_snapshot()
            .await
            .expect("a complete capture builds the snapshot");
        assert!(
            snapshot_ptr_path(&snap_dir).is_file(),
            "a complete capture publishes the durable current-snapshot pointer"
        );
    }

    fn unique_log_dir(tag: &str) -> std::path::PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "nanobpmn-raftlog-{}-{tag}-{nanos}",
            std::process::id()
        ))
    }

    /// A rejoining node whose log was compacted must restore engine state from the
    /// durable snapshot instead of deleting it. Regression for the rejoin-brick
    /// bug: boot used to unconditionally delete every on-disk snapshot and rebuild
    /// state by full log replay, so once the log was purged the deleted snapshot
    /// was the only source for the purged prefix and the partition failed to host
    /// (`expected [0, N), got [None, None)`). The durable current-snapshot pointer
    /// now survives the reboot, its applied metadata is adopted, and the engine is
    /// restored from it.
    #[tokio::test]
    async fn boot_restores_engine_from_the_durable_snapshot_instead_of_deleting_it() {
        use openraft::CommittedLeaderId;
        let snap_dir = unique_log_dir("snap-reboot").join("snapshots");

        // Boot 1: a state machine over an engine that has a deployed process.
        // Simulate an applied index (as openraft's `apply` would), then snapshot —
        // which writes the `.bin` AND the durable current-snapshot pointer.
        let applied = LogId::new(CommittedLeaderId::new(1, 0), 42);
        {
            let src = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
            src.with(|j| {
                j.apply_command_at(deploy_command(), 1)
                    .expect("deploy")
                    .1
                    .blocking_wait();
            })
            .await;
            let mut src_sm: Arc<PartitionStateMachine> = Arc::new(
                PartitionStateMachine::new(
                    src,
                    0,
                    snap_dir.clone(),
                    None,
                    0,
                    false,
                    Arc::new(AtomicU64::new(u64::MAX)),
                )
                .expect("state machine"),
            );
            src_sm
                .inner
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .last_applied = Some(applied);
            let mut builder = src_sm.get_snapshot_builder().await;
            let _ = builder.build_snapshot().await.expect("build snapshot");
        }

        // The durable pointer and the snapshot body it names are both on disk.
        assert!(
            snapshot_ptr_path(&snap_dir).is_file(),
            "the current-snapshot pointer is persisted"
        );

        // Boot 2: a BRAND-NEW, EMPTY engine + state machine reopens the same
        // snapshot dir (the rejoin). The old code would delete the snapshot here.
        let dst = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        assert!(
            dst.with(|j| j.state().processes.is_empty()).await,
            "the fresh engine starts empty"
        );
        let dst_sm: Arc<PartitionStateMachine> = Arc::new(
            PartitionStateMachine::new(
                dst.clone(),
                0,
                snap_dir.clone(),
                None,
                0,
                false,
                Arc::new(AtomicU64::new(u64::MAX)),
            )
            .expect("reopen state machine"),
        );

        // The snapshot was RETAINED (not deleted) and its applied metadata adopted.
        assert!(
            read_snapshot_ptr(&snap_dir).is_some(),
            "the snapshot survived the reboot"
        );
        let (last_applied, _) = dst_sm.clone().applied_state().await.expect("applied state");
        assert_eq!(
            last_applied,
            Some(applied),
            "boot adopts the snapshot's applied index (so openraft only replays the tail)"
        );

        // Restoring seeds the fresh engine with the snapshotted state.
        dst_sm
            .restore_from_current_snapshot()
            .await
            .expect("restore from snapshot");
        assert!(
            !dst.with(|j| j.state().processes.is_empty()).await,
            "the deployed process is recovered from the snapshot, not from a (purged) log"
        );
    }

    /// The purge-hole → snapshot-fallback boot detector (issue #111): a node that
    /// rejoins after being down longer than the leader's log-retention window has
    /// a committed index beyond what its local snapshot covers, and the log entries
    /// needed to replay that gap have been purged. Hosting from such a log trips
    /// openraft's defensive `LogIndexNotFound`, so the caller must host a fresh
    /// receiver instead. This pins the exact boundary: a hole is flagged only when
    /// `committed` is beyond the snapshot AND the reapply range is purged; a
    /// snapshot that already covers `committed`, a retained tail that still holds
    /// the range, and an empty/uncommitted dir are all NOT holes.
    #[tokio::test]
    async fn durable_log_purge_hole_detection_pins_the_boundary() {
        use openraft::CommittedLeaderId;
        use openraft::storage::RaftLogStorage;

        fn lid(index: u64) -> LogId<NodeId> {
            LogId::new(CommittedLeaderId::new(1, 0), index)
        }

        // Build a durable dir with the given committed/last_purged markers (via the
        // real log store, which persists `state.json`) and, when `snap_last` is
        // Some, a durable current-snapshot pointer covering that index.
        async fn setup(
            committed: Option<u64>,
            purged: Option<u64>,
            snap_last: Option<u64>,
        ) -> PathBuf {
            let dir = unique_log_dir("purge-hole");
            {
                let mut store = crate::raft_logstore::RaftLogStore::open(&dir).expect("open store");
                if let Some(c) = committed {
                    store
                        .save_committed(Some(lid(c)))
                        .await
                        .expect("save committed");
                }
                if let Some(p) = purged {
                    // `purge` persists `state.json` with BOTH markers, so committing
                    // first then purging leaves a durable (committed, last_purged).
                    store.purge(lid(p)).await.expect("purge");
                }
            }
            if let Some(s) = snap_last {
                let snap_dir = dir.join("snapshots");
                std::fs::create_dir_all(&snap_dir).expect("snap dir");
                let bin = snap_dir.join("snap-test.bin");
                std::fs::write(&bin, b"x").expect("snap body");
                let stored = StoredSnapshot {
                    meta: SnapshotMeta {
                        last_log_id: Some(lid(s)),
                        last_membership: StoredMembership::default(),
                        snapshot_id: "test-snap".to_string(),
                    },
                    path: bin,
                };
                write_snapshot_ptr(&snap_dir, &stored).expect("write snapshot ptr");
            }
            dir
        }

        // HOLE: committed=100 is beyond snapshot=10, and the reapply range (10,100]
        // is purged (last_purged=50). Hosting on-disk would trip LogIndexNotFound.
        let hole = setup(Some(100), Some(50), Some(10)).await;
        assert!(
            durable_log_has_purge_hole(&hole),
            "purged reapply range is a hole"
        );

        // HOLE: no snapshot at all, and the log is purged below the commit point.
        let no_snap = setup(Some(100), Some(50), None).await;
        assert!(
            durable_log_has_purge_hole(&no_snap),
            "no snapshot + purged log is a hole"
        );

        // NOT a hole: the snapshot already covers the committed point (reapply no-op).
        let covered = setup(Some(100), Some(50), Some(100)).await;
        assert!(
            !durable_log_has_purge_hole(&covered),
            "snapshot covers committed"
        );

        // NOT a hole: the retained tail still holds the reapply range
        // (last_purged=10 <= last_applied=10, so entries (10,100] are present).
        let retained = setup(Some(100), Some(10), Some(10)).await;
        assert!(
            !durable_log_has_purge_hole(&retained),
            "retained tail covers the range"
        );

        // NOT a hole: a fresh/empty dir with nothing committed hosts normally.
        let empty = setup(None, None, None).await;
        assert!(
            !durable_log_has_purge_hole(&empty),
            "no committed marker is not a hole"
        );
    }

    #[tokio::test]
    async fn durable_log_survives_restart_and_replays() {
        let log_dir = unique_log_dir("restart");

        // Boot 1: deploy a process through a crash-durable Raft log, then stop the
        // node (simulating a crash) — the engine state machine is volatile, so all
        // that persists is the durable log under `log_dir`.
        {
            let part = RaftPartition::bootstrap_single_durable(
                0,
                0,
                "http://self".into(),
                DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
                &log_dir,
            )
            .await
            .expect("bootstrap durable raft");

            let deploy_events = part.propose(deploy_command(), 1_000).await.expect("deploy");
            assert!(
                deploy_events
                    .iter()
                    .any(|e| matches!(e, Event::ProcessDeployed { .. })),
                "deploy applied on first boot (got {deploy_events:?})"
            );
            part.raft.shutdown().await.expect("clean shutdown");
        }

        // Boot 2: a brand-new, EMPTY engine + state machine reopens the same log
        // directory. If the durable log replays correctly, the previously deployed
        // process is known again — so creating an instance of it must succeed even
        // though nothing about the deploy lived in this process's memory.
        {
            let part = RaftPartition::bootstrap_single_durable(
                0,
                0,
                "http://self".into(),
                DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
                &log_dir,
            )
            .await
            .expect("recover durable raft");

            let create_events = part
                .propose(
                    Command::CreateInstance {
                        process_id: "p".into(),
                        variables: Default::default(),
                        tags: Vec::new(),
                        business_id: None,
                        process_definition_key: None,
                        version: None,
                    },
                    2_000,
                )
                .await
                .expect("create after recovery");
            assert!(
                create_events
                    .iter()
                    .any(|e| matches!(e, Event::ProcessInstanceCreated { .. })),
                "the deploy replayed from the durable log, so create succeeded \
                 after restart (got {create_events:?})"
            );
            part.raft.shutdown().await.expect("clean shutdown");
        }

        let _ = std::fs::remove_dir_all(&log_dir);
    }

    // ---- #1405: an environmental (off-heap read) failure during apply must fail
    // the replica CLOSED (StorageError → Raft core shutdown), never advance
    // `last_applied` past a command a healthy replica applied; and a DETERMINISTIC
    // rejection must NOT drop the independent later commands of the same batch. ----

    /// A service-task process whose instance parks on the `demo-work` job (the
    /// cold-spillable shape the #1388 journal tests use).
    fn wait_process_command() -> Command {
        let proc = ProcessBuilder::new("w")
            .start_event("s")
            .service_task("t", "demo-work")
            .end_event("e")
            .connect("s", "t")
            .connect("t", "e")
            .build()
            .expect("valid wait process");
        Command::DeployProcess(proc)
    }

    /// Drives `sm.apply` with one Normal entry carrying `commands` at `index`,
    /// returning the outcome. This is the exact function openraft calls when a
    /// committed entry reaches a replica.
    #[allow(
        clippy::result_large_err,
        reason = "test helper returning openraft's StorageError verbatim; the production apply signature is fixed by the RaftStateMachine trait"
    )]
    async fn apply_entry(
        sm: &Arc<PartitionStateMachine>,
        index: u64,
        commands: Vec<ReplicatedCommand>,
    ) -> Result<Vec<ReplicatedResponse>, StorageError<NodeId>> {
        use openraft::CommittedLeaderId;
        let entry = Entry::<RaftConfig> {
            log_id: LogId::new(CommittedLeaderId::new(1, 0), index),
            payload: EntryPayload::Normal(ReplicatedBatch::new(commands)),
        };
        let mut sm = sm.clone();
        RaftStateMachine::apply(&mut sm, vec![entry]).await
    }

    /// `parent` calls `child`, which runs a chain of `len` pass-through
    /// gateways: each instance fits a small budget the call tree exceeds.
    fn budget_call_chain(len: usize) -> Vec<Command> {
        let mut child = nanobpmn_engine_core::ProcessBuilder::new("chain-child").start_event("cs");
        let mut prev = "cs".to_string();
        for i in 0..len {
            let id = format!("t{i}");
            child = child.exclusive_gateway(&id).connect(&prev, &id);
            prev = id;
        }
        let child = child.end_event("ce").connect(&prev, "ce").build().unwrap();
        let parent = nanobpmn_engine_core::ProcessBuilder::new("chain-parent")
            .start_event("ps")
            .call_activity("call", "chain-child")
            .end_event("pe")
            .connect("ps", "call")
            .connect("call", "pe")
            .build()
            .unwrap();
        vec![
            Command::DeployProcess(child),
            Command::DeployProcess(parent),
        ]
    }

    /// #2370 upgrade boundary, RF3 mixed membership (two HEAD members, one
    /// previous-release member) replaying the same log of wire bytes: a
    /// previous-release leader's per-instance entry, then a HEAD leader's
    /// call-tree entry. Every member decodes each entry's bytes with its OWN
    /// release's decoder. Where a member can apply an entry, it records events
    /// and keys identical to every other member's; where it cannot (the
    /// previous-release member on a call-tree entry), it fails closed and
    /// applies nothing, never different events. The previous-release member's
    /// apply is modelled by HEAD's apply path under the per-instance scope,
    /// which is what the stamp selects; its decoder is the verbatim v0.15.0
    /// wire shape. The two entries really differ in behaviour (per-instance
    /// completes, call-tree parks), so the stamp alone decides the semantics.
    #[tokio::test]
    async fn budget_semantics_stamp_yields_identical_events_on_every_replica() {
        const BUDGET: u32 = 12;
        let mut legacy = ReplicatedCommand::new(Command::create_instance("chain-parent"), 3);
        legacy.budget_semantics = BUDGET_SEMANTICS_PER_INSTANCE;
        let mut deploys: Vec<ReplicatedCommand> = budget_call_chain(8)
            .into_iter()
            .map(|c| ReplicatedCommand::new(c, 1))
            .collect();
        for d in &mut deploys {
            d.budget_semantics = BUDGET_SEMANTICS_PER_INSTANCE;
        }
        let log: Vec<Vec<u8>> = [
            deploys,
            vec![legacy],
            vec![ReplicatedCommand::new(
                Command::create_instance("chain-parent"),
                4,
            )],
        ]
        .into_iter()
        .map(|items| serde_json::to_vec(&ReplicatedBatch::new(items)).unwrap())
        .collect();

        let mut replicas: Vec<Vec<Option<Vec<Vec<Event>>>>> = Vec::new();
        for previous in [false, false, true] {
            let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
            engine
                .with(|j| j.set_activation_budget_for_test(BUDGET))
                .await;
            let sm: Arc<PartitionStateMachine> =
                Arc::new(PartitionStateMachine::new_temp(engine.clone(), 0).expect("sm"));
            let mut out = Vec::new();
            for (index, bytes) in log.iter().enumerate() {
                if previous
                    && serde_json::from_slice::<previous_release::ReplicatedBatch>(bytes).is_err()
                {
                    out.push(None);
                    continue;
                }
                let batch: ReplicatedBatch = serde_json::from_slice(bytes).expect("HEAD decodes");
                let applied = apply_entry(&sm, index as u64 + 1, batch.items)
                    .await
                    .expect("apply");
                out.push(Some(
                    applied
                        .into_iter()
                        .flat_map(|r| r.items.into_iter().map(|i| i.events))
                        .collect(),
                ));
            }
            replicas.push(out);
        }
        let (head, prev) = (&replicas[0], &replicas[2]);
        assert_eq!(replicas[0], replicas[1], "HEAD members agree");
        assert_eq!(
            prev[..2],
            head[..2],
            "previous release agrees on its entries"
        );
        assert!(
            prev[2].is_none(),
            "previous release fails closed on the call-tree entry"
        );
        let incident = |events: &Option<Vec<Vec<Event>>>| {
            events
                .iter()
                .flatten()
                .flatten()
                .any(|e| matches!(e, Event::IncidentRaised { .. }))
        };
        assert!(
            !incident(&head[1]),
            "the legacy entry applies per-instance budgets"
        );
        assert!(
            incident(&head[2]),
            "the stamped entry shares the call-tree budget"
        );
    }

    /// #2370 cross-release replica test (previous release <-> HEAD, RF3,
    /// mixed membership). The previous-release member's events are NOT
    /// modelled by HEAD code: they are the checked-in output of the previous
    /// release's own engine (`fixtures/budget_cross_release.json`, generated by
    /// `scripts/budget-cross-release/gen.sh` from the last pre-#2370 build —
    /// v0.15.0 predates the activation budget altogether). The same command
    /// log is replayed through every member:
    ///
    /// - entries a previous-release leader proposed (per-instance stamp, the
    ///   legacy `command` key): the two HEAD members apply them through the
    ///   real Raft apply path and must produce events — and therefore keys —
    ///   identical to the previous release's;
    /// - an entry a HEAD leader proposed (call-tree stamp): both HEAD members
    ///   agree, and the previous-release member's own decoder refuses it
    ///   (upgrade boundary, fail closed), so it never applies different events.
    #[tokio::test]
    async fn budget_semantics_cross_release_events_and_keys_match_previous_release() {
        const BUDGET: u32 = 12;
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../fixtures/budget_cross_release.json"))
                .expect("fixture");
        let previous_entries = fixture["entries"].as_array().expect("entries");
        assert_eq!(previous_entries.len(), 3);

        // The log: the previous release's commands as its leader wrote them,
        // then the same create under a HEAD leader's call-tree stamp.
        let mut log: Vec<Vec<u8>> = Vec::new();
        let mut previous_events: Vec<Option<serde_json::Value>> = Vec::new();
        for entry in previous_entries {
            let command: Command =
                serde_json::from_value(entry["command"].clone()).expect("previous command");
            let mut item = ReplicatedCommand::new(command, entry["now"].as_u64().expect("now"));
            item.budget_semantics = BUDGET_SEMANTICS_PER_INSTANCE;
            log.push(serde_json::to_vec(&ReplicatedBatch::new(vec![item])).unwrap());
            previous_events.push(Some(entry["events"].clone()));
        }
        let head_command: Command =
            serde_json::from_value(previous_entries[2]["command"].clone()).expect("create command");
        log.push(
            serde_json::to_vec(&ReplicatedBatch::new(vec![ReplicatedCommand::new(
                head_command,
                4,
            )]))
            .unwrap(),
        );
        // The previous-release member decodes with its own (verbatim) decoder.
        for (index, bytes) in log.iter().enumerate() {
            let decodes =
                serde_json::from_slice::<previous_release::ReplicatedBatch>(bytes).is_ok();
            assert_eq!(
                decodes,
                index < 3,
                "previous-release decode of entry {index}"
            );
        }
        previous_events.push(None);

        let mut head_members: Vec<Vec<serde_json::Value>> = Vec::new();
        for _ in 0..2 {
            let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
            engine
                .with(|j| j.set_activation_budget_for_test(BUDGET))
                .await;
            let sm: Arc<PartitionStateMachine> =
                Arc::new(PartitionStateMachine::new_temp(engine.clone(), 0).expect("sm"));
            let mut out = Vec::new();
            for (index, bytes) in log.iter().enumerate() {
                let batch: ReplicatedBatch = serde_json::from_slice(bytes).expect("HEAD decodes");
                let applied = apply_entry(&sm, index as u64 + 1, batch.items)
                    .await
                    .expect("apply");
                let events: Vec<&Event> = applied
                    .iter()
                    .flat_map(|r| r.items.iter().flat_map(|i| i.events.iter()))
                    .collect();
                out.push(serde_json::to_value(events).unwrap());
            }
            head_members.push(out);
        }
        assert_eq!(head_members[0], head_members[1], "HEAD members agree");
        for (index, previous) in previous_events.iter().enumerate() {
            match previous {
                Some(previous) => assert_eq!(
                    &head_members[0][index], previous,
                    "entry {index}: HEAD must produce the previous release's events and keys"
                ),
                None => {
                    let incident = |events: &serde_json::Value| {
                        events
                            .as_array()
                            .into_iter()
                            .flatten()
                            .any(|e| e.get("IncidentRaised").is_some())
                    };
                    assert!(
                        !incident(&head_members[0][2]) && incident(&head_members[0][index]),
                        "the stamp alone selects the semantics: the legacy create completes, \
                         the call-tree create parks"
                    );
                }
            }
        }
    }

    fn nested_list_command(depth: usize) -> Command {
        let mut v = nanobpmn_engine_core::Value::Int(1);
        for _ in 0..depth {
            v = nanobpmn_engine_core::Value::List(vec![v]);
        }
        Command::create_instance_with(
            "p",
            std::collections::BTreeMap::from([("x".to_string(), v)]),
        )
    }

    /// #2390 review: a client value nested 100 lists deep is plain-JSON
    /// decodable, but its tagged log encoding is not, so it must be refused
    /// before `client_write` rather than at apply time.
    #[test]
    fn too_deep_payload_is_refused_before_the_log() {
        let mut marked = ReplicatedCommand::new(nested_list_command(100), 1);
        let json = serde_json::to_string(&marked).unwrap();
        assert!(
            serde_json::from_str::<ReplicatedCommand>(&json).is_err(),
            "the tagged entry must exceed the decoder limit (else this guard is moot)"
        );
        // Legacy (unmarked) entries propose exactly as before.
        assert!(pre_log_rejection(&marked).is_none());
        marked.enable_stored_value_bounds();
        let rejected = pre_log_rejection(&marked).expect("refused pre-log");
        assert!(rejected.events.is_empty());
        let expected = engine_error_status_for(
            marked.command.kind(),
            &nanobpmn_engine_core::EngineError::ValueTooDeep {
                max: nanobpmn_engine_core::MAX_STORED_VALUE_DEPTH,
            },
        );
        assert_eq!(rejected.error, Some(expected));
        assert_eq!(rejected.error.as_ref().map(|e| e.0), Some(400));

        // At the bound (the leaf counts as a level) it proposes and decodes.
        let mut at_bound = ReplicatedCommand::new(
            nested_list_command(nanobpmn_engine_core::MAX_STORED_VALUE_DEPTH - 1),
            1,
        );
        at_bound.enable_stored_value_bounds();
        assert!(pre_log_rejection(&at_bound).is_none());
        let json = serde_json::to_string(&at_bound).unwrap();
        serde_json::from_str::<ReplicatedCommand>(&json).expect("at-bound entry decodes");
    }

    /// #2390 wire shape of the input-bounds mark: omitted when unset (so an
    /// entry is byte-identical to the previous release's), round-trips when
    /// set, decodes as unset when absent, and is counted by `approx_bytes`.
    /// #2277: the start-admission stamp is additive — an unstamped entry is
    /// byte-identical to a legacy one, the stamp round-trips, the size
    /// accounting charges exactly its bytes, and only commands that can start
    /// an instance on the engine's initiative are ever stamped.
    #[test]
    fn start_admission_shed_stamp_wire_shape() {
        let plain = ReplicatedCommand::new(Command::TriggerTimers { now: 5 }, 1);
        let plain_json = serde_json::to_string(&plain).unwrap();
        assert!(!plain_json.contains("start_admission_shed"), "{plain_json}");
        let back: ReplicatedCommand = serde_json::from_str(&plain_json).unwrap();
        assert!(!back.start_admission_shed);

        let mut stamped = plain.clone();
        stamped.shed_engine_starts();
        assert!(stamped.start_admission_shed);
        let stamped_json = serde_json::to_string(&stamped).unwrap();
        assert!(
            stamped_json.contains(r#","start_admission_shed":true"#),
            "{stamped_json}"
        );
        let back: ReplicatedCommand = serde_json::from_str(&stamped_json).unwrap();
        assert!(back.start_admission_shed);
        assert!(
            stamped_json.contains(r#""cluster_version":3"#),
            "{stamped_json}"
        );
        assert_eq!(
            stamped.approx_bytes() - plain.approx_bytes(),
            (stamped_json.len() - plain_json.len()) as u64
        );
        // Combined with earlier latches the version digit is charged once.
        for (ack, bounds) in [(true, false), (false, true), (true, true)] {
            let mut base = plain.clone();
            base.start_dispatch_ack = ack;
            base.stored_value_bounds = bounds;
            let mut both = base.clone();
            both.shed_engine_starts();
            let base_json = serde_json::to_string(&base).unwrap();
            let both_json = serde_json::to_string(&both).unwrap();
            assert!(both_json.contains(r#""cluster_version":3"#), "{both_json}");
            assert_eq!(
                both.approx_bytes() - base.approx_bytes(),
                (both_json.len() - base_json.len()) as u64,
                "{both_json}"
            );
            assert!(serde_json::from_str::<ReplicatedCommand>(&both_json).is_ok());
        }

        // A command that cannot start an instance keeps its legacy entry.
        let mut job = ReplicatedCommand::new(Command::complete_job(7), 1);
        job.shed_engine_starts();
        assert!(!job.start_admission_shed);
    }

    #[test]
    fn stored_value_bounds_mark_wire_shape() {
        let plain = ReplicatedCommand::new(Command::create_instance("p"), 1);
        let plain_json = serde_json::to_string(&plain).unwrap();
        assert!(!plain_json.contains("stored_value_bounds"), "{plain_json}");
        let back: ReplicatedCommand = serde_json::from_str(&plain_json).unwrap();
        assert!(!back.stored_value_bounds);
        assert_eq!(
            back.input_bounds(),
            nanobpmn_engine_core::InputBounds::Legacy
        );

        let mut marked = plain.clone();
        marked.enable_stored_value_bounds();
        let marked_json = serde_json::to_string(&marked).unwrap();
        assert!(
            marked_json.contains(r#","stored_value_bounds":true"#),
            "{marked_json}"
        );
        let back: ReplicatedCommand = serde_json::from_str(&marked_json).unwrap();
        assert!(back.stored_value_bounds);
        assert_eq!(
            back.input_bounds(),
            nanobpmn_engine_core::InputBounds::Bounded
        );
        assert_eq!(
            STORED_VALUE_BOUNDS_FIELD_BYTES,
            r#","stored_value_bounds":true"#.len() as u64
        );
        assert_eq!(
            marked.approx_bytes() - plain.approx_bytes(),
            STORED_VALUE_BOUNDS_FIELD_BYTES + STORED_VALUE_BOUNDS_CLUSTER_VERSION_FIELD_BYTES
        );
        assert_eq!(
            STORED_VALUE_BOUNDS_CLUSTER_VERSION_FIELD_BYTES,
            r#","cluster_version":2"#.len() as u64
        );
        let mut both = marked.clone();
        both.start_dispatch_ack = true;
        let mut start_only = plain.clone();
        start_only.start_dispatch_ack = true;
        assert_eq!(
            both.approx_bytes() - start_only.approx_bytes(),
            STORED_VALUE_BOUNDS_FIELD_BYTES
        );
        let both_json = serde_json::to_string(&both).unwrap();
        assert!(serde_json::from_str::<ReplicatedCommand>(&both_json).is_ok());
    }

    /// #2608 wire shape of the v2 mark: omitted when unset, set only on an
    /// entry also marked v1, round-trips to `SharedEvalBudget`, stamps
    /// cluster version 4 and is counted by `approx_bytes`.
    #[test]
    fn stored_value_bounds_v2_mark_wire_shape() {
        use nanobpmn_engine_core::InputBounds;
        let plain = ReplicatedCommand::new(Command::create_instance("p"), 1);
        // v2 extends v1: an entry not marked for v1 is left unmarked.
        let mut unmarked = plain.clone();
        unmarked.enable_stored_value_bounds_v2();
        assert!(!unmarked.stored_value_bounds_v2);

        let mut v1 = plain.clone();
        v1.enable_stored_value_bounds();
        let v1_json = serde_json::to_string(&v1).unwrap();
        assert!(!v1_json.contains("stored_value_bounds_v2"), "{v1_json}");
        let back: ReplicatedCommand = serde_json::from_str(&v1_json).unwrap();
        assert_eq!(back.input_bounds(), InputBounds::Bounded);

        let mut v2 = v1.clone();
        v2.enable_stored_value_bounds_v2();
        let v2_json = serde_json::to_string(&v2).unwrap();
        assert!(
            v2_json.contains(r#","stored_value_bounds_v2":true"#),
            "{v2_json}"
        );
        assert!(v2_json.contains(r#""cluster_version":4"#), "{v2_json}");
        let back: ReplicatedCommand = serde_json::from_str(&v2_json).unwrap();
        assert!(back.stored_value_bounds_v2);
        assert_eq!(back.input_bounds(), InputBounds::SharedEvalBudget);
        assert_eq!(
            STORED_VALUE_BOUNDS_V2_FIELD_BYTES,
            r#","stored_value_bounds_v2":true"#.len() as u64
        );
        assert_eq!(
            v2.approx_bytes() - v1.approx_bytes(),
            STORED_VALUE_BOUNDS_V2_FIELD_BYTES
        );
        // A v2 mark without v1 is a shape no leader writes: fail closed.
        let err = serde_json::from_str::<ReplicatedCommand>(
            r#"{"command":{"ResolveIncident":{"incident_key":7}},"now":1,"stored_value_bounds_v2":true,"cluster_version":4}"#,
        )
        .err()
        .map(|e| e.to_string())
        .unwrap_or_default();
        assert!(err.contains("without"), "{err}");
    }

    /// #2608 previous-release decoder regression: v0.18.0
    /// (`SUPPORTED_CLUSTER_VERSION` = 2) applies `stored_value_bounds` entries
    /// but ignores the unknown `stored_value_bounds_v2` flag, so a v2-marked
    /// entry must carry a cluster version past it — the old decoder then
    /// refuses the entry instead of replaying it under v1 semantics. A
    /// v1-only entry keeps the version v0.18.0 accepts.
    #[test]
    fn bounds_v2_marked_entry_is_rejected_by_previous_release_decoder() {
        const V0_18_0_SUPPORTED_CLUSTER_VERSION: u32 = 2;
        let cluster_version = |json: &str| -> u32 {
            serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
                .as_u64()
                .unwrap_or(0) as u32
        };
        for start_dispatch_ack in [false, true] {
            let mut entry = ReplicatedCommand::new(Command::cancel_instance(1), 1);
            entry.start_dispatch_ack = start_dispatch_ack;
            entry.enable_stored_value_bounds();
            let v1 = serde_json::to_string(&entry).unwrap();
            assert!(cluster_version(&v1) <= V0_18_0_SUPPORTED_CLUSTER_VERSION);
            entry.enable_stored_value_bounds_v2();
            let v2 = serde_json::to_string(&entry).unwrap();
            assert!(
                cluster_version(&v2) > V0_18_0_SUPPORTED_CLUSTER_VERSION,
                "{v2}"
            );
            // A #2277 build (cluster version 3) also ignores the v2 flag.
            assert!(
                cluster_version(&v2) > CLUSTER_VERSION_START_ADMISSION_SHED,
                "{v2}"
            );
        }
    }

    /// #2277 previous-release decoder regression: a release supporting at
    /// most `CLUSTER_VERSION_STORED_VALUE_BOUNDS` ignores the unknown
    /// `start_admission_shed` flag, so a stamped entry must carry a cluster
    /// version past it — the old decoder then refuses it on local log
    /// reload instead of starting the withheld instances.
    #[test]
    fn shed_stamped_entry_is_rejected_by_previous_release_decoder() {
        const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 = 2;
        let cluster_version = |json: &str| -> u32 {
            serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
                .as_u64()
                .unwrap_or(0) as u32
        };
        for (ack, bounds) in [(false, false), (true, false), (false, true), (true, true)] {
            let mut entry = ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 1);
            entry.start_dispatch_ack = ack;
            entry.stored_value_bounds = bounds;
            let unstamped = serde_json::to_string(&entry).unwrap();
            assert!(cluster_version(&unstamped) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION);
            entry.shed_engine_starts();
            let stamped = serde_json::to_string(&entry).unwrap();
            assert!(
                cluster_version(&stamped) > PREVIOUS_SUPPORTED_CLUSTER_VERSION,
                "{stamped}"
            );
        }
        // A stamped entry whose version does not match its flags fails closed.
        let err = serde_json::from_str::<ReplicatedCommand>(
            r#"{"command":{"TriggerTimers":{"now":1}},"now":1,"start_admission_shed":true,"cluster_version":2,"stored_value_bounds":true}"#,
        )
        .err()
        .map(|e| e.to_string())
        .unwrap_or_default();
        assert!(err.contains("does not match its latch flags"), "{err}");
    }

    /// #2390 previous-release decoder regression: v0.17.0 (`SUPPORTED_CLUSTER_VERSION`
    /// = 1) ignores the unknown `stored_value_bounds` flag, so a marked entry
    /// must carry a cluster version past it — the old decoder then refuses the
    /// entry (downgrade error) instead of replaying it under legacy semantics.
    /// Unmarked entries keep the previous release's wire shape.
    #[test]
    fn bounds_marked_entry_is_rejected_by_previous_release_decoder() {
        const V0_17_0_SUPPORTED_CLUSTER_VERSION: u32 = 1;
        let cluster_version = |json: &str| -> u32 {
            serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
                .as_u64()
                .unwrap_or(0) as u32
        };
        for start_dispatch_ack in [false, true] {
            let mut entry = ReplicatedCommand::new(Command::cancel_instance(1), 1);
            entry.start_dispatch_ack = start_dispatch_ack;
            let unmarked = serde_json::to_string(&entry).unwrap();
            assert!(cluster_version(&unmarked) <= V0_17_0_SUPPORTED_CLUSTER_VERSION);
            entry.enable_stored_value_bounds();
            let marked = serde_json::to_string(&entry).unwrap();
            assert!(
                cluster_version(&marked) > V0_17_0_SUPPORTED_CLUSTER_VERSION,
                "{marked}"
            );
        }
        // A marked entry whose stamp does not match its flags fails closed.
        let err = serde_json::from_str::<ReplicatedCommand>(
            r#"{"command":{"ResolveIncident":{"incident_key":7}},"now":1,"stored_value_bounds":true}"#,
        )
        .err()
        .map(|e| e.to_string())
        .unwrap_or_default();
        assert!(err.contains("does not match its latch flags"), "{err}");
    }

    /// #2390 cross-release replica test (previous release <-> HEAD, mixed
    /// membership). The previous-release member's events are NOT modelled by
    /// HEAD code: they are the checked-in output of v0.17.0's own engine
    /// (`fixtures/bounds_cross_release.json`, generated by
    /// `scripts/bounds-cross-release/gen.sh`), one command just above each
    /// limit the budget audit added. The same log is replayed through two HEAD
    /// members via the real Raft apply path:
    ///
    /// - unmarked entries (what a leader writes before every member advertises
    ///   `stored-value-bounds-v1`, and everything a previous release wrote)
    ///   must produce events — and therefore keys — identical to the previous
    ///   release's;
    /// - the same commands marked for the bounds: both HEAD members agree, and
    ///   every limit takes effect (an incident per FEEL limit, the deep
    ///   command value refused). Such an entry never ships to a member without
    ///   the capability (`a_bounds_marked_entry_requires_stored_value_bounds`).
    #[tokio::test]
    async fn input_bounds_cross_release_events_and_keys_match_previous_release() {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../fixtures/bounds_cross_release.json"))
                .expect("fixture");
        let entries = fixture["entries"].as_array().expect("entries");
        assert_eq!(entries.len(), 10);
        let log = |marked: bool| -> Vec<ReplicatedCommand> {
            entries
                .iter()
                .map(|e| {
                    let command: Command =
                        serde_json::from_value(e["command"].clone()).expect("command");
                    let mut item = ReplicatedCommand::new(command, e["now"].as_u64().expect("now"));
                    item.budget_semantics = BUDGET_SEMANTICS_PER_INSTANCE;
                    item.stored_value_bounds = marked;
                    item
                })
                .collect()
        };
        let mut runs: Vec<Vec<serde_json::Value>> = Vec::new();
        for marked in [false, false, true, true] {
            let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
            let sm: Arc<PartitionStateMachine> =
                Arc::new(PartitionStateMachine::new_temp(engine.clone(), 0).expect("sm"));
            let mut out = Vec::new();
            for (index, item) in log(marked).into_iter().enumerate() {
                // Through the wire, as a follower receives it.
                let bytes = serde_json::to_vec(&ReplicatedBatch::new(vec![item])).unwrap();
                let batch: ReplicatedBatch = serde_json::from_slice(&bytes).expect("decodes");
                let applied = apply_entry(&sm, index as u64 + 1, batch.items)
                    .await
                    .expect("apply");
                let events: Vec<&Event> = applied
                    .iter()
                    .flat_map(|r| r.items.iter().flat_map(|i| i.events.iter()))
                    .collect();
                out.push(serde_json::to_value(events).unwrap());
            }
            runs.push(out);
        }
        assert_eq!(runs[0], runs[1], "HEAD members agree on unmarked entries");
        assert_eq!(runs[2], runs[3], "HEAD members agree on marked entries");
        for (index, entry) in entries.iter().enumerate() {
            assert_eq!(
                runs[0][index], entry["events"],
                "entry {index}: an unmarked entry must produce the previous release's events and keys"
            );
        }
        let incident = |events: &serde_json::Value| {
            events
                .as_array()
                .into_iter()
                .flatten()
                .any(|e| e.get("IncidentRaised").is_some())
        };
        let marked = &runs[2];
        // Entries 5..8: the FEEL depth, dotted target and sort-step limits
        // raise an incident; the over-long clock yields null either way.
        assert!(incident(&marked[5]) && incident(&marked[6]) && incident(&marked[7]));
        assert_eq!(
            marked[8], runs[0][8],
            "clock text past the bound is null in both"
        );
        // Entry 9: the deep command value is refused, so it journals nothing.
        assert_eq!(marked[9], serde_json::json!([]));
        assert!(runs[0][5..].iter().all(|e| !incident(e)));
    }

    /// #2370: an entry carrying a budget stamp this build does not know (one
    /// built in memory, bypassing the decode check) fails closed at apply and
    /// journals nothing, instead of running under guessed semantics.
    #[tokio::test]
    async fn unknown_budget_semantics_fails_the_entry_closed() {
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let sm: Arc<PartitionStateMachine> =
            Arc::new(PartitionStateMachine::new_temp(engine.clone(), 0).expect("sm"));
        let mut item = ReplicatedCommand::new(deploy_command(), 1);
        item.budget_semantics = BUDGET_SEMANTICS_CURRENT + 1;
        assert!(apply_entry(&sm, 1, vec![item]).await.is_err());
        assert!(
            engine
                .with(|j| j.engine().state().processes.is_empty())
                .await,
            "the failed entry journals nothing"
        );
    }

    /// Boots a single-partition state machine over a fresh engine backed by a
    /// cold-spill store at `store_path`, returning the engine handle + SM.
    async fn cold_backed_sm(
        store_path: &std::path::Path,
    ) -> (DeepthiHandle, Arc<PartitionStateMachine>) {
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        engine
            .with({
                let store_path = store_path.to_path_buf();
                move |j| {
                    let store = Arc::new(
                        nano_server_storage::varspill::VarSpillStore::open(Some(&store_path))
                            .expect("open cold-spill store"),
                    );
                    j.set_cold_spill(store, 1, 0);
                }
            })
            .await;
        let sm: Arc<PartitionStateMachine> =
            Arc::new(PartitionStateMachine::new_temp(engine.clone(), 0).expect("sm"));
        (engine, sm)
    }

    /// Deploys `wait_process_command`, creates an instance, activates its
    /// `demo-work` job, then expires the activation lock (entry 4) so the instance
    /// goes idle and becomes cold-spillable. Returns `(job_key, instance_key)`.
    async fn setup_parked_job(
        sm: &Arc<PartitionStateMachine>,
        engine: &DeepthiHandle,
    ) -> (u64, u64) {
        let setup = [
            ReplicatedCommand::new(wait_process_command(), 1),
            ReplicatedCommand::new(Command::create_instance("w"), 2),
            ReplicatedCommand::new(Command::activate_jobs("demo-work", "w", 1, 60_000, 3), 3),
            // Release the activation lock so the parked instance goes idle and is
            // cold-spillable (a locked job keeps its instance hot).
            ReplicatedCommand::new(Command::ExpireJobs { now: 64_000 }, 64_000),
        ];
        let mut job_key = None;
        for (i, cmd) in setup.into_iter().enumerate() {
            let outcome = apply_entry(sm, (i + 1) as u64, vec![cmd])
                .await
                .expect("setup entry applies");
            if i == 2 {
                job_key = outcome[0].items[0].events.iter().find_map(|e| match e {
                    Event::JobActivated { job_key, .. } => Some(*job_key),
                    _ => None,
                });
            }
        }
        let job_key = job_key.expect("activation produced a job");
        let instance_key = engine
            .with(|j| j.state().instances.keys().next().copied())
            .await
            .expect("one live instance");
        (job_key, instance_key)
    }

    /// Corrupts `instance_key`'s cold row in the store at `store_path` so any
    /// read of it fails environmentally (`EngineError::InstanceUnavailable`).
    fn corrupt_cold_row(store_path: &std::path::Path, instance_key: u64) {
        let conn = rusqlite::Connection::open(store_path).expect("open store");
        assert_eq!(
            conn.execute(
                "UPDATE cold SET snapshot = 'not-json{{' WHERE key = ?1",
                [instance_key as i64],
            )
            .expect("corrupt"),
            1
        );
    }

    /// The core defect (#1405): a batch whose LATER command hits an unreadable
    /// cold row on this replica must fail the WHOLE entry closed — `last_applied`
    /// must NOT advance and the failed command must journal nothing — so a healthy
    /// peer that applies the batch does not diverge from this replica.
    #[tokio::test]
    async fn apply_fails_closed_on_unreadable_state_instead_of_advancing_last_applied() {
        let store_dir = unique_log_dir("1405-failclosed");
        std::fs::create_dir_all(&store_dir).expect("store dir");
        let store_path = store_dir.join("replica.sqlite");
        let (engine, sm) = cold_backed_sm(&store_path).await;
        let (job_key, instance_key) = setup_parked_job(&sm, &engine).await;

        // Spill the instance cold, then corrupt its row so the CompleteJob read
        // fails environmentally on THIS replica.
        engine
            .with(|j| assert_eq!(j.force_cold_spill_all(), 1, "spilled cold"))
            .await;
        corrupt_cold_row(&store_path, instance_key);

        // A batch [deploy, complete_job]: the deploy succeeds, the completion hits
        // the unreadable row. The whole entry must abort closed at index 5.
        let batch = vec![
            ReplicatedCommand::new(deploy_command(), 5),
            ReplicatedCommand::new(Command::complete_job(job_key), 6),
        ];
        let refused = apply_entry(&sm, 5, batch).await;
        assert!(refused.is_err(), "the impaired replica fails closed");
        let (applied, _) = sm.clone().applied_state().await.expect("applied_state");
        assert_eq!(
            applied.map(|l| l.index),
            Some(4),
            "last_applied stays at the pre-batch index (4), never advanced past the \
             command a healthy replica applied"
        );

        let _ = std::fs::remove_dir_all(&store_dir);
    }

    /// Finding #2 (data loss): a batch mixing a DETERMINISTIC rejection with an
    /// independent later valid command must apply the valid command — the
    /// rejection is per-command, not a batch abort. `[CompleteJob(unknown),
    /// DeployProcess(valid)]` must still deploy.
    #[tokio::test]
    async fn deterministic_rejection_does_not_drop_later_independent_commands() {
        let store_dir = unique_log_dir("1405-detrej");
        std::fs::create_dir_all(&store_dir).expect("store dir");
        let store_path = store_dir.join("replica.sqlite");
        let (engine, sm) = cold_backed_sm(&store_path).await;

        // Entry 1: [CompleteJob(unknown key) -> deterministic JobNotFound,
        //           DeployProcess(valid) -> must still apply].
        let batch = vec![
            ReplicatedCommand::new(Command::complete_job(999_999), 1),
            ReplicatedCommand::new(deploy_command(), 2),
        ];
        let outcome = apply_entry(&sm, 1, batch)
            .await
            .expect("the entry applies (no environmental failure)");
        let items = &outcome[0].items;
        assert_eq!(items.len(), 2, "both commands get a per-command outcome");
        assert!(
            items[0].error.is_some(),
            "the unknown-job completion is a per-command rejection (got {:?})",
            items[0]
        );
        assert!(
            items[1].error.is_none() && !items[1].events.is_empty(),
            "the independent valid deploy is NOT dropped by the earlier rejection \
             (got {:?})",
            items[1]
        );
        // The deploy actually landed in replicated state.
        let procs = engine.with(|j| j.state().processes.len()).await;
        assert_eq!(
            procs, 1,
            "the valid deploy was applied, not silently dropped"
        );
        // And the entry was consumed (last_applied advanced) — deterministic
        // rejections keep replicas in lockstep.
        let (applied, _) = sm.clone().applied_state().await.expect("applied_state");
        assert_eq!(applied.map(|l| l.index), Some(1));

        let _ = std::fs::remove_dir_all(&store_dir);
    }

    /// Spawns an engine over the durable SEGMENTED journal rooted at `dir`
    /// (replaying whatever it already holds).
    fn durable_engine(dir: &std::path::Path) -> DeepthiHandle {
        let (journal, _) = Journal::open_segmented(dir).expect("open segmented journal");
        DeepthiHandle::spawn(journal, 0, None)
    }

    /// Attaches the cold-spill store at `store_path` to `engine`.
    async fn attach_cold(engine: &DeepthiHandle, store_path: &std::path::Path) {
        let store_path = store_path.to_path_buf();
        engine
            .with(move |j| {
                let store = Arc::new(
                    nano_server_storage::varspill::VarSpillStore::open(Some(&store_path))
                        .expect("open cold-spill store"),
                );
                j.set_cold_spill(store, 1, 0);
            })
            .await;
    }

    /// Deterministically shuts a durable engine down: swaps its journal out of
    /// the actor and drops it HERE, which joins the journal's writer thread
    /// (`Journal::drop`). On return every acked write is on disk and no writer
    /// still holds the journal open — so a reopen can never race the old
    /// writer (the detached actor thread drops only the in-memory stand-in).
    async fn shutdown_engine(engine: DeepthiHandle) {
        let journal = engine
            .with(|j| std::mem::replace(j, Journal::in_memory_partition(0)))
            .await;
        drop(engine);
        drop(journal);
    }

    /// The commands of the entry the impaired replica fails closed on: a
    /// DETERMINISTIC rejection, a NON-IDEMPOTENT create, then the completion
    /// that hits the unreadable cold row.
    fn failing_entry(job_key: u64) -> Vec<ReplicatedCommand> {
        vec![
            ReplicatedCommand::new(Command::complete_job(999_999), 5),
            ReplicatedCommand::new(Command::create_instance("w"), 6),
            ReplicatedCommand::new(Command::complete_job(job_key), 7),
        ]
    }

    /// Crash/restart proof (#1405): an impaired replica fails closed on a
    /// committed entry `[CompleteJob(unknown), CreateInstance, CompleteJob(
    /// unreadable)]` whose NON-IDEMPOTENT create already ran against live
    /// state. Entry-level atomicity means the journal saw NONE of it: reopening
    /// the real disk-backed journal shows zero instances from the entry and an
    /// applied index still at the previous entry. Re-applying after the store
    /// heals yields exactly one new instance, byte-identical to a clean replica
    /// — with the deterministic rejection ahead of the create in the same
    /// entry (the old per-command-ordinal drift shape).
    #[tokio::test]
    async fn failed_closed_entry_journals_nothing_and_reapplies_exactly_once() {
        let store_dir = unique_log_dir("1405-restart");
        std::fs::create_dir_all(&store_dir).expect("store dir");
        let store_path = store_dir.join("replica.sqlite");
        let journal_dir = store_dir.join("journal");

        // Phase 1: the impaired replica fails closed on entry 5.
        let (job_key, instance_key) = {
            let engine = durable_engine(&journal_dir);
            attach_cold(&engine, &store_path).await;
            let sm: Arc<PartitionStateMachine> =
                Arc::new(PartitionStateMachine::new_temp(engine.clone(), 0).expect("sm"));
            let (job_key, instance_key) = setup_parked_job(&sm, &engine).await;
            engine
                .with(|j| assert_eq!(j.force_cold_spill_all(), 1, "spilled cold"))
                .await;
            corrupt_cold_row(&store_path, instance_key);
            assert!(apply_entry(&sm, 5, failing_entry(job_key)).await.is_err());
            let (applied, _) = sm.clone().applied_state().await.expect("applied_state");
            assert_eq!(applied.map(|l| l.index), Some(4));
            drop(sm);
            shutdown_engine(engine).await;
            (job_key, instance_key)
        };

        // Phase 2: RESTART over the same durable journal. NOTHING of entry 5
        // is journaled: no instance from its create, applied index still 4.
        let engine2 = durable_engine(&journal_dir);
        let keys: Vec<u64> = engine2
            .with(|j| j.state().instances.keys().copied().collect())
            .await;
        assert_eq!(
            keys,
            vec![instance_key],
            "only the setup instance: the failed-closed entry's create was never journaled"
        );
        assert_eq!(
            engine2.with(|j| j.raft_applied().map(|(i, _)| i)).await,
            Some(4),
            "the journal's applied-entry record still names entry 4"
        );

        heal_cold_row(&store_path, instance_key);
        attach_cold(&engine2, &store_path).await;
        let sm2: Arc<PartitionStateMachine> =
            Arc::new(PartitionStateMachine::new_temp(engine2.clone(), 0).expect("sm"));
        sm2.seed_last_applied_from_journal()
            .await
            .expect("seed from journal");
        let (seeded, _) = sm2.clone().applied_state().await.expect("applied_state");
        assert_eq!(seeded.map(|l| l.index), Some(4), "seeded from the journal");

        let recovered = apply_entry(&sm2, 5, failing_entry(job_key))
            .await
            .expect("the healed replica re-applies the entry");
        let items = &recovered[0].items;
        assert!(
            items[0].error.is_some(),
            "the unknown-job rejection replicates"
        );
        assert!(
            items[1].error.is_none() && items[2].error.is_none(),
            "create + completion apply after recovery (got {items:?})"
        );
        let created = items
            .iter()
            .flat_map(|i| i.events.iter())
            .filter(|e| matches!(e, Event::ProcessInstanceCreated { .. }))
            .count();
        assert_eq!(created, 1, "the create executed exactly once");

        // Parity with a CLEAN replica that applied the same entry first time.
        let clean_dir = unique_log_dir("1405-restart-clean");
        std::fs::create_dir_all(&clean_dir).expect("clean store dir");
        let (clean_engine, clean_sm) = cold_backed_sm(&clean_dir.join("replica.sqlite")).await;
        let (clean_job, _) = setup_parked_job(&clean_sm, &clean_engine).await;
        assert_eq!(clean_job, job_key, "same key sequence on the clean replica");
        let clean = apply_entry(&clean_sm, 5, failing_entry(job_key))
            .await
            .expect("clean replica applies the entry");
        assert!(clean[0].items[1].error.is_none() && clean[0].items[2].error.is_none());

        let recovered_snapshot = engine2.with(|j| j.engine().snapshot()).await;
        let clean_snapshot = clean_engine.with(|j| j.engine().snapshot()).await;
        assert_eq!(
            recovered_snapshot.state, clean_snapshot.state,
            "recovered replica is byte-identical to the clean replica"
        );

        drop(sm2);
        shutdown_engine(engine2).await;
        let _ = std::fs::remove_dir_all(&store_dir);
        let _ = std::fs::remove_dir_all(&clean_dir);
    }

    /// Heals `instance_key`'s cold row at `store_path` with the bytes a
    /// healthy replica holds after [`setup_parked_job`].
    fn heal_cold_row(store_path: &std::path::Path, instance_key: u64) {
        let snap = {
            let mut e = nanobpmn_engine_core::Engine::with_partition(0);
            let _ = e.apply_command_at(wait_process_command(), 1).expect("d");
            let _ = e
                .apply_command_at(Command::create_instance("w"), 2)
                .expect("c");
            let _ = e
                .apply_command_at(Command::activate_jobs("demo-work", "w", 1, 60_000, 3), 3)
                .expect("a");
            let _ = e
                .apply_command_at(Command::ExpireJobs { now: 64_000 }, 64_000)
                .expect("x");
            e.snapshot_instance(instance_key)
                .expect("instance snapshot")
        };
        let store = nano_server_storage::varspill::VarSpillStore::open(Some(store_path))
            .expect("reopen store");
        store.put_cold(instance_key, &snap).expect("heal the row");
    }

    /// Fencing after an abort (#1405): once an entry fails closed, the live
    /// engine holds its partial, non-durable effects, so even after the cold
    /// read CLEARS a periodic checkpoint must not persist them. Abort → heal →
    /// checkpoint tick → restart: the journal-rebuilt replica holds no trace of
    /// the refused entry, so re-applying it creates exactly once.
    #[tokio::test]
    async fn aborted_entry_fences_checkpoints_until_rebuilt() {
        let store_dir = unique_log_dir("1405-fence");
        std::fs::create_dir_all(&store_dir).expect("store dir");
        let store_path = store_dir.join("replica.sqlite");
        let journal_dir = store_dir.join("journal");
        let job_key = {
            let engine = durable_engine(&journal_dir);
            attach_cold(&engine, &store_path).await;
            let sm: Arc<PartitionStateMachine> =
                Arc::new(PartitionStateMachine::new_temp(engine.clone(), 0).expect("sm"));
            let (job_key, instance_key) = setup_parked_job(&sm, &engine).await;
            engine
                .with(|j| assert_eq!(j.force_cold_spill_all(), 1, "spilled cold"))
                .await;
            corrupt_cold_row(&store_path, instance_key);
            assert!(apply_entry(&sm, 5, failing_entry(job_key)).await.is_err());
            // The cold read clears, then the periodic checkpoint ticks.
            heal_cold_row(&store_path, instance_key);
            assert!(engine.with(|j| j.is_fenced()).await, "fenced after abort");
            assert!(
                engine.with(|j| j.snapshot_and_rotate()).await.is_none(),
                "a checkpoint of the aborted prefix is refused"
            );
            assert!(
                engine
                    .with(|j| j.snapshot_and_rotate_lean())
                    .await
                    .is_none()
            );
            assert!(engine.with(|j| j.try_engine_snapshot()).await.is_none());
            // The streaming capture paths (production non-lean checkpoint loop
            // and the Raft snapshot builder) are fenced too.
            assert!(
                engine
                    .with(|j| j.streaming_snapshot_and_rotate())
                    .await
                    .is_none(),
                "a streaming checkpoint of the aborted prefix is refused"
            );
            assert!(
                engine
                    .with(|j| j.streaming_snapshot_parts())
                    .await
                    .is_none(),
                "a Raft snapshot capture of the aborted prefix is refused"
            );
            let mut builder = sm.clone().get_snapshot_builder().await;
            assert!(
                builder.build_snapshot().await.is_err(),
                "the Raft snapshot builder fails closed while fenced"
            );
            // Leader-local soft activation bypasses `apply_command_at`; it too
            // must hand out no work from the aborted prefix.
            assert!(
                engine
                    .with(|j| j.select_activatable_job_keys("demo-work", 10, u64::MAX / 2, false))
                    .await
                    .is_empty()
            );
            assert!(
                engine
                    .with(|j| j.activate_jobs_with_fetch("demo-work", "x", 10, 1, 1, Vec::new()))
                    .await
                    .is_empty()
            );
            assert!(
                engine
                    .with(move |j| j.resident_activated_job(job_key))
                    .await
                    .is_none()
            );
            assert!(
                engine
                    .with(|j| j.apply_command_at(Command::create_instance("w"), 9))
                    .await
                    .is_err_and(|e| e.is_environmental()),
                "no further mutation while fenced"
            );
            drop(sm);
            shutdown_engine(engine).await;
            job_key
        };
        let engine = durable_engine(&journal_dir);
        assert_eq!(
            engine.with(|j| j.state().instances.len()).await,
            1,
            "only the setup instance: nothing of the refused entry was checkpointed"
        );
        attach_cold(&engine, &store_path).await;
        let sm: Arc<PartitionStateMachine> =
            Arc::new(PartitionStateMachine::new_temp(engine.clone(), 0).expect("sm"));
        sm.seed_last_applied_from_journal().await.expect("seed");
        let out = apply_entry(&sm, 5, failing_entry(job_key))
            .await
            .expect("re-apply after rebuild");
        let created = out[0]
            .items
            .iter()
            .flat_map(|i| i.events.iter())
            .filter(|e| matches!(e, Event::ProcessInstanceCreated { .. }))
            .count();
        assert_eq!(created, 1);
        assert_eq!(
            engine.with(|j| j.state().instances.len()).await,
            2,
            "no duplicate"
        );
        drop(sm);
        shutdown_engine(engine).await;
        let _ = std::fs::remove_dir_all(&store_dir);
    }

    /// #2241 review: the repair probe takes the partition's LOG dir (the one
    /// `bootstrap_member` is given) and must find the snapshot the state
    /// machine wrote under its `snapshots/` subdirectory — probing the log dir
    /// itself saw every real compaction as "missing" and fenced the owner.
    #[tokio::test]
    async fn durable_snapshot_index_probes_the_log_dirs_snapshot_subdir() {
        let dir = unique_log_dir("2241-durable-snap");
        let snap_dir = dir.join("snapshots");
        assert_eq!(durable_snapshot_index(&dir), None);
        let engine = durable_engine(&dir.join("journal"));
        let mut sm = Arc::new(
            PartitionStateMachine::new(
                engine.clone(),
                0,
                snap_dir.clone(),
                None,
                0,
                false,
                Arc::new(AtomicU64::new(u64::MAX)),
            )
            .expect("sm"),
        );
        apply_entry(
            &sm,
            1,
            vec![ReplicatedCommand::new(wait_process_command(), 1)],
        )
        .await
        .expect("1");
        let mut builder = sm.get_snapshot_builder().await;
        let _ = builder.build_snapshot().await.expect("snapshot at 1");
        drop(builder);
        drop(sm);
        shutdown_engine(engine).await;
        assert_eq!(durable_snapshot_index(&dir), Some(1));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Boot-state selection (#1405): a durable journal AHEAD of the Raft
    /// snapshot must win. Restoring the older snapshot over the journal-rebuilt
    /// engine would discard the journaled suffix and make openraft re-execute
    /// it — a duplicate `ProcessInstanceCreated` and shifted key counters.
    #[tokio::test]
    async fn boot_prefers_a_journal_ahead_of_an_older_snapshot() {
        let dir = unique_log_dir("1405-boot-newest");
        let journal_dir = dir.join("journal");
        let snap_dir = dir.join("snapshots");
        let new_sm = |engine: &DeepthiHandle| -> Arc<PartitionStateMachine> {
            Arc::new(
                PartitionStateMachine::new(
                    engine.clone(),
                    0,
                    snap_dir.clone(),
                    None,
                    0,
                    false,
                    Arc::new(AtomicU64::new(u64::MAX)),
                )
                .expect("sm"),
            )
        };
        let one = |command: Command, now: u64| vec![ReplicatedCommand::new(command, now)];
        let before = {
            let engine = durable_engine(&journal_dir);
            let mut sm = new_sm(&engine);
            apply_entry(&sm, 1, one(wait_process_command(), 1))
                .await
                .expect("1");
            apply_entry(&sm, 2, one(Command::create_instance("w"), 2))
                .await
                .expect("2");
            let mut builder = sm.get_snapshot_builder().await;
            let _ = builder.build_snapshot().await.expect("snapshot at 2");
            apply_entry(&sm, 3, one(Command::create_instance("w"), 3))
                .await
                .expect("3");
            let state = engine.with(|j| j.engine().snapshot().state).await;
            drop(sm);
            shutdown_engine(engine).await;
            state
        };
        let engine = durable_engine(&journal_dir);
        let sm = new_sm(&engine);
        let (adopted, _) = sm.clone().applied_state().await.expect("applied");
        assert_eq!(adopted.map(|l| l.index), Some(2), "the snapshot is older");
        sm.restore_newest_boot_state().await.expect("boot state");
        let (applied, _) = sm.clone().applied_state().await.expect("applied");
        assert_eq!(
            applied.map(|l| l.index),
            Some(3),
            "the journal's index wins"
        );
        let after = engine.with(|j| j.engine().snapshot().state).await;
        assert_eq!(
            after, before,
            "journal state kept: no suffix lost, no counter shift"
        );
        drop(sm);
        shutdown_engine(engine).await;

        // The converse: a snapshot strictly AHEAD of the journal is restored.
        let fresh = unique_log_dir("1405-boot-snapshot-ahead").join("journal");
        let engine = durable_engine(&fresh);
        let sm = new_sm(&engine);
        sm.restore_newest_boot_state().await.expect("boot state");
        assert_eq!(engine.with(|j| j.state().instances.len()).await, 1);
        let (applied, _) = sm.clone().applied_state().await.expect("applied");
        assert_eq!(applied.map(|l| l.index), Some(2), "the snapshot's index");
        drop(sm);
        shutdown_engine(engine).await;
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(fresh.parent().expect("parent"));
    }

    /// Adopting a NEWER Raft snapshot over an older journal must make that
    /// snapshot the journal's recovery base (#1405). Otherwise, once a later
    /// entry is journaled (with a newer applied-entry record), the next restart
    /// prefers the journal — which never held the snapshot's state — and loses
    /// everything only the snapshot carried. Restart must yield snapshot +
    /// suffix, identical to a peer that applied every entry.
    #[tokio::test]
    async fn adopted_snapshot_becomes_the_journal_recovery_base() {
        let dir = unique_log_dir("1405-adopt-base");
        let snap_dir = dir.join("snapshots");
        let new_sm = |engine: &DeepthiHandle, snaps: &std::path::Path| {
            Arc::new(
                PartitionStateMachine::new(
                    engine.clone(),
                    0,
                    snaps.to_path_buf(),
                    None,
                    0,
                    false,
                    Arc::new(AtomicU64::new(u64::MAX)),
                )
                .expect("sm"),
            )
        };
        let one = |command: Command, now: u64| vec![ReplicatedCommand::new(command, now)];
        // The reference peer: entries 1..=3, a snapshot at 3, then entry 4.
        let expected = {
            let engine = durable_engine(&dir.join("peer"));
            let mut sm = new_sm(&engine, &snap_dir);
            apply_entry(&sm, 1, one(wait_process_command(), 1))
                .await
                .expect("1");
            for i in 2..=3 {
                apply_entry(&sm, i, one(Command::create_instance("w"), i))
                    .await
                    .expect("create");
            }
            let mut builder = sm.get_snapshot_builder().await;
            let _ = builder.build_snapshot().await.expect("snapshot at 3");
            apply_entry(&sm, 4, one(Command::create_instance("w"), 4))
                .await
                .expect("4");
            let state = engine.with(|j| j.engine().snapshot().state).await;
            drop(sm);
            shutdown_engine(engine).await;
            state
        };
        // A replica whose journal only reached entry 1 (its own snapshots
        // elsewhere), then boots over the shared NEWER snapshot at 3.
        let journal_dir = dir.join("replica");
        {
            let engine = durable_engine(&journal_dir);
            let sm = new_sm(&engine, &dir.join("own-snapshots"));
            apply_entry(&sm, 1, one(wait_process_command(), 1))
                .await
                .expect("1");
            drop(sm);
            shutdown_engine(engine).await;
        }
        {
            let engine = durable_engine(&journal_dir);
            let sm = new_sm(&engine, &snap_dir);
            sm.restore_newest_boot_state()
                .await
                .expect("adopt snapshot");
            let (applied, _) = sm.clone().applied_state().await.expect("applied");
            assert_eq!(applied.map(|l| l.index), Some(3), "snapshot adopted");
            apply_entry(&sm, 4, one(Command::create_instance("w"), 4))
                .await
                .expect("4");
            drop(sm);
            shutdown_engine(engine).await;
        }
        // Restart: the journal (now at 4) wins and must hold the snapshot base.
        let engine = durable_engine(&journal_dir);
        let sm = new_sm(&engine, &snap_dir);
        sm.restore_newest_boot_state().await.expect("boot state");
        let (applied, _) = sm.clone().applied_state().await.expect("applied");
        assert_eq!(applied.map(|l| l.index), Some(4), "the journal wins");
        let after = engine.with(|j| j.engine().snapshot().state).await;
        assert_eq!(after, expected, "snapshot + suffix, nothing lost");
        drop(sm);
        shutdown_engine(engine).await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A RUNTIME snapshot install (openraft's `install_snapshot`, a lagging
    /// replica catching up) must make the installed state the journal's recovery
    /// base exactly like boot-time adoption (#1405) — both go through the one
    /// `adopt_engine_snapshot` routine. Otherwise: journal at entry 1, install a
    /// snapshot at 3, journal entry 4, restart -> the journal (now at 4) wins but
    /// only holds entries 1 and 4, silently losing every snapshot-only instance.
    #[tokio::test]
    async fn runtime_installed_snapshot_becomes_the_journal_recovery_base() {
        let dir = unique_log_dir("1405-install-base");
        let new_sm = |engine: &DeepthiHandle, snaps: &std::path::Path| {
            Arc::new(
                PartitionStateMachine::new(
                    engine.clone(),
                    0,
                    snaps.to_path_buf(),
                    None,
                    0,
                    false,
                    Arc::new(AtomicU64::new(u64::MAX)),
                )
                .expect("sm"),
            )
        };
        let one = |command: Command, now: u64| vec![ReplicatedCommand::new(command, now)];
        // The reference peer: entries 1..=3, a snapshot at 3, then entry 4.
        let peer = durable_engine(&dir.join("peer"));
        let mut peer_sm = new_sm(&peer, &dir.join("peer-snapshots"));
        apply_entry(&peer_sm, 1, one(wait_process_command(), 1))
            .await
            .expect("1");
        for i in 2..=3 {
            apply_entry(&peer_sm, i, one(Command::create_instance("w"), i))
                .await
                .expect("create");
        }
        let mut builder = peer_sm.get_snapshot_builder().await;
        let snap = builder.build_snapshot().await.expect("snapshot at 3");
        let mut bytes = Vec::new();
        {
            use tokio::io::AsyncReadExt;
            let mut reader = snap.snapshot;
            reader.read_to_end(&mut bytes).await.expect("read body");
        }
        apply_entry(&peer_sm, 4, one(Command::create_instance("w"), 4))
            .await
            .expect("4");
        let expected = peer.with(|j| j.engine().snapshot().state).await;
        drop(peer_sm);
        shutdown_engine(peer).await;

        // A replica whose journal reached only entry 1 installs the snapshot at
        // runtime, then journals entry 4.
        let journal_dir = dir.join("replica");
        let snaps = dir.join("replica-snapshots");
        {
            let engine = durable_engine(&journal_dir);
            let mut sm = new_sm(&engine, &snaps);
            apply_entry(&sm, 1, one(wait_process_command(), 1))
                .await
                .expect("1");
            let mut received = sm
                .begin_receiving_snapshot()
                .await
                .expect("begin receiving");
            {
                use tokio::io::AsyncWriteExt;
                received.write_all(&bytes).await.expect("write body");
                received.flush().await.expect("flush body");
            }
            sm.install_snapshot(&snap.meta, received)
                .await
                .expect("install snapshot");
            apply_entry(&sm, 4, one(Command::create_instance("w"), 4))
                .await
                .expect("4");
            drop(sm);
            shutdown_engine(engine).await;
        }
        // Crash-restart: the journal (at 4) wins and must hold the installed base.
        let engine = durable_engine(&journal_dir);
        let sm = new_sm(&engine, &snaps);
        sm.restore_newest_boot_state().await.expect("boot state");
        let (applied, _) = sm.clone().applied_state().await.expect("applied");
        assert_eq!(applied.map(|l| l.index), Some(4), "the journal wins");
        let after = engine.with(|j| j.engine().snapshot().state).await;
        assert_eq!(after, expected, "installed snapshot + suffix, nothing lost");
        drop(sm);
        shutdown_engine(engine).await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A LEGACY snapshot body (pre-#1405: decodes with `raft_applied = None`)
    /// adopted at runtime and interrupted BEFORE the Raft snapshot pointer is
    /// published must still boot at the snapshot's applied index: the
    /// checkpointed base derives its applied record from the snapshot's Raft
    /// meta. Otherwise the restart keeps the adopted engine state but seeds
    /// `last_applied = None`, and openraft re-executes the committed creates.
    #[tokio::test]
    async fn legacy_snapshot_adoption_interrupted_before_pointer_keeps_applied_index() {
        let dir = unique_log_dir("1405-legacy-adopt");
        let new_sm = |engine: &DeepthiHandle, snaps: &std::path::Path| {
            Arc::new(
                PartitionStateMachine::new(
                    engine.clone(),
                    0,
                    snaps.to_path_buf(),
                    None,
                    0,
                    false,
                    Arc::new(AtomicU64::new(u64::MAX)),
                )
                .expect("sm"),
            )
        };
        let one = |command: Command, now: u64| vec![ReplicatedCommand::new(command, now)];
        let peer = durable_engine(&dir.join("peer"));
        let mut peer_sm = new_sm(&peer, &dir.join("peer-snapshots"));
        apply_entry(&peer_sm, 1, one(wait_process_command(), 1))
            .await
            .expect("1");
        for i in 2..=3 {
            apply_entry(&peer_sm, i, one(Command::create_instance("w"), i))
                .await
                .expect("create");
        }
        let mut builder = peer_sm.get_snapshot_builder().await;
        let snap = builder.build_snapshot().await.expect("snapshot at 3");
        let mut bytes = Vec::new();
        {
            use tokio::io::AsyncReadExt;
            let mut reader = snap.snapshot;
            reader.read_to_end(&mut bytes).await.expect("read body");
        }
        let expected = peer.with(|j| j.engine().snapshot().state).await;
        drop(peer_sm);
        shutdown_engine(peer).await;
        let mut legacy =
            nano_server_storage::snapstream::read_streaming_engine_snapshot_from(&bytes[..])
                .expect("decode body");
        legacy.raft_applied = None;

        let journal_dir = dir.join("replica");
        let snaps = dir.join("replica-snapshots");
        {
            let engine = durable_engine(&journal_dir);
            let sm = new_sm(&engine, &snaps);
            apply_entry(&sm, 1, one(wait_process_command(), 1))
                .await
                .expect("1");
            // Adopt + checkpoint, then "crash" before the pointer is published.
            sm.adopt_engine_snapshot(legacy, &snap.meta)
                .await
                .expect("adopt");
            drop(sm);
            shutdown_engine(engine).await;
        }
        let engine = durable_engine(&journal_dir);
        let sm = new_sm(&engine, &snaps);
        sm.restore_newest_boot_state().await.expect("boot state");
        let (applied, _) = sm.clone().applied_state().await.expect("applied");
        assert_eq!(
            applied.map(|l| l.index),
            Some(3),
            "the adopted base carries the snapshot's applied index"
        );
        let after = engine.with(|j| j.engine().snapshot().state).await;
        assert_eq!(after, expected, "adopted state survives the crash");
        drop(sm);
        shutdown_engine(engine).await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #1405: snapshot adoption must hold the journal checkpoint permit from
    /// BEFORE the engine restore through the base publication. Otherwise a
    /// periodic checkpoint could capture the adopted state (overwriting its
    /// variables) before adoption publishes the rebase floor. Barrier: the test
    /// holds the permit; adoption must not touch the engine until it is freed.
    #[tokio::test]
    async fn adoption_holds_checkpoint_permit_across_restore_and_publication() {
        let dir = unique_log_dir("1405-adopt-permit");
        let new_sm = |engine: &DeepthiHandle, snaps: &std::path::Path| {
            Arc::new(
                PartitionStateMachine::new(
                    engine.clone(),
                    0,
                    snaps.to_path_buf(),
                    None,
                    0,
                    false,
                    Arc::new(AtomicU64::new(u64::MAX)),
                )
                .expect("sm"),
            )
        };
        let one = |command: Command, now: u64| vec![ReplicatedCommand::new(command, now)];
        let peer = durable_engine(&dir.join("peer"));
        let mut peer_sm = new_sm(&peer, &dir.join("peer-snapshots"));
        apply_entry(&peer_sm, 1, one(wait_process_command(), 1))
            .await
            .expect("1");
        for i in 2..=3 {
            apply_entry(&peer_sm, i, one(Command::create_instance("w"), i))
                .await
                .expect("create");
        }
        let mut builder = peer_sm.get_snapshot_builder().await;
        let snap = builder.build_snapshot().await.expect("snapshot at 3");
        let mut bytes = Vec::new();
        {
            use tokio::io::AsyncReadExt;
            let mut reader = snap.snapshot;
            reader.read_to_end(&mut bytes).await.expect("read body");
        }
        let expected = peer.with(|j| j.engine().snapshot().state).await;
        drop(peer_sm);
        shutdown_engine(peer).await;
        let captured =
            nano_server_storage::snapstream::read_streaming_engine_snapshot_from(&bytes[..])
                .expect("decode body");

        let engine = durable_engine(&dir.join("replica"));
        let sm = new_sm(&engine, &dir.join("replica-snapshots"));
        apply_entry(&sm, 1, one(wait_process_command(), 1))
            .await
            .expect("1");
        let before = engine.with(|j| j.engine().snapshot().state).await;
        let seg = engine
            .with(|j| j.seg_shared())
            .await
            .expect("segmented journal");
        let held = seg.try_checkpoint_permit().expect("gate free");
        let meta = snap.meta.clone();
        let adopting = tokio::spawn({
            let sm = Arc::clone(&sm);
            async move { sm.adopt_engine_snapshot(captured, &meta).await }
        });
        // Deterministic barrier: adoption signals just before it waits on the
        // permit. Had it restored the engine first, the state check below
        // would observe the adopted state.
        sm.adoption_permit_waiting.notified().await;
        assert!(!adopting.is_finished(), "adoption waits for the permit");
        assert_eq!(
            engine.with(|j| j.engine().snapshot().state).await,
            before,
            "the engine is not restored while another checkpoint holds the permit"
        );
        drop(held);
        adopting.await.expect("join").expect("adopt");
        assert_eq!(engine.with(|j| j.engine().snapshot().state).await, expected);
        assert!(
            seg.try_checkpoint_permit().is_some(),
            "the permit is released after publication"
        );
        drop(sm);
        shutdown_engine(engine).await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The round-robin start-dispatch cursor is the one engine field not
    /// derived from events, so a replica seeding `last_applied` from its
    /// journal (skipping command re-execution) must restore it from the
    /// journaled `RaftEntryApplied` record (#1405). Otherwise the restarted
    /// replica would route the next message start to a different partition
    /// than a peer that never restarted.
    #[tokio::test]
    async fn restarted_replica_routes_round_robin_starts_like_its_peer() {
        let dir = unique_log_dir("1405-rr");
        let snaps = dir.join("snapshots");
        let new_sm = |engine: &DeepthiHandle| {
            Arc::new(
                PartitionStateMachine::new(
                    engine.clone(),
                    0,
                    snaps.clone(),
                    None,
                    0,
                    false,
                    Arc::new(AtomicU64::new(u64::MAX)),
                )
                .expect("sm"),
            )
        };
        let boot = |path: std::path::PathBuf| async move {
            let engine = durable_engine(&path);
            engine.with(|j| j.set_num_partitions(4)).await;
            engine
        };
        let deploy = Command::DeployProcess(
            ProcessBuilder::new("m")
                .message_start_event("s", "go")
                .end_event("e")
                .connect("s", "e")
                .build()
                .expect("valid message-start process"),
        );
        let one = |command: Command, now: u64| vec![ReplicatedCommand::new(command, now)];
        let start = || Command::correlate_message("go", "");
        let journal_dir = dir.join("journal");
        // Both replicas apply entries 1..=3 (a deploy + two round-robin starts).
        let peer = boot(dir.join("peer")).await;
        let peer_sm = new_sm(&peer);
        let replica = boot(journal_dir.clone()).await;
        let replica_sm = new_sm(&replica);
        for sm in [&peer_sm, &replica_sm] {
            apply_entry(sm, 1, one(deploy.clone(), 1)).await.expect("1");
            apply_entry(sm, 2, one(start(), 2)).await.expect("2");
            apply_entry(sm, 3, one(start(), 3)).await.expect("3");
        }
        let rr = peer.with(|j| j.engine().start_dispatch_rr()).await;
        assert_eq!(rr, 2, "two round-robin starts advanced the cursor");
        // The replica restarts and seeds `last_applied` from its journal.
        drop(replica_sm);
        shutdown_engine(replica).await;
        let replica = boot(journal_dir).await;
        let replica_sm = new_sm(&replica);
        replica_sm
            .restore_newest_boot_state()
            .await
            .expect("boot state");
        let (applied, _) = replica_sm.clone().applied_state().await.expect("applied");
        assert_eq!(applied.map(|l| l.index), Some(3), "seeded from the journal");
        assert_eq!(
            replica.with(|j| j.engine().start_dispatch_rr()).await,
            rr,
            "cursor restored from the applied-entry record"
        );
        // The next start routes identically on both.
        apply_entry(&peer_sm, 4, one(start(), 4)).await.expect("4");
        apply_entry(&replica_sm, 4, one(start(), 4))
            .await
            .expect("4");
        assert_eq!(
            replica.with(|j| j.engine().snapshot()).await.state,
            peer.with(|j| j.engine().snapshot()).await.state,
        );
        assert_eq!(
            replica.with(|j| j.engine().start_dispatch_rr()).await,
            peer.with(|j| j.engine().start_dispatch_rr()).await,
        );
        // Audit (#1405): the key generator is the other scalar not stored as
        // state; it is derived from the replayed keys and must match too.
        assert_eq!(
            replica.with(|j| j.engine().snapshot().next_local).await,
            peer.with(|j| j.engine().snapshot().next_local).await,
        );
        drop(peer_sm);
        drop(replica_sm);
        shutdown_engine(peer).await;
        shutdown_engine(replica).await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A torn final frame drops the WHOLE entry (#1405): a crash mid-append of
    /// a two-command entry can never keep the first command without the
    /// second, nor the events without the applied-entry record.
    #[tokio::test]
    async fn torn_final_frame_drops_the_whole_entry() {
        let dir = unique_log_dir("1405-torn");
        let journal_dir = dir.join("journal");
        {
            let engine = durable_engine(&journal_dir);
            let sm: Arc<PartitionStateMachine> =
                Arc::new(PartitionStateMachine::new_temp(engine.clone(), 0).expect("sm"));
            apply_entry(
                &sm,
                1,
                vec![ReplicatedCommand::new(wait_process_command(), 1)],
            )
            .await
            .expect("entry 1");
            let two_creates = (0..2)
                .map(|i| ReplicatedCommand::new(Command::create_instance("w"), 2 + i))
                .collect();
            apply_entry(&sm, 2, two_creates).await.expect("entry 2");
            drop(sm);
            shutdown_engine(engine).await;
        }
        // Sanity: intact, the journal holds both creates of entry 2.
        {
            let engine = durable_engine(&journal_dir);
            assert_eq!(engine.with(|j| j.state().instances.len()).await, 2);
            shutdown_engine(engine).await;
        }
        // Tear the tail of entry 2's frame (a crash mid-append).
        let active = journal_dir.join(nano_server_storage::seglog::ACTIVE_NAME);
        let len = std::fs::metadata(&active).expect("active segment").len();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&active)
            .expect("open active")
            .set_len(len - 3)
            .expect("truncate");

        let engine = durable_engine(&journal_dir);
        assert_eq!(
            engine.with(|j| j.state().processes.len()).await,
            1,
            "entry 1 survives"
        );
        assert_eq!(
            engine.with(|j| j.state().instances.len()).await,
            0,
            "NEITHER create of the torn entry survives — all or nothing"
        );
        assert_eq!(
            engine.with(|j| j.raft_applied().map(|(i, _)| i)).await,
            Some(1),
            "the applied-entry record of the torn entry is gone with it"
        );
        shutdown_engine(engine).await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Bootstrap without a Raft snapshot must NOT re-apply entries the durable
    /// journal already holds (#1405): before the fix `last_applied` started at
    /// `None`, so openraft re-applied the whole committed log on top of the
    /// journal-rebuilt engine and every non-idempotent create ran twice.
    #[tokio::test]
    async fn bootstrap_without_snapshot_does_not_reapply_journaled_entries() {
        let dir = unique_log_dir("1405-bootstrap");
        let journal_dir = dir.join("journal");
        let log_dir = dir.join("raftlog");
        {
            let engine = durable_engine(&journal_dir);
            let part = RaftPartition::bootstrap_single_durable(
                0,
                0,
                "http://self".into(),
                engine.clone(),
                &log_dir,
            )
            .await
            .expect("bootstrap durable raft");
            part.propose(wait_process_command(), 1)
                .await
                .expect("deploy");
            part.propose(Command::create_instance("w"), 2)
                .await
                .expect("create");
            part.raft.shutdown().await.expect("clean shutdown");
            drop(part);
            shutdown_engine(engine).await;
        }
        assert!(
            read_snapshot_ptr(&snapshot_dir_of(&log_dir)).is_none(),
            "no Raft snapshot: the bootstrap path under test"
        );

        let engine = durable_engine(&journal_dir);
        assert_eq!(engine.with(|j| j.state().instances.len()).await, 1);
        let journaled = engine
            .with(|j| j.raft_applied().map(|(i, _)| i))
            .await
            .expect("the journal recorded its last applied entry");
        let part = RaftPartition::bootstrap_single_durable(
            0,
            0,
            "http://self".into(),
            engine.clone(),
            &log_dir,
        )
        .await
        .expect("recover durable raft");
        assert!(
            part.raft.metrics().borrow().last_applied.map(|l| l.index) >= Some(journaled),
            "last_applied seeded from the journal"
        );
        assert_eq!(
            engine.with(|j| j.state().instances.len()).await,
            1,
            "the journaled create was NOT re-applied on bootstrap"
        );
        part.raft.shutdown().await.expect("clean shutdown");
        drop(part);
        shutdown_engine(engine).await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The opaque replication state journaled in `RaftEntryApplied` decodes back
    /// to the exact log id the seed relies on (#1405).
    #[test]
    fn journaled_raft_state_round_trips() {
        use openraft::CommittedLeaderId;
        let log_id = LogId::new(CommittedLeaderId::new(3, 1), 17);
        let json =
            journaled_raft_state(log_id, &StoredMembership::default(), None).expect("encode");
        let back: JournaledRaftState = serde_json::from_str(&json).expect("decode");
        assert_eq!(back.log_id, log_id);
    }

    /// #1664: the chain digest rides ADDITIVELY in the journaled raft state —
    /// a pre-#1664 record (no `digest`) still decodes, and a digest-free
    /// record serializes exactly as before.
    #[test]
    fn journaled_raft_state_digest_is_additive() {
        use openraft::CommittedLeaderId;
        let log_id = LogId::new(CommittedLeaderId::new(3, 1), 17);
        let legacy = journaled_raft_state(log_id, &StoredMembership::default(), None).expect("e");
        assert!(
            !legacy.contains("digest"),
            "no digest -> legacy shape: {legacy}"
        );
        let d = nano_server_storage::digest::next_entry_digest(None, 17, 0, &[]);
        let json = journaled_raft_state(log_id, &StoredMembership::default(), Some(d)).expect("e");
        let back: JournaledRaftState = serde_json::from_str(&json).expect("decode");
        assert_eq!(back.digest, Some(d));
        assert_eq!(entry_digest_of(&json), Some(d));
    }

    /// #1664: the leader's digest claim rides ADDITIVELY in the replicated
    /// batch — a pre-#1664 batch (no `digest`) decodes as `None` (never
    /// compared), and a claim round-trips.
    #[test]
    fn replicated_batch_digest_claim_is_additive() {
        let legacy: ReplicatedBatch = serde_json::from_str(r#"{"items":[]}"#).expect("decode");
        assert_eq!(legacy.digest, None);
        let claim = DigestClaim {
            index: 9,
            chain: nano_server_storage::digest::next_entry_digest(None, 9, 0, &[]).chain,
        };
        let json = serde_json::to_string(&ReplicatedBatch::new(vec![]).with_digest(Some(claim)))
            .expect("encode");
        let back: ReplicatedBatch = serde_json::from_str(&json).expect("decode");
        assert_eq!(back.digest, Some(claim));
        assert!(!legacy.digest_cutover);
        let cut = serde_json::to_string(&ReplicatedBatch::new(vec![]).with_digest_cutover(true))
            .expect("encode");
        let back: ReplicatedBatch = serde_json::from_str(&cut).expect("decode");
        assert!(back.digest_cutover);
        let plain = serde_json::to_string(&ReplicatedBatch::new(vec![])).expect("encode");
        assert!(
            !plain.contains("digest"),
            "no claim -> legacy shape: {plain}"
        );
    }

    /// #1664: the ledger reports a divergence ONLY for a recorded, comparable
    /// chain that differs — an unknown index (snapshot restore, learner
    /// catch-up, an evicted window) or an incomparable chain (a different
    /// base, e.g. a pre-#1664 replica that re-based) is never a false positive.
    #[test]
    fn digest_ledger_flags_only_real_divergence() {
        use nano_server_storage::digest::next_entry_digest;
        let ledger = DigestLedger::default();
        let a = next_entry_digest(None, 5, 0, &[]).chain;
        ledger.record(5, a);
        let same = DigestClaim { index: 5, chain: a };
        assert_eq!(ledger.check(&same), None, "equal chains agree");
        let mut other = a;
        other.hash[0] ^= 1;
        assert_eq!(
            ledger.check(&DigestClaim {
                index: 5,
                chain: other
            }),
            Some(a)
        );
        assert_eq!(
            ledger.check(&DigestClaim {
                index: 4,
                chain: other
            }),
            None,
            "unknown index"
        );
        let rebased = next_entry_digest(None, 3, 0, &[]).chain;
        assert_eq!(
            ledger.check(&DigestClaim {
                index: 5,
                chain: rebased
            }),
            None,
            "other base"
        );
        // A Blank entry keeps the chain; a gap does not invent one.
        ledger.record_unchanged(6);
        assert_eq!(
            ledger.latest_claim(),
            Some(DigestClaim { index: 6, chain: a })
        );
        ledger.record_unchanged(8);
        assert_eq!(ledger.latest_claim().map(|c| c.index), Some(6));
        // The window is bounded.
        for i in 10..(10 + DIGEST_WINDOW as u64 + 5) {
            ledger.record(i, a);
        }
        assert_eq!(
            ledger.check(&DigestClaim {
                index: 5,
                chain: other
            }),
            None,
            "evicted"
        );
        ledger.reset();
        assert_eq!(ledger.latest_claim(), None);
    }

    /// Polls `cond` until it holds or `timeout_ms` elapses.
    async fn wait_until(timeout_ms: u64, mut cond: impl FnMut() -> bool) -> bool {
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(timeout_ms);
        loop {
            if cond() {
                return true;
            }
            if std::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    /// #2700: a command proposed inside a caller scope records that caller
    /// once, as its lead `CallerAttributed` record, on the leader AND every
    /// follower (the caller rides the replicated envelope, so replicas never
    /// substitute their own identity), and the record reaches each replica's
    /// exporter. A command proposed outside any scope (engine work) records
    /// no caller.
    #[tokio::test]
    async fn rf3_leader_and_followers_record_the_same_caller() {
        use nanobpmn_engine_core::CallerClaims;

        use crate::raft_net::LocalCluster;

        let cluster = LocalCluster::default();
        let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
        let mut parts = Vec::new();
        let mut exports = Vec::new();
        for id in 0u64..3 {
            let mut journal = Journal::in_memory_partition(0);
            let (tx, rx) = std::sync::mpsc::channel();
            journal.set_exporter(tx, Arc::new(std::sync::atomic::AtomicU64::new(0)));
            exports.push(rx);
            let p = RaftPartition::bootstrap_member(
                id,
                0,
                DeepthiHandle::spawn(journal, 0, None),
                transport.clone(),
                None,
                false,
            )
            .await
            .expect("boot member");
            cluster.register(0, id, p.raft.clone());
            parts.push(p);
        }
        let mut members = BTreeMap::new();
        for id in 0u64..3 {
            members.insert(id, BasicNode::new(format!("local-{id}")));
        }
        parts[0].initialize(members).await.expect("form group");
        assert!(
            wait_until(3_000, || parts[0].raft.metrics().borrow().current_leader
                == Some(0))
            .await,
            "node 0 should win the initial election"
        );

        let mut alice = CallerClaims::user("oidc:corp:alice");
        alice.user_groups_claims = vec!["ops".into()];
        let scoped = crate::caller::scope(
            Some(alice.clone()),
            parts[0].propose(deploy_command(), 1_000),
        )
        .await
        .expect("deploy");
        assert!(
            matches!(scoped.first(), Some(Event::CallerAttributed { caller, command, .. })
                if *caller == alice && command == "deploy_process"),
            "the caller is the command's lead record (got {scoped:?})"
        );
        let unscoped = parts[0]
            .propose(Command::create_instance("p"), 1_001)
            .await
            .expect("create");
        assert!(
            !unscoped
                .iter()
                .any(|e| matches!(e, Event::CallerAttributed { .. })),
            "engine work outside a scope records no caller"
        );

        let idx = last_log_index(&parts[0]);
        for p in &parts {
            assert!(applied_at_least(p, idx).await, "every replica applies both");
        }
        for (node, rx) in exports.iter().enumerate() {
            let mut exported = Vec::new();
            while let Ok(batch) = rx.recv_timeout(std::time::Duration::from_secs(3)) {
                exported.extend(batch.events.iter().cloned());
                if exported
                    .iter()
                    .any(|e| matches!(e, Event::ProcessInstanceCreated { .. }))
                {
                    break;
                }
            }
            let callers: Vec<_> = exported
                .iter()
                .filter_map(|e| match e {
                    Event::CallerAttributed { caller, .. } => Some(caller.clone()),
                    _ => None,
                })
                .collect();
            assert_eq!(
                callers,
                vec![alice.clone()],
                "node {node} exports exactly the leader's caller once"
            );
        }
    }

    #[tokio::test]
    async fn three_voters_replicate_and_commit() {
        use crate::raft_net::LocalCluster;

        // An in-process transport routes RPCs straight into the peers' Raft
        // instances, so this is a genuine 3-voter group (real elections, real
        // AppendEntries, real quorum), just without the network bytes.
        let cluster = LocalCluster::default();
        let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());

        let mut parts = Vec::new();
        for id in 0u64..3 {
            let p = RaftPartition::bootstrap_member(
                id,
                0,
                DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
                transport.clone(),
                None,
                false,
            )
            .await
            .expect("boot member");
            cluster.register(0, id, p.raft.clone());
            parts.push(p);
        }

        // Form the group once, then let node 0 win the initial election.
        let mut members = BTreeMap::new();
        for id in 0u64..3 {
            members.insert(id, BasicNode::new(format!("local-{id}")));
        }
        parts[0].initialize(members).await.expect("form group");
        assert!(
            wait_until(3_000, || parts[0].raft.metrics().borrow().current_leader
                == Some(0))
            .await,
            "node 0 should win the initial election"
        );

        // Propose on the leader: with RF=3 this commits only once a quorum (2 of
        // 3) has the entry, exercising the network end to end.
        let deploy_events = parts[0]
            .propose(deploy_command(), 1_000)
            .await
            .expect("deploy");
        assert!(
            deploy_events
                .iter()
                .any(|e| matches!(e, Event::ProcessDeployed { .. })),
            "the deploy committed via quorum and applied (got {deploy_events:?})"
        );

        let target = parts[0]
            .raft
            .metrics()
            .borrow()
            .last_applied
            .map(|l| l.index)
            .unwrap_or(0);
        assert!(target >= 1, "leader applied at least the deploy entry");

        // Every follower converges to the same applied index — proof the entry
        // replicated to and applied on all three voters.
        for (id, p) in parts.iter().enumerate() {
            let raft = &p.raft;
            let applied = wait_until(3_000, || {
                raft.metrics()
                    .borrow()
                    .last_applied
                    .map(|l| l.index)
                    .unwrap_or(0)
                    >= target
            })
            .await;
            assert!(applied, "node {id} did not apply up to index {target}");
        }

        for p in parts {
            p.raft.shutdown().await.expect("clean shutdown");
        }
    }

    /// An in-process transport whose LOCAL member runs an older binary
    /// (#2585): every peer advertises every capability, this node none.
    struct LocalLacks {
        inner: crate::raft_net::LocalCluster,
        local: bool,
    }

    impl RaftTransport for LocalLacks {
        fn send<'a>(
            &'a self,
            target: NodeId,
            partition: u64,
            req: crate::raft_net::RaftRpcRequest,
        ) -> futures_util::future::BoxFuture<
            'a,
            Result<crate::raft_net::RaftRpcResponse, crate::raft_net::TransportError>,
        > {
            self.inner.send(target, partition, req)
        }

        fn local_supports(&self, _feature: &'static str) -> bool {
            self.local
        }
    }

    /// #2585: a capability gate counts the local member. A leader whose own
    /// binary lacks the feature never opens it, however upgraded its peers
    /// are — else it stamps entries its upgraded followers then require of
    /// it, and they cut it off on every partition.
    #[tokio::test]
    async fn capability_gates_count_the_local_member() {
        use nano_falcon_protocol::cluster_join::FEATURE_MESSAGE_CORRELATION_ACK as F;
        for local in [false, true] {
            let cluster = crate::raft_net::LocalCluster::default();
            let transport: Arc<dyn RaftTransport> = Arc::new(LocalLacks {
                inner: cluster.clone(),
                local,
            });
            let mut parts = Vec::new();
            for id in 0u64..3 {
                let p = RaftPartition::bootstrap_member(
                    id,
                    0,
                    DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
                    transport.clone(),
                    None,
                    false,
                )
                .await
                .expect("boot member");
                cluster.register(0, id, p.raft.clone());
                parts.push(p);
            }
            let mut members = BTreeMap::new();
            for id in 0u64..3 {
                members.insert(id, BasicNode::new(format!("local-{id}")));
            }
            parts[0].initialize(members).await.expect("form group");
            assert_eq!(
                all_members_support(&parts[0].raft, transport.as_ref(), F).await,
                local,
                "group gate with local support {local}"
            );
            assert_eq!(
                cluster_capability_gate(&parts[0].raft, transport.as_ref(), F).await,
                local,
                "cluster gate with local support {local}"
            );
            for p in parts {
                p.raft.shutdown().await.expect("clean shutdown");
            }
        }
    }

    /// An in-process transport whose member `legacy` runs an OLDER binary that
    /// does not advertise the digest capability (#1664 mixed-version test).
    struct MixedVersion {
        inner: crate::raft_net::LocalCluster,
        legacy: NodeId,
    }

    impl RaftTransport for MixedVersion {
        fn send<'a>(
            &'a self,
            target: NodeId,
            partition: u64,
            req: crate::raft_net::RaftRpcRequest,
        ) -> futures_util::future::BoxFuture<
            'a,
            Result<crate::raft_net::RaftRpcResponse, crate::raft_net::TransportError>,
        > {
            self.inner.send(target, partition, req)
        }

        fn peer_supports<'a>(
            &'a self,
            target: NodeId,
            _feature: &'static str,
        ) -> futures_util::future::BoxFuture<'a, bool> {
            let ok = target != self.legacy;
            Box::pin(async move { ok })
        }
    }

    /// An in-process transport whose member `legacy` lacks only `feature`
    /// (it advertises every other capability), so one rolling-upgrade gate
    /// is isolated while the others stay marked.
    struct LacksFeature {
        inner: crate::raft_net::LocalCluster,
        legacy: NodeId,
        feature: &'static str,
    }

    impl RaftTransport for LacksFeature {
        fn send<'a>(
            &'a self,
            target: NodeId,
            partition: u64,
            req: crate::raft_net::RaftRpcRequest,
        ) -> futures_util::future::BoxFuture<
            'a,
            Result<crate::raft_net::RaftRpcResponse, crate::raft_net::TransportError>,
        > {
            self.inner.send(target, partition, req)
        }

        fn peer_supports<'a>(
            &'a self,
            target: NodeId,
            feature: &'static str,
        ) -> futures_util::future::BoxFuture<'a, bool> {
            let ok = target != self.legacy || feature != self.feature;
            Box::pin(async move { ok })
        }
    }

    /// Boots a 3-voter p0 group (node 0 leader) over `transport`, perturbs
    /// follower 2's chain, proposes past the next digest point and reports
    /// whether follower 2 fail-stopped on a divergence.
    async fn perturbed_follower_fail_stops(
        cluster: crate::raft_net::LocalCluster,
        transport: Arc<dyn RaftTransport>,
    ) -> bool {
        let mut parts = Vec::new();
        for id in 0u64..3 {
            let p = RaftPartition::bootstrap_member(
                id,
                0,
                DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
                transport.clone(),
                None,
                false,
            )
            .await
            .expect("boot member");
            cluster.register(0, id, p.raft.clone());
            parts.push(p);
        }
        let mut members = BTreeMap::new();
        for id in 0u64..3 {
            members.insert(id, BasicNode::new(format!("local-{id}")));
        }
        parts[0].initialize(members).await.expect("form group");
        assert!(
            wait_until(3_000, || parts[0].raft.metrics().borrow().current_leader
                == Some(0))
            .await
        );
        parts[0]
            .propose(deploy_command(), 1_000)
            .await
            .expect("deploy");
        wait_all_applied(&parts).await;
        parts[2]
            .sm_engine()
            .with(|j| j.perturb_chain_for_test())
            .await;
        for t in 2..5 {
            parts[0]
                .propose(deploy_command(), t * 1_000)
                .await
                .expect("deploy");
        }
        let stopped = wait_until(1_500, || parts[2].divergence().is_some()).await;
        assert!(parts[0].divergence().is_none() && parts[1].divergence().is_none());
        for p in parts {
            p.raft.shutdown().await.ok();
        }
        stopped
    }

    /// #1664 review (rolling upgrade): with an OLD member in the group the
    /// leader stamps no digest claim, so a mixed-version cluster never
    /// compares and never false-positive fail-stops — even a follower whose
    /// chain really differs. Control: the same injection in an all-new group
    /// IS detected (proving the gate, not the injection, is what suppresses).
    #[tokio::test]
    async fn a_mixed_version_group_never_compares_digests() {
        use crate::raft_net::LocalCluster;
        let cluster = LocalCluster::default();
        let mixed: Arc<dyn RaftTransport> = Arc::new(MixedVersion {
            inner: cluster.clone(),
            legacy: 1,
        });
        assert!(
            !perturbed_follower_fail_stops(cluster, mixed).await,
            "a mixed-version group must never compare digests"
        );
        let cluster = LocalCluster::default();
        let all_new: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
        assert!(
            perturbed_follower_fail_stops(cluster, all_new).await,
            "an all-new group detects the divergence"
        );
    }

    /// Boots a 3-voter p0 group (node 0 leader) over `transport`, suspends an
    /// instance, proposes a SUSPENDED-terminating cancel (#1863) and returns
    /// whether the cancel was applied plus every replica's resulting instance
    /// state (after the applied-index barrier).
    async fn cancel_suspended_on_group(
        cluster: crate::raft_net::LocalCluster,
        transport: Arc<dyn RaftTransport>,
    ) -> (bool, Vec<nanobpmn_engine_core::ProcessInstanceState>) {
        let mut parts = Vec::new();
        for id in 0u64..3 {
            let p = RaftPartition::bootstrap_member(
                id,
                0,
                DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
                transport.clone(),
                None,
                false,
            )
            .await
            .expect("boot member");
            cluster.register(0, id, p.raft.clone());
            parts.push(p);
        }
        let mut members = BTreeMap::new();
        for id in 0u64..3 {
            members.insert(id, BasicNode::new(format!("local-{id}")));
        }
        parts[0].initialize(members).await.expect("form group");
        assert!(
            wait_until(3_000, || parts[0].raft.metrics().borrow().current_leader
                == Some(0))
            .await
        );
        let proc = ProcessBuilder::new("suspend_cancel")
            .start_event("s")
            .service_task("t", "work")
            .end_event("e")
            .connect("s", "t")
            .connect("t", "e")
            .build()
            .expect("valid process");
        parts[0]
            .propose(Command::DeployProcess(proc), 1_000)
            .await
            .expect("deploy");
        let created = parts[0]
            .propose(Command::create_instance("suspend_cancel"), 2_000)
            .await
            .expect("create");
        let key = created
            .iter()
            .find_map(|e| match e {
                Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
                _ => None,
            })
            .expect("instance created");
        parts[0]
            .propose(Command::suspend_instance(key), 3_000)
            .await
            .expect("suspend");
        let applied = parts[0]
            .propose_result(Command::cancel_instance_including_suspended(key), 4_000)
            .await
            .expect("replicated")
            .error
            .is_none();
        // A later entry so every replica has applied past the cancel.
        parts[0]
            .propose(deploy_command(), 5_000)
            .await
            .expect("deploy");
        wait_all_applied(&parts).await;
        let mut states = Vec::new();
        for p in &parts {
            states.push(
                p.sm_engine()
                    .with(move |j| j.engine().instance(key).expect("instance").state)
                    .await,
            );
        }
        for p in parts {
            p.raft.shutdown().await.ok();
        }
        (applied, states)
    }

    /// #1863 rolling-upgrade gate: while one member does not advertise
    /// `cancel-suspended-instance-v1`, the leader downgrades the cancel to
    /// the old behaviour (a SUSPENDED root is rejected and stays SUSPENDED)
    /// on EVERY replica; once all advertise it the root terminates on every
    /// replica. Every replica applies the same replicated entry, so the
    /// verdict is replay-deterministic in both phases.
    #[tokio::test]
    async fn cancel_of_a_suspended_root_is_gated_on_every_member_advertising() {
        use nanobpmn_engine_core::ProcessInstanceState as S;

        use crate::raft_net::LocalCluster;
        let cluster = LocalCluster::default();
        let mixed: Arc<dyn RaftTransport> = Arc::new(MixedVersion {
            inner: cluster.clone(),
            legacy: 1,
        });
        let (applied, states) = cancel_suspended_on_group(cluster, mixed).await;
        assert!(
            !applied,
            "a mixed group keeps the old (rejecting) behaviour"
        );
        assert_eq!(states, vec![S::Suspended; 3]);

        let cluster = LocalCluster::default();
        let all_new: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
        let (applied, states) = cancel_suspended_on_group(cluster, all_new).await;
        assert!(applied, "an all-new group terminates the SUSPENDED root");
        assert_eq!(states, vec![S::Terminated; 3]);
    }

    /// Boots a 3-voter group for engine partition 0 of a 2-partition cluster
    /// over `transport`, buffers a TTL message on it (the message partition),
    /// then routes in the canonical `OpenMessageSubscription` of an instance
    /// living on partition 1. Returns, per replica (after the applied-index
    /// barrier), whether that subscription is awaiting an ack-paced delivery
    /// and whether the buffered message is reserved for the instance (#1949).
    async fn remote_open_on_group(
        cluster: crate::raft_net::LocalCluster,
        transport: Arc<dyn RaftTransport>,
    ) -> Vec<(bool, bool)> {
        use nanobpmn_engine_core::{MessageSubscriptionKind, compose_key, subscription_partition};
        const N: u64 = 2;
        let mut parts = Vec::new();
        for id in 0u64..3 {
            let mut journal = Journal::in_memory_partition(0);
            journal.set_num_partitions(N);
            let p = RaftPartition::bootstrap_member(
                id,
                0,
                DeepthiHandle::spawn(journal, 0, None),
                transport.clone(),
                None,
                false,
            )
            .await
            .expect("boot member");
            cluster.register(0, id, p.raft.clone());
            parts.push(p);
        }
        let mut members = BTreeMap::new();
        for id in 0u64..3 {
            members.insert(id, BasicNode::new(format!("local-{id}")));
        }
        parts[0].initialize(members).await.expect("form group");
        assert!(
            wait_until(3_000, || parts[0].raft.metrics().borrow().current_leader
                == Some(0))
            .await
        );
        let order = ('a'..='z')
            .map(|c| c.to_string())
            .find(|k| subscription_partition(k, N) == 0)
            .expect("some key hashes to partition 0");
        parts[0]
            .propose(
                Command::CorrelateMessage {
                    synchronous_correlation: false,
                    message_name: "m".into(),
                    correlation_key: order.clone(),
                    variables: Default::default(),
                    business_id: None,
                    message_key: None,
                    time_to_live: Some(60_000),
                    message_id: None,
                    deadline: None,
                },
                1_000,
            )
            .await
            .expect("buffer");
        let subscription_key = compose_key(1, 10);
        let instance_key = compose_key(1, 11);
        parts[0]
            .propose(
                Command::OpenMessageSubscription {
                    subscription_key,
                    instance_key,
                    element_instance_key: compose_key(1, 12),
                    element_id: "catch".into(),
                    message_name: "m".into(),
                    correlation_key: order,
                    kind: MessageSubscriptionKind::IntermediateCatch,
                    delivery_key: compose_key(1, 13),
                    start_message_key: None,
                    process_id: None,
                },
                2_000,
            )
            .await
            .expect("routed open");
        // A later entry so every replica has applied past the open.
        parts[0]
            .propose(deploy_command(), 3_000)
            .await
            .expect("deploy");
        wait_all_applied(&parts).await;
        let mut seen = Vec::new();
        for p in &parts {
            seen.push(
                p.sm_engine()
                    .with(move |j| {
                        let state = j.engine().state();
                        let awaiting = state
                            .message_subscriptions
                            .get(&subscription_key)
                            .is_some_and(|s| s.awaiting_ack.is_some());
                        let reserved = state
                            .buffered_messages
                            .values()
                            .any(|m| m.correlated_instances.contains(&instance_key));
                        (awaiting, reserved)
                    })
                    .await,
            );
        }
        for p in parts {
            p.raft.shutdown().await.ok();
        }
        seen
    }

    /// #1949 rolling-upgrade gate: while one member does not advertise
    /// `message-correlation-ack-v1` (e.g. it still runs the local-only
    /// `message-buffering-v1` binary), the leader keeps the local-only
    /// behaviour on EVERY replica — a routed open of a remote instance takes
    /// nothing from the buffer, exactly as the legacy member applies it — so
    /// leader and followers never diverge. Once every member advertises it,
    /// every replica delivers ack-paced, identically.
    #[tokio::test]
    async fn remote_buffered_delivery_is_gated_on_every_member_advertising() {
        use crate::raft_net::LocalCluster;
        let cluster = LocalCluster::default();
        let mixed: Arc<dyn RaftTransport> = Arc::new(MixedVersion {
            inner: cluster.clone(),
            legacy: 1,
        });
        assert_eq!(
            remote_open_on_group(cluster, mixed).await,
            vec![(false, false); 3],
            "a mixed group keeps the local-only behaviour on every replica"
        );

        let cluster = LocalCluster::default();
        let all_new: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
        assert_eq!(
            remote_open_on_group(cluster, all_new).await,
            vec![(true, true); 3],
            "an all-new group delivers ack-paced on every replica"
        );
    }

    /// Boots a 3-voter p0 group (node 0 leader) over `transport`, deploys an
    /// event-based gateway racing two timers and starts an instance on it.
    /// Returns, per replica (after the applied-index barrier), whether the
    /// `event-gateway-runtime-v1` latch is recorded and how many instances
    /// run the legacy #1676 race (#2004).
    async fn event_gateway_runtime_on_group(
        cluster: crate::raft_net::LocalCluster,
        transport: Arc<dyn RaftTransport>,
    ) -> Vec<(bool, usize)> {
        let mut parts = Vec::new();
        for id in 0u64..3 {
            let p = RaftPartition::bootstrap_member(
                id,
                0,
                DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
                transport.clone(),
                None,
                false,
            )
            .await
            .expect("boot member");
            cluster.register(0, id, p.raft.clone());
            parts.push(p);
        }
        let mut members = BTreeMap::new();
        for id in 0u64..3 {
            members.insert(id, BasicNode::new(format!("local-{id}")));
        }
        parts[0].initialize(members).await.expect("form group");
        assert!(
            wait_until(3_000, || parts[0].raft.metrics().borrow().current_leader
                == Some(0))
            .await
        );
        let def = nanobpmn_engine_core::ProcessBuilder::new("evt")
            .start_event("start")
            .event_based_gateway("gw")
            .timer_intermediate_catch_event("t1", 5_000)
            .timer_intermediate_catch_event("t2", 9_000)
            .end_event("e1")
            .end_event("e2")
            .connect("start", "gw")
            .connect("gw", "t1")
            .connect("gw", "t2")
            .connect("t1", "e1")
            .connect("t2", "e2")
            .build()
            .expect("valid event-gateway process");
        parts[0]
            .propose(Command::DeployProcess(def), 1_000)
            .await
            .expect("deploy");
        parts[0]
            .propose(Command::create_instance("evt"), 2_000)
            .await
            .expect("create");
        // A later entry so every replica has applied past the create.
        parts[0]
            .propose(deploy_command(), 3_000)
            .await
            .expect("deploy");
        wait_all_applied(&parts).await;
        let mut seen = Vec::new();
        for p in &parts {
            seen.push(
                p.sm_engine()
                    .with(move |j| {
                        let state = j.engine().state();
                        (
                            state.event_gateway_runtime_latched,
                            state.legacy_event_gateway_race_instances().len(),
                        )
                    })
                    .await,
            );
        }
        for p in parts {
            p.raft.shutdown().await.ok();
        }
        seen
    }

    /// #2004 rolling-upgrade gate: while one member does not advertise
    /// `event-gateway-runtime-v1`, every replica keeps the legacy race and
    /// none records the latch; once every member advertises it, every replica
    /// records the latch and runs the gateway-owned path, identically.
    #[tokio::test]
    async fn event_gateway_runtime_is_gated_on_every_member_advertising() {
        use crate::raft_net::LocalCluster;
        let cluster = LocalCluster::default();
        let mixed: Arc<dyn RaftTransport> = Arc::new(MixedVersion {
            inner: cluster.clone(),
            legacy: 1,
        });
        assert_eq!(
            event_gateway_runtime_on_group(cluster, mixed).await,
            vec![(false, 1); 3],
            "a mixed group keeps the legacy race on every replica"
        );

        let cluster = LocalCluster::default();
        let all_new: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
        assert_eq!(
            event_gateway_runtime_on_group(cluster, all_new).await,
            vec![(true, 0); 3],
            "an all-new group latches on every replica"
        );

        let cluster = LocalCluster::default();
        let elsewhere: Arc<dyn RaftTransport> = Arc::new(LegacyElsewhere {
            inner: cluster.clone(),
        });
        assert_eq!(
            event_gateway_runtime_on_group(cluster, elsewhere).await,
            vec![(false, 1); 3],
            "a legacy member elsewhere in the cluster keeps the legacy race"
        );
    }

    /// #1986: `capability_gate_open` is the batcher's own stamping predicate,
    /// so on an IDLE group a single activation entry (a no-op `TriggerTimers`)
    /// records exactly the latches whose gate it reports open, on every
    /// replica — including when the group-level and cluster-level answers
    /// disagree (a legacy member elsewhere in the cluster). A gate reported
    /// open whose entry went unstamped would make the server tick re-propose
    /// forever; a gate reported closed that stamps would leave a latch late.
    /// The #2004 event-gateway latch is NOT recorded by an idle entry even
    /// with its gate open (it latches on a gateway activation), which is why
    /// the tick's `CapabilityLatches` excludes it.
    #[tokio::test]
    async fn capability_gate_open_matches_what_an_idle_activation_entry_latches() {
        use nano_falcon_protocol::cluster_join as cj;

        use crate::raft_net::LocalCluster;
        let new_cluster = LocalCluster::default();
        let mixed_cluster = LocalCluster::default();
        let elsewhere_cluster = LocalCluster::default();
        let cases: Vec<(&str, LocalCluster, Arc<dyn RaftTransport>, bool)> = vec![
            ("all new", new_cluster.clone(), Arc::new(new_cluster), true),
            (
                "mixed group",
                mixed_cluster.clone(),
                Arc::new(MixedVersion {
                    inner: mixed_cluster,
                    legacy: 1,
                }),
                false,
            ),
            (
                "legacy elsewhere",
                elsewhere_cluster.clone(),
                Arc::new(LegacyElsewhere {
                    inner: elsewhere_cluster,
                }),
                false,
            ),
        ];
        for (name, cluster, transport, expect_open) in cases {
            let mut parts = Vec::new();
            for id in 0u64..3 {
                let p = RaftPartition::bootstrap_member(
                    id,
                    0,
                    DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
                    transport.clone(),
                    None,
                    false,
                )
                .await
                .expect("boot member");
                cluster.register(0, id, p.raft.clone());
                parts.push(p);
            }
            let mut members = BTreeMap::new();
            for id in 0u64..3 {
                members.insert(id, BasicNode::new(format!("local-{id}")));
            }
            parts[0].initialize(members).await.expect("form group");
            assert!(
                wait_until(3_000, || parts[0].raft.metrics().borrow().current_leader
                    == Some(0))
                .await
            );
            let gates = [
                parts[0]
                    .capability_gate_open(cj::FEATURE_MESSAGE_CORRELATION_ACK)
                    .await,
                parts[0]
                    .capability_gate_open(cj::FEATURE_MESSAGE_CORRELATION_ACK_V2)
                    .await,
            ];
            assert_eq!(gates, [expect_open; 2], "{name}: gate verdicts");
            assert_eq!(
                parts[0]
                    .capability_gate_open(cj::FEATURE_EVENT_GATEWAY_RUNTIME)
                    .await,
                expect_open,
                "{name}: event-gateway gate verdict"
            );
            // The idle activation entry — no client command at all.
            parts[0]
                .propose(Command::TriggerTimers { now: 1_000 }, 1_000)
                .await
                .expect("activation entry");
            wait_all_applied(&parts).await;
            for p in &parts {
                let latched = p
                    .sm_engine()
                    .with(|j| {
                        let s = j.engine().state();
                        [
                            s.remote_buffered_delivery_latched,
                            s.message_correlation_ack_v2_latched,
                            s.event_gateway_runtime_latched,
                        ]
                    })
                    .await;
                assert_eq!(
                    latched,
                    [gates[0], gates[1], false],
                    "{name}: replica latches match the gate verdict; the #2004 \
                     event-gateway latch is never recorded by an idle entry, so \
                     the server tick must not try to activate it"
                );
            }
            for p in parts {
                p.raft.shutdown().await.ok();
            }
        }
    }

    /// A transport whose group members are all upgraded, but some OTHER
    /// cluster member (outside this group) is not (#1949 cluster-wide gate).
    struct LegacyElsewhere {
        inner: crate::raft_net::LocalCluster,
    }

    impl RaftTransport for LegacyElsewhere {
        fn send<'a>(
            &'a self,
            target: NodeId,
            partition: u64,
            req: crate::raft_net::RaftRpcRequest,
        ) -> futures_util::future::BoxFuture<
            'a,
            Result<crate::raft_net::RaftRpcResponse, crate::raft_net::TransportError>,
        > {
            self.inner.send(target, partition, req)
        }

        fn cluster_supports<'a>(
            &'a self,
            _feature: &'static str,
        ) -> futures_util::future::BoxFuture<'a, bool> {
            Box::pin(async { false })
        }
    }

    /// #1949 / ADR 0066: the gate is CLUSTER-wide — a remote delivery is
    /// acked and resumed by another partition's group, so a legacy member
    /// anywhere in the cluster keeps the local-only behaviour even when every
    /// member of this group is upgraded.
    #[tokio::test]
    async fn remote_buffered_delivery_is_gated_on_every_cluster_member() {
        let cluster = crate::raft_net::LocalCluster::default();
        let transport: Arc<dyn RaftTransport> = Arc::new(LegacyElsewhere {
            inner: cluster.clone(),
        });
        assert_eq!(
            remote_open_on_group(cluster, transport).await,
            vec![(false, false); 3],
            "a legacy member outside the group keeps every replica local-only"
        );
    }

    /// A transport that records every policy-bearing item it replicates
    /// (whether it carries the #3455 stamp) and whose cluster-wide and
    /// per-peer capability answers can be flipped mid-test, modelling a
    /// voter that becomes unreachable or rolls back to an older binary.
    struct PolicyStampRecorder {
        inner: crate::raft_net::LocalCluster,
        peers_ready: Arc<AtomicBool>,
        /// One `(log index, stamp)` per policy entry, deduplicated by index
        /// (a retried AppendEntries re-carries the same entry).
        stamps: Arc<std::sync::Mutex<Vec<(u64, bool)>>>,
    }

    impl RaftTransport for PolicyStampRecorder {
        fn send<'a>(
            &'a self,
            target: NodeId,
            partition: u64,
            req: crate::raft_net::RaftRpcRequest,
        ) -> futures_util::future::BoxFuture<
            'a,
            Result<crate::raft_net::RaftRpcResponse, crate::raft_net::TransportError>,
        > {
            // Only the replication to node 1 is recorded, so each entry is
            // seen once (heartbeats and retries carry no new policy entry
            // beyond a duplicate of the same stamp).
            if target == 1
                && let crate::raft_net::RaftRpcRequest::AppendEntries(ae) = &req
            {
                let mut stamps = self.stamps.lock().unwrap_or_else(|e| e.into_inner());
                for entry in &ae.entries {
                    if let EntryPayload::Normal(batch) = &entry.payload {
                        for item in &batch.items {
                            if item.command.carries_enforcement_policy()
                                && !stamps.iter().any(|(i, _)| *i == entry.log_id.index)
                            {
                                stamps.push((entry.log_id.index, item.enforcement_policy_fenced));
                            }
                        }
                    }
                }
            }
            self.inner.send(target, partition, req)
        }

        fn cluster_supports<'a>(
            &'a self,
            _feature: &'static str,
        ) -> futures_util::future::BoxFuture<'a, bool> {
            let ready = self.peers_ready.load(Ordering::SeqCst);
            Box::pin(async move { ready })
        }

        fn peer_supports<'a>(
            &'a self,
            _target: NodeId,
            _feature: &'static str,
        ) -> futures_util::future::BoxFuture<'a, bool> {
            let ready = self.peers_ready.load(Ordering::SeqCst);
            Box::pin(async move { ready })
        }
    }

    /// #3597 review: the #3455 policy stamp is derived from the replicated
    /// fence STATE, never from current peer readiness. Mixed-version roll on
    /// an RF3 group: (1) every peer advertises the capabilities but the fence
    /// is not applied yet → the legacy stamp a v0.24.1 voter reads; (2) after
    /// the fence applies → the #3455 stamp; (3) a voter then turns
    /// unreachable/legacy (readiness closes) → the stamp stays, it does not
    /// revert; and every replica applied the fence, so a new leader stamps
    /// alike.
    #[tokio::test]
    async fn policy_stamp_follows_the_applied_fence_not_peer_readiness() {
        use nanobpmn_engine_core::identity::{IdentityCommand, authz::AuthorizationPolicy};
        let cluster = crate::raft_net::LocalCluster::default();
        let peers_ready = Arc::new(AtomicBool::new(true));
        let stamps = Arc::new(std::sync::Mutex::new(Vec::new()));
        let transport: Arc<dyn RaftTransport> = Arc::new(PolicyStampRecorder {
            inner: cluster.clone(),
            peers_ready: peers_ready.clone(),
            stamps: stamps.clone(),
        });
        let mut parts = Vec::new();
        let mut engines = Vec::new();
        for id in 0u64..3 {
            let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
            let p = RaftPartition::bootstrap_member(
                id,
                0,
                engine.clone(),
                transport.clone(),
                None,
                false,
            )
            .await
            .expect("boot member");
            cluster.register(0, id, p.raft.clone());
            parts.push(p);
            engines.push(engine);
        }
        let mut members = BTreeMap::new();
        for id in 0u64..3 {
            members.insert(id, BasicNode::new(format!("local-{id}")));
        }
        parts[0].initialize(members).await.expect("form group");
        assert!(
            wait_until(3_000, || parts[0].raft.metrics().borrow().current_leader
                == Some(0))
            .await
        );
        let policy = |enabled: bool| Command::Identity {
            command: IdentityCommand::SetEnforcementPolicy(AuthorizationPolicy {
                authorizations_enabled: enabled,
                multi_tenancy_checks_enabled: false,
            }),
            local_users_enabled: false,
            stamp_revisions: false,
        };
        // `propose()` returns once a quorum commits, which in RF3 can be
        // nodes 0 and 2 before node 1's replication is recorded: wait
        // (bounded) for the `n`-th policy entry's record, never read the
        // last observation, which may be the previous proposal's stamp.
        let nth_stamp = |n: usize| {
            let stamps = stamps.clone();
            async move {
                let recorded = wait_until(3_000, || {
                    stamps.lock().unwrap_or_else(|e| e.into_inner()).len() >= n
                })
                .await;
                assert!(recorded, "policy entry {n} was replicated to node 1");
                stamps.lock().unwrap_or_else(|e| e.into_inner())[n - 1].1
            }
        };
        // (1) Every peer ready, fence not applied: legacy stamp.
        parts[0].propose(policy(true), 1_000).await.expect("policy");
        assert!(
            engines[0]
                .with(|j| j.engine().enforcement_policy_required())
                .await,
            "precondition: the policy is in force"
        );
        assert!(
            !nth_stamp(1).await,
            "readiness alone must not select the #3455 stamp before the fence"
        );
        // (2) The fence applies on every replica; the next policy entry is
        // stamped past v0.24.1.
        parts[0]
            .propose(Command::FenceEnforcementPolicy, 2_000)
            .await
            .expect("fence");
        for engine in &engines {
            let mut fenced = false;
            for _ in 0..300 {
                fenced = engine
                    .with(|j| j.engine().enforcement_policy_fenced())
                    .await;
                if fenced {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            assert!(fenced, "every replica applies the fence");
        }
        parts[0].propose(policy(true), 3_000).await.expect("policy");
        assert!(nth_stamp(2).await, "fenced: the #3455 stamp");
        // (3) A voter turns unreachable / legacy: the stamp does not revert.
        peers_ready.store(false, Ordering::SeqCst);
        parts[0].propose(policy(true), 4_000).await.expect("policy");
        assert!(
            nth_stamp(3).await,
            "the stamp follows the committed fence, not current readiness"
        );
        for p in parts {
            p.raft.shutdown().await.ok();
        }
    }

    /// #1863: the `terminate_suspended` flag is additive on the wire — an
    /// unset flag serializes exactly as a pre-#1863 cancel, and a legacy
    /// entry (no field) decodes as the old behaviour.
    #[test]
    fn cancel_instance_terminate_suspended_is_additive_on_the_wire() {
        let legacy = serde_json::to_string(&Command::cancel_instance(7)).unwrap();
        assert!(!legacy.contains("terminate_suspended"));
        let decoded: Command = serde_json::from_str(&legacy).unwrap();
        assert_eq!(decoded, Command::cancel_instance(7));
        let flagged =
            serde_json::to_string(&Command::cancel_instance_including_suspended(7)).unwrap();
        let decoded: Command = serde_json::from_str(&flagged).unwrap();
        assert_eq!(decoded, Command::cancel_instance_including_suspended(7));
        let mut item = ReplicatedCommand::new(Command::cancel_instance_including_suspended(7), 1);
        assert!(item.terminates_suspended());
        item.strip_terminate_suspended();
        assert_eq!(item.command, Command::cancel_instance(7));
    }

    /// A transport whose member `legacy` runs an OLD binary until `upgraded`
    /// flips (#1692 rolling-upgrade test).
    struct RollingUpgrade {
        inner: crate::raft_net::LocalCluster,
        legacy: NodeId,
        upgraded: Arc<std::sync::atomic::AtomicBool>,
    }

    impl RaftTransport for RollingUpgrade {
        fn send<'a>(
            &'a self,
            target: NodeId,
            partition: u64,
            req: crate::raft_net::RaftRpcRequest,
        ) -> futures_util::future::BoxFuture<
            'a,
            Result<crate::raft_net::RaftRpcResponse, crate::raft_net::TransportError>,
        > {
            self.inner.send(target, partition, req)
        }

        fn peer_supports<'a>(
            &'a self,
            target: NodeId,
            _feature: &'static str,
        ) -> futures_util::future::BoxFuture<'a, bool> {
            let ok = target != self.legacy || self.upgraded.load(Ordering::SeqCst);
            Box::pin(async move { ok })
        }
    }

    /// #1692: after a rolling upgrade old -> new, a replica that was upgraded
    /// in place (its chain re-based at a later index than its peers', so its
    /// chain is incomparable with the leader's) is brought onto the common
    /// base by the replicated cutover entry — so an injected divergence on it
    /// IS detected, with no snapshot resync.
    #[tokio::test]
    async fn a_rolling_upgrade_cutover_restores_divergence_detection() {
        use crate::raft_net::LocalCluster;
        let cluster = LocalCluster::default();
        let upgraded = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let transport: Arc<dyn RaftTransport> = Arc::new(RollingUpgrade {
            inner: cluster.clone(),
            legacy: 2,
            upgraded: upgraded.clone(),
        });
        let mut parts = Vec::new();
        for id in 0u64..3 {
            let p = RaftPartition::bootstrap_member(
                id,
                0,
                DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
                transport.clone(),
                None,
                false,
            )
            .await
            .expect("boot member");
            cluster.register(0, id, p.raft.clone());
            parts.push(p);
        }
        let mut members = BTreeMap::new();
        for id in 0u64..3 {
            members.insert(id, BasicNode::new(format!("local-{id}")));
        }
        parts[0].initialize(members).await.expect("form group");
        assert!(
            wait_until(3_000, || parts[0].raft.metrics().borrow().current_leader
                == Some(0))
            .await
        );
        // Mixed-version phase: node 2 is old (no claims are stamped).
        for t in 1..3 {
            parts[0]
                .propose(deploy_command(), t * 1_000)
                .await
                .expect("deploy");
        }
        wait_all_applied(&parts).await;
        // Node 2 is upgraded in place: it starts hashing from its next entry,
        // a different base than the leader's genesis-based chain.
        parts[2].sm_engine().with(|j| j.drop_chain_for_test()).await;
        upgraded.store(true, Ordering::SeqCst);
        for t in 3..6 {
            parts[0]
                .propose(deploy_command(), t * 1_000)
                .await
                .expect("deploy");
        }
        wait_all_applied(&parts).await;
        let leader = parts[0].digest_claim().expect("leader chain");
        let follower = parts[2].digest_claim().expect("follower chain");
        assert_eq!(leader.index, follower.index);
        assert_eq!(
            leader.chain, follower.chain,
            "after the cutover every replica shares one comparable chain"
        );
        // An injected divergence on the upgraded replica IS detected.
        parts[2]
            .sm_engine()
            .with(|j| j.perturb_chain_for_test())
            .await;
        for t in 6..9 {
            parts[0]
                .propose(deploy_command(), t * 1_000)
                .await
                .expect("deploy");
        }
        let stopped = wait_until(1_500, || parts[2].divergence().is_some()).await;
        assert!(parts[0].divergence().is_none() && parts[1].divergence().is_none());
        for p in parts {
            p.raft.shutdown().await.ok();
        }
        assert!(stopped, "the upgraded replica's divergence is detected");
    }

    /// A transport whose member `legacy` runs the pre-cutover #1688 binary: it
    /// advertises the digest capability but NOT the cutover capability until
    /// `upgraded` flips (#1715 review — leader-first upgrade).
    struct PreCutover {
        inner: crate::raft_net::LocalCluster,
        legacy: NodeId,
        upgraded: Arc<std::sync::atomic::AtomicBool>,
    }

    impl RaftTransport for PreCutover {
        fn send<'a>(
            &'a self,
            target: NodeId,
            partition: u64,
            req: crate::raft_net::RaftRpcRequest,
        ) -> futures_util::future::BoxFuture<
            'a,
            Result<crate::raft_net::RaftRpcResponse, crate::raft_net::TransportError>,
        > {
            self.inner.send(target, partition, req)
        }

        fn peer_supports<'a>(
            &'a self,
            target: NodeId,
            feature: &'static str,
        ) -> futures_util::future::BoxFuture<'a, bool> {
            let upgraded = self.upgraded.load(Ordering::SeqCst);
            let ok = match feature {
                // The #1688 binary advertises the digest capability…
                nano_falcon_protocol::cluster_join::FEATURE_REPLICA_DIGEST => true,
                // …but not the cutover one until it is itself upgraded.
                nano_falcon_protocol::cluster_join::FEATURE_REPLICA_DIGEST_CUTOVER => {
                    target != self.legacy || upgraded
                }
                _ => true,
            };
            Box::pin(async move { ok })
        }
    }

    /// #1715 review: a leader upgraded FIRST must not emit its cutover while a
    /// follower still runs the pre-cutover #1688 binary (which advertises the
    /// digest capability but ignores the marker) — otherwise the leader
    /// re-bases alone, the follower's chain stays incomparable, and the
    /// leader's `cutover_done` latch prevents another cutover after the
    /// follower upgrades. The cutover waits for the follower; once the whole
    /// group is cutover-capable, the next entry re-bases every chain onto one
    /// comparable base.
    #[tokio::test]
    async fn cutover_waits_for_pre_cutover_followers_then_rebases_all() {
        use crate::raft_net::LocalCluster;
        let cluster = LocalCluster::default();
        let upgraded = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let transport: Arc<dyn RaftTransport> = Arc::new(PreCutover {
            inner: cluster.clone(),
            legacy: 2,
            upgraded: upgraded.clone(),
        });
        let mut parts = Vec::new();
        for id in 0u64..3 {
            let p = RaftPartition::bootstrap_member(
                id,
                0,
                DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
                transport.clone(),
                None,
                false,
            )
            .await
            .expect("boot member");
            cluster.register(0, id, p.raft.clone());
            parts.push(p);
        }
        let mut members = BTreeMap::new();
        for id in 0u64..3 {
            members.insert(id, BasicNode::new(format!("local-{id}")));
        }
        parts[0].initialize(members).await.expect("form group");
        assert!(
            wait_until(3_000, || parts[0].raft.metrics().borrow().current_leader
                == Some(0))
            .await
        );
        // Leader-first upgrade: node 2 still runs #1688. Entries replicate
        // (the marker is additive, so the old follower decodes and ignores
        // it), but NO cutover may be stamped while it cannot apply one.
        for t in 1..4 {
            parts[0]
                .propose(deploy_command(), t * 1_000)
                .await
                .expect("deploy");
        }
        wait_all_applied(&parts).await;
        // The follower upgrades in place: its chain re-bases at its next
        // entry, incomparable with the leader's genesis-based chain — exactly
        // the state a leader-first cutover would have left it in permanently.
        parts[2].sm_engine().with(|j| j.drop_chain_for_test()).await;
        upgraded.store(true, Ordering::SeqCst);
        for t in 4..7 {
            parts[0]
                .propose(deploy_command(), t * 1_000)
                .await
                .expect("deploy");
        }
        wait_all_applied(&parts).await;
        let leader = parts[0].digest_claim().expect("leader chain");
        let follower = parts[2].digest_claim().expect("follower chain");
        assert_eq!(leader.index, follower.index);
        assert_eq!(
            leader.chain, follower.chain,
            "the cutover fired only once every member could apply it, so all chains share one base"
        );
        for p in parts {
            p.raft.shutdown().await.ok();
        }
    }

    /// #1715 review: a learner that joins (and was upgraded) while the
    /// leader's batcher is IDLE never saw the last cutover, so its chain
    /// re-bases at its own first entry and stays incomparable — and with no
    /// submission flowing, the closed-gate re-arm never fires. The membership
    /// change itself must re-arm the cutover, so the next proposal after the
    /// join re-bases every replica onto one comparable chain.
    #[tokio::test]
    async fn an_idle_join_re_arms_the_cutover_on_membership_change() {
        use crate::raft_net::LocalCluster;
        let cluster = LocalCluster::default();
        let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
        let mut parts = Vec::new();
        for id in 0u64..3 {
            let p = RaftPartition::bootstrap_member(
                id,
                0,
                DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
                transport.clone(),
                None,
                false,
            )
            .await
            .expect("boot member");
            cluster.register(0, id, p.raft.clone());
            parts.push(p);
        }
        let mut members = BTreeMap::new();
        for id in 0u64..3 {
            members.insert(id, BasicNode::new(format!("local-{id}")));
        }
        parts[0].initialize(members).await.expect("form group");
        assert!(
            wait_until(3_000, || parts[0].raft.metrics().borrow().current_leader
                == Some(0))
            .await
        );
        // The initial cutover commits over the {0,1,2} membership…
        for t in 1..3 {
            parts[0]
                .propose(deploy_command(), t * 1_000)
                .await
                .expect("deploy");
        }
        wait_all_applied(&parts).await;
        // …then an upgraded learner joins while NO submission flows.
        let learner = RaftPartition::bootstrap_member(
            3,
            0,
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            transport.clone(),
            None,
            false,
        )
        .await
        .expect("boot learner");
        cluster.register(0, 3, learner.raft.clone());
        parts[0]
            .add_learner(3, BasicNode::new("local-3"))
            .await
            .expect("add learner");
        parts.push(learner);
        wait_all_applied(&parts).await;
        // The learner was born of the post-cutover log, so its chain starts
        // at its own first applied entry — a different base than the group's
        // cutover base. (The log-replication path journals no digest records,
        // so nothing re-bases it onto the group's chain.)
        parts[3].sm_engine().with(|j| j.drop_chain_for_test()).await;
        // The membership change re-armed the cutover: the FIRST proposal
        // after the join (no seed write — the membership entry alone does not
        // refresh the applied signature) must re-base every replica.
        parts[0]
            .propose(deploy_command(), 3_000)
            .await
            .expect("deploy after join");
        wait_all_applied(&parts).await;
        let leader = parts[0].digest_claim().expect("leader chain");
        let joined = parts[3].digest_claim().expect("learner chain");
        assert_eq!(leader.index, joined.index);
        assert_eq!(
            leader.chain, joined.chain,
            "the post-join cutover re-based the learner onto the common chain"
        );
        for p in parts {
            p.raft.shutdown().await.ok();
        }
    }

    /// #1715 review: a learner that joins while the cutover capability check
    /// is suspended was never checked, so the latch must record the CHECKED
    /// membership — which then differs from the applied (expanded) one and
    /// re-arms the next proposal — never the post-write membership.
    /// #1715 review: an idle join leaves the applied signature stale, so the
    /// re-arm must also compare the live (checked) membership.
    #[test]
    fn cutover_rearms_on_live_membership_even_with_stale_applied_signature() {
        let old: BTreeSet<NodeId> = [0, 1, 2].into_iter().collect();
        let live: BTreeSet<NodeId> = [0, 1, 2, 3].into_iter().collect();
        assert_eq!(
            rearm_on_membership_change(Some(old.clone()), Some(&old), &live),
            None
        );
        assert_eq!(
            rearm_on_membership_change(Some(old.clone()), Some(&live), &old),
            None
        );
        assert_eq!(
            rearm_on_membership_change(Some(old.clone()), Some(&old), &old),
            Some(old.clone())
        );
        assert_eq!(rearm_on_membership_change(None, Some(&old), &live), None);
    }

    #[test]
    fn cutover_latch_records_the_checked_membership_not_a_concurrent_join() {
        let checked: BTreeSet<NodeId> = [0, 1, 2].into_iter().collect();
        let applied_after_join: BTreeSet<NodeId> = [0, 1, 2, 3].into_iter().collect();
        let latch = next_cutover_latch(None, true, true, checked.clone());
        assert_eq!(latch.as_ref(), Some(&checked));
        assert_ne!(
            latch.as_ref(),
            Some(&applied_after_join),
            "the joiner was never capability-checked; the latch must re-arm for it"
        );
        // A closed gate or a failed write never latches.
        assert_eq!(next_cutover_latch(None, false, true, checked.clone()), None);
        assert_eq!(next_cutover_latch(None, true, false, checked.clone()), None);
        // An existing latch survives an open gate unchanged.
        assert_eq!(
            next_cutover_latch(Some(checked.clone()), true, true, applied_after_join),
            Some(checked)
        );
    }

    /// Waits until every member has applied up to the leader's (node 0's)
    /// current `last_applied` — the applied-index barrier a test needs before
    /// touching a FOLLOWER's state (`propose` only waits for the leader).
    async fn wait_all_applied(parts: &[RaftPartition]) {
        let target = parts[0]
            .raft
            .metrics()
            .borrow()
            .last_applied
            .map(|l| l.index)
            .unwrap_or(0);
        for (id, p) in parts.iter().enumerate() {
            let raft = &p.raft;
            let applied = wait_until(3_000, || {
                raft.metrics()
                    .borrow()
                    .last_applied
                    .map(|l| l.index)
                    .unwrap_or(0)
                    >= target
            })
            .await;
            assert!(applied, "node {id} did not apply up to index {target}");
        }
    }

    /// #1447: an off-heap orphan discovered inside replicated state-machine
    /// application (one replica lost the spill row, the others still have it)
    /// is surfaced as a durable `VariablesLost` incident proposed by the Raft
    /// LEADER with a replicated timestamp — every replica applies the identical
    /// incident (same key, same `created_at`) and the journals stay identical.
    #[tokio::test]
    async fn orphan_detected_in_apply_is_leader_proposed_with_replicated_timestamp() {
        use crate::raft_net::LocalCluster;

        let cluster = LocalCluster::default();
        let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());

        // Three voters of partition 0, each with its OWN file-backed spill
        // store (spill state is replica-local by construction).
        let mut parts = Vec::new();
        let mut engines = Vec::new();
        let mut store_paths = Vec::new();
        for id in 0u64..3 {
            let store_dir = unique_log_dir(&format!("1447-spill-{id}"));
            std::fs::create_dir_all(&store_dir).expect("store dir");
            let store_path = store_dir.join("var-spill.sqlite");
            let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
            engine
                .with({
                    let store_path = store_path.clone();
                    move |j| {
                        let store = Arc::new(
                            nano_server_storage::varspill::VarSpillStore::open(Some(&store_path))
                                .expect("open spill store"),
                        );
                        // Budget 0: every spill check sheds, so the instance is
                        // spilled after the forced scan below.
                        j.set_spill(store, 0);
                        j.set_replicated_apply(true);
                    }
                })
                .await;
            engines.push(engine.clone());
            store_paths.push(store_path);
            let p = RaftPartition::bootstrap_member(id, 0, engine, transport.clone(), None, false)
                .await
                .expect("boot member");
            cluster.register(0, id, p.raft.clone());
            parts.push(p);
        }

        let mut members = BTreeMap::new();
        for id in 0u64..3 {
            members.insert(id, BasicNode::new(format!("local-{id}")));
        }
        parts[0].initialize(members).await.expect("form group");
        assert!(
            wait_until(3_000, || parts[0].raft.metrics().borrow().current_leader
                == Some(0))
            .await,
            "node 0 wins the initial election"
        );

        // Deploy a service-task process and create one instance with a payload,
        // replicated to every voter.
        parts[0]
            .propose(wait_process_command(), 1_000)
            .await
            .expect("deploy");
        let mut vars = std::collections::BTreeMap::new();
        vars.insert(
            "data".to_string(),
            nanobpmn_engine_core::Value::Str("payload-0".to_string()),
        );
        let create_events = parts[0]
            .propose(
                Command::CreateInstance {
                    process_id: "w".into(),
                    variables: vars,
                    tags: Vec::new(),
                    business_id: None,
                    process_definition_key: None,
                    version: None,
                },
                2_000,
            )
            .await
            .expect("create");
        let instance_key = create_events
            .iter()
            .find_map(|e| e.instance_key())
            .expect("create minted an instance key");
        // Applied-index barrier: `propose` returns once the LEADER applied, so
        // wait for every follower to apply the create before touching its
        // replica-local spill state (#1447 review).
        wait_all_applied(&parts).await;

        // Spill the instance's variables on EVERY replica (a purely local
        // memory-reclamation op, so driving it per-replica is faithful), then
        // drop the row on node 1 ONLY: its store is now definitively missing
        // the payload the other two replicas hold.
        for (id, engine) in engines.iter().enumerate() {
            engine
                .with(move |j| {
                    j.force_spill_scan();
                    assert!(
                        j.engine().is_variables_spilled(instance_key),
                        "replica {id} spilled the instance"
                    );
                })
                .await;
        }
        {
            let store = nano_server_storage::varspill::VarSpillStore::open(Some(&store_paths[1]))
                .expect("reopen node 1 store");
            store.forget(&[instance_key]).expect("drop node 1's row");
        }

        // Replicated activation: node 1 discovers the orphan mid-apply and
        // hands it to the leader-propose channel; the command itself must
        // apply identically on every replica (no inline incident).
        parts[0]
            .propose(
                Command::activate_jobs("demo-work", "w", 1, 60_000, 3),
                3_000,
            )
            .await
            .expect("activate");
        // Applied-index barrier: node 1 must have applied the activation
        // before its observation is inspected (#1447 review).
        wait_all_applied(&parts).await;

        // Precondition: node 1 (the orphan replica) OBSERVED the loss during
        // the replicated apply (its spill row is definitively absent).
        let quarantined_on_node1 = engines[1].with(|j| j.quarantined_orphans()).await;
        assert_eq!(
            quarantined_on_node1,
            vec![instance_key],
            "node 1 observed the orphan during the replicated apply"
        );

        // The orphan was detected on a FOLLOWER and parked in its backlog
        // (only the leader proposes). Fail the leader over to node 1: node 0
        // steps down, node 1 wins the triggered election, its watcher flips
        // the orphan-leadership flag, and the promotion drain hands the parked
        // key to its own batcher — which proposes the quarantine through the
        // log.
        parts[0].raft.shutdown().await.expect("node 0 steps down");
        parts[1]
            .raft
            .trigger()
            .elect()
            .await
            .expect("trigger node 1 election");
        assert!(
            wait_until(3_000, || parts[1].raft.metrics().borrow().current_leader
                == Some(1))
            .await,
            "node 1 wins the triggered election"
        );

        // The leader's drainer re-proposes the orphan as a
        // `QuarantineOffheapOrphan` carrying the leader's replicated `now`;
        // every LIVE replica applies the identical incident (the downed former
        // leader catches up from the new leader when it rejoins).
        let mut incidents_per_replica = Vec::new();
        let mut converged = false;
        for _ in 0..300 {
            incidents_per_replica.clear();
            for engine in engines.iter().skip(1) {
                let incidents = engine
                    .with(move |j| {
                        j.incidents()
                            .into_iter()
                            .filter(|i| i.kind == nanobpmn_engine_core::IncidentKind::VariablesLost)
                            .map(|i| {
                                (
                                    i.key,
                                    i.instance_key,
                                    i.created_at,
                                    i.state,
                                    i.reason.clone(),
                                )
                            })
                            .collect::<Vec<_>>()
                    })
                    .await;
                incidents_per_replica.push(incidents);
            }
            if incidents_per_replica.iter().all(|v| v.len() == 1) {
                converged = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(
            converged,
            "exactly one replicated VariablesLost incident on every replica \
             (got {incidents_per_replica:?})"
        );
        let first = &incidents_per_replica[0][0];
        assert_eq!(first.1, instance_key, "incident pinned to the orphan");
        assert_eq!(
            first.3,
            nanobpmn_engine_core::IncidentState::Active,
            "the replicated incident is active"
        );
        for (id, incidents) in incidents_per_replica.iter().enumerate() {
            assert_eq!(
                &incidents[0],
                first,
                "replica {} applied the identical incident (key + replicated timestamp)",
                id + 1
            );
        }

        // The incident journals are identical across the replicas that applied
        // the proposal (the downed former leader replays the same entry from
        // the new leader when it rejoins): the orphan replica minted nothing
        // locally.
        let mut journals = Vec::new();
        for engine in engines.iter().skip(1) {
            let events = engine
                .with(|j| {
                    j.state()
                        .incidents
                        .values()
                        .map(|i| (i.key, i.instance_key, i.created_at))
                        .collect::<Vec<_>>()
                })
                .await;
            journals.push(events);
        }
        assert!(
            journals.windows(2).all(|w| w[0] == w[1]),
            "identical incident journals across replicas (got {journals:?})"
        );
        // The stamped quarantine carries no repair (#1574): it raises the
        // incident and records the replicated tombstone identically on every
        // live replica, and leaves each replica's off-heap reference alone.
        let mut tombstones = Vec::new();
        for engine in engines.iter().skip(1) {
            tombstones.push(
                engine
                    .with(move |j| j.state().variables_lost_quarantined.clone())
                    .await,
            );
        }
        assert!(
            tombstones.windows(2).all(|w| w[0] == w[1])
                && tombstones[0].contains_key(&instance_key),
            "identical replicated tombstones (got {tombstones:?})"
        );

        for (id, p) in parts.into_iter().enumerate() {
            if id == 0 {
                continue; // already shut down (the failover above)
            }
            p.raft.shutdown().await.expect("clean shutdown");
        }
        for path in &store_paths {
            let _ = std::fs::remove_dir_all(path.parent().unwrap());
        }
    }

    /// A **follower replica** (`evict_eligible = true`, not currently leader) has
    /// no read-model exporter to reclaim terminal instances, so `apply` evicts
    /// the shell the moment an instance turns terminal — otherwise completed
    /// instances accumulate in a follower's hot state without bound (the RF>1
    /// leak). The **leader** keeps the shell resident (it serves reads/status
    /// from its engine, per ADR-0012).
    #[tokio::test]
    async fn follower_replica_evicts_terminal_instances() {
        use crate::raft_net::LocalCluster;

        let cluster = LocalCluster::default();
        let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());

        // Three voters of partition 0. The leader (node 0) is not evict-eligible
        // (an owned partition defers to its exporter); the two followers are.
        let mut parts = Vec::new();
        let mut engines = Vec::new();
        for id in 0u64..3 {
            let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
            engines.push(engine.clone());
            let evict_eligible = id != 0;
            let p = RaftPartition::bootstrap_member(
                id,
                0,
                engine,
                transport.clone(),
                None,
                evict_eligible,
            )
            .await
            .expect("boot member");
            cluster.register(0, id, p.raft.clone());
            parts.push(p);
        }

        let mut members = BTreeMap::new();
        for id in 0u64..3 {
            members.insert(id, BasicNode::new(format!("local-{id}")));
        }
        parts[0].initialize(members).await.expect("form group");
        assert!(
            wait_until(3_000, || parts[0].raft.metrics().borrow().current_leader
                == Some(0))
            .await,
            "node 0 wins the initial election"
        );

        // Deploy, then create an instance of the `p` process (start -> end, no
        // wait state) so it runs straight to a terminal ProcessInstanceCompleted
        // in the same replicated command on every voter.
        parts[0]
            .propose(deploy_command(), 1_000)
            .await
            .expect("deploy");
        parts[0]
            .propose(
                Command::CreateInstance {
                    process_id: "p".into(),
                    variables: Default::default(),
                    tags: Vec::new(),
                    business_id: None,
                    process_definition_key: None,
                    version: None,
                },
                2_000,
            )
            .await
            .expect("create");

        // The leader retains the terminal shell; both followers evict it (their
        // eviction is a fire-and-forget actor hop after apply, so poll to drain).
        let resident = |engine: DeepthiHandle| async move {
            engine.with(|j| j.engine().state().instances.len()).await
        };
        let mut followers_evicted = false;
        for _ in 0..300 {
            let f1 = resident(engines[1].clone()).await;
            let f2 = resident(engines[2].clone()).await;
            if f1 == 0 && f2 == 0 {
                followers_evicted = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(
            followers_evicted,
            "both followers evict the terminal instance shell"
        );
        assert_eq!(
            resident(engines[0].clone()).await,
            1,
            "the leader keeps the terminal shell resident for its serving path"
        );

        for p in parts {
            p.raft.shutdown().await.expect("clean shutdown");
        }
    }

    #[test]
    fn clamp_log_range_rejects_degenerate_ranges() {
        use std::ops::Bound;
        // Normal half-open range -> inclusive equivalent.
        assert_eq!(clamp_log_range(&(5u64..9)), Some(5..=8));
        // Inclusive range passes through.
        assert_eq!(clamp_log_range(&(5u64..=8)), Some(5..=8));
        // Unbounded ends map to the full domain.
        assert_eq!(clamp_log_range(&(..)), Some(u64::MIN..=u64::MAX));
        assert_eq!(clamp_log_range(&(3u64..)), Some(3..=u64::MAX));
        // Single-element half-open range.
        assert_eq!(clamp_log_range(&(7u64..8)), Some(7..=7));
        // Empty half-open range (start == end) -> None, never panics.
        assert_eq!(clamp_log_range(&(5u64..5)), None);
        // Inverted range (the openraft rejoin/snapshot-race case) -> None.
        // Built from values (not literals) to mirror openraft's computed
        // `(last_applied, committed]` window.
        let (hi, lo) = (9u64, 5u64);
        assert_eq!(clamp_log_range(&(hi..lo)), None);
        assert_eq!(
            clamp_log_range(&(Bound::Included(9u64), Bound::Excluded(5u64))),
            None
        );
        // Exclusive end of 0 is empty, not an underflow panic.
        assert_eq!(clamp_log_range(&(0u64..0)), None);
    }

    /// Failure-injection regression (#1357): a poisoned `PartitionStateMachine`
    /// mutex — a panic while the `inner` / `current_snapshot` guard is held
    /// mid-mutation — must not wedge the partition. Every acquisition recovers the
    /// guard (`unwrap_or_else(|e| e.into_inner())`) instead of panicking on the
    /// consensus hot path. Poison each mutex separately, assert the poisoning
    /// actually took, then drive the applied-state read and snapshot
    /// publication/retrieval paths across both recovered mutexes, verifying the
    /// applied log id and membership match the snapshot metadata — including
    /// after a fresh state machine restores from the durable pointer on disk.
    /// With the previous panicking acquisitions each exercise below would fail
    /// with a `PoisonError`; with the recovery behaviour they pass.
    #[tokio::test]
    async fn state_machine_survives_poisoned_inner_and_snapshot_locks() {
        use openraft::CommittedLeaderId;

        let lid = |index: u64| LogId::new(CommittedLeaderId::new(1, 0), index);
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        engine
            .with(|j| {
                j.apply_command_at(deploy_command(), 1)
                    .expect("deploy")
                    .1
                    .blocking_wait();
            })
            .await;
        let sm: Arc<PartitionStateMachine> =
            Arc::new(PartitionStateMachine::new_temp(engine.clone(), 0).expect("snapshot dir"));
        let snap_dir = sm.snapshot_dir.clone();

        // Seed a membership so the applied-state tuple covers both fields.
        let membership = StoredMembership::new(
            Some(lid(2)),
            openraft::Membership::new(vec![BTreeSet::from([0u64])], None),
        );
        sm.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .last_membership = membership.clone();

        // Poison `inner` (a panic while the guard is held) and prove it took.
        {
            let inner: &Mutex<SmMeta> = &sm.inner;
            assert!(
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let _g = inner.lock();
                    panic!("poison state-machine meta");
                }))
                .is_err(),
                "the injected panic must fire while the meta guard is held"
            );
            assert!(
                inner.lock().is_err(),
                "the meta mutex must be poisoned by the injected panic"
            );
        }

        // Applied-state reads recover the poisoned guard and serve the metadata.
        let (last_applied, last_membership) =
            sm.clone().applied_state().await.expect("applied_state");
        assert_eq!(last_applied, None);
        assert_eq!(last_membership, membership);

        // Poison `current_snapshot` too, and prove it took.
        {
            let current: &Mutex<Option<StoredSnapshot>> = &sm.current_snapshot;
            assert!(
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let _g = current.lock();
                    panic!("poison current snapshot");
                }))
                .is_err(),
                "the injected panic must fire while the snapshot guard is held"
            );
            assert!(
                current.lock().is_err(),
                "the snapshot mutex must be poisoned by the injected panic"
            );
        }

        // Snapshot publication writes through BOTH recovered mutexes: the build
        // captures `inner` (applied metadata) and publishes into
        // `current_snapshot`.
        let applied = lid(42);
        sm.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .last_applied = Some(applied);
        let mut builder = sm.clone().get_snapshot_builder().await;
        let snap = builder
            .build_snapshot()
            .await
            .expect("snapshot build recovers the poisoned snapshot mutex");
        assert_eq!(snap.meta.last_log_id, Some(applied));
        assert_eq!(snap.meta.last_membership, membership);

        // Snapshot retrieval recovers the same poisoned mutex and serves the
        // publication, with metadata matching the applied state.
        let current = sm
            .clone()
            .get_current_snapshot()
            .await
            .expect("get_current_snapshot")
            .expect("a snapshot was published");
        assert_eq!(current.meta, snap.meta);
        let (last_applied, last_membership) =
            sm.clone().applied_state().await.expect("applied_state");
        assert_eq!(last_applied, Some(applied));
        assert_eq!(last_membership, snap.meta.last_membership);

        // After restoration from disk (a fresh state machine over the same
        // snapshot dir, i.e. the reboot path), the applied log id and membership
        // still match the snapshot metadata.
        let restored: Arc<PartitionStateMachine> = Arc::new(
            PartitionStateMachine::new(
                engine,
                0,
                snap_dir,
                None,
                0,
                false,
                Arc::new(AtomicU64::new(u64::MAX)),
            )
            .expect("reopen state machine"),
        );
        let (restored_applied, restored_membership) = restored
            .clone()
            .applied_state()
            .await
            .expect("applied_state");
        assert_eq!(restored_applied, Some(applied));
        assert_eq!(restored_membership, snap.meta.last_membership);
    }

    #[tokio::test]
    async fn try_get_log_entries_never_panics_on_inverted_range() {
        // Regression for the node-rejoin crash: openraft can request an
        // inverted `(last_applied, committed]` window during a promoted
        // group's snapshot-send race. `BTreeMap::range` would panic and, under
        // the fatal-panic build, abort the whole node. The guard must instead
        // return no entries.
        let mut store = MemLogStore::default();
        // Values, not literals, so this mirrors openraft's computed window
        // (and isn't a compile-time reversed-range lint).
        let (hi, lo) = (9u64, 5u64);
        let inverted = store
            .try_get_log_entries(hi..lo)
            .await
            .expect("inverted range returns Ok, not a panic");
        assert!(inverted.is_empty());
        let same = 5u64;
        let empty = store
            .try_get_log_entries(same..same)
            .await
            .expect("empty range returns Ok");
        assert!(empty.is_empty());
    }

    /// #1473 (defect 2): a snapshot build that is STILL IN FLIGHT (parked on the
    /// build semaphore) when its member is retired must never publish into the
    /// snapshot dir the successor reopens. Barrier-driven, not sleep-based.
    #[tokio::test]
    async fn a_build_in_flight_during_retire_never_publishes() {
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        engine
            .with(|j| {
                j.apply_command_at(deploy_command(), 1)
                    .expect("deploy")
                    .1
                    .blocking_wait();
            })
            .await;
        let sm: Arc<PartitionStateMachine> =
            Arc::new(PartitionStateMachine::new_temp(engine.clone(), 0).expect("snapshot dir"));
        let snap_dir = sm.snapshot_dir.clone();

        // Hold every build permit so the build parks after its capture.
        let permits = snapshot_build_sem()
            .acquire_many(snapshot_build_concurrency().max(1))
            .await
            .expect("hold every build permit");
        let mut builder = Arc::clone(&sm).get_snapshot_builder().await;
        assert!(builder.captured.is_some(), "a live member captures");
        let build = tokio::spawn(async move { builder.build_snapshot().await });

        // Retire: the parked build holds no lifecycle guard, so the exclusive
        // lock is granted at once and the member's epoch ends.
        drop(engine.lifecycle_exclusive().await);

        // Release the build: it re-enters the lifecycle lock, is refused, and
        // fails before any file I/O.
        drop(permits);
        let result = build.await.expect("the build task ran");
        assert!(
            result.is_err(),
            "a build resumed after retirement must fail"
        );
        assert!(
            !snapshot_ptr_path(&snap_dir).is_file(),
            "a retired build must never write the durable snapshot pointer"
        );
        let leftovers: Vec<_> = std::fs::read_dir(&snap_dir)
            .map(|d| d.flatten().map(|e| e.file_name()).collect())
            .unwrap_or_default();
        assert!(
            leftovers.is_empty(),
            "a retired build writes no artifact, found {leftovers:?}"
        );
        let _ = std::fs::remove_dir_all(&snap_dir);
    }

    /// #1473 (defect 3): retiring a volatile member reclaims its temp snapshot
    /// staging dir; a durable member's snapshot dir is never touched.
    #[tokio::test]
    async fn retire_reclaims_a_volatile_snapshot_dir_but_never_a_durable_one() {
        // Volatile member: temp-anchored snapshot dir.
        let volatile_engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let volatile = RaftPartition::bootstrap_single(0, 0, "127.0.0.1:0".into(), volatile_engine)
            .await
            .expect("boot a volatile single voter");
        assert!(volatile.has_volatile_snapshot_dir());
        let volatile_dir = volatile.snapshot_dir().to_path_buf();
        assert!(volatile_dir.is_dir(), "the volatile staging dir exists");
        volatile.retire().await.expect("retire the volatile member");
        assert!(volatile.is_retired());
        assert!(
            !volatile_dir.exists(),
            "retiring a volatile member reclaims its staging dir"
        );

        // Durable member: snapshot dir anchors under the log dir.
        let log_dir = unique_log_dir("retire-durable");
        let durable_engine = DeepthiHandle::spawn(Journal::in_memory_partition(1), 1, None);
        let durable = RaftPartition::bootstrap_single_durable(
            1,
            1,
            "127.0.0.1:0".into(),
            durable_engine,
            &log_dir,
        )
        .await
        .expect("boot a durable single voter");
        assert!(!durable.has_volatile_snapshot_dir());
        let durable_snap_dir = durable.snapshot_dir().to_path_buf();
        durable.retire().await.expect("retire the durable member");
        assert!(durable.is_retired());
        assert!(
            durable_snap_dir.exists(),
            "a durable snapshot dir is a recovery point — never reclaimed on retire"
        );
        let _ = std::fs::remove_dir_all(&log_dir);
    }

    /// #1473 (defect 3, bound): N rebuilds leave at most one live volatile
    /// snapshot directory — each retire reclaims the predecessor's staging dir.
    #[tokio::test]
    async fn repeated_rebuilds_leave_at_most_one_volatile_snapshot_dir() {
        fn live_volatile_dirs(partition_id: u64) -> usize {
            let prefix = format!(
                "{RAFT_SNAPSHOT_DIR_PREFIX}{}-p{partition_id}-",
                std::process::id()
            );
            std::fs::read_dir(std::env::temp_dir())
                .map(|entries| {
                    entries
                        .flatten()
                        .filter(|e| {
                            e.file_name()
                                .to_str()
                                .is_some_and(|n| n.starts_with(&prefix))
                                && e.file_type().map(|t| t.is_dir()).unwrap_or(false)
                        })
                        .count()
                })
                .unwrap_or(0)
        }

        let partition_id = 7;
        let engine = DeepthiHandle::spawn(
            Journal::in_memory_partition(partition_id),
            partition_id,
            None,
        );
        // Boot + retire the same member repeatedly (each rebuild allocates a
        // fresh temp staging dir). After every retire the predecessor's dir is
        // reclaimed, so at most the CURRENT member's dir survives.
        let mut member =
            RaftPartition::bootstrap_single(0, partition_id, "127.0.0.1:0".into(), engine.clone())
                .await
                .expect("boot the initial volatile member");
        for round in 0..4 {
            member.retire().await.expect("retire the member");
            assert!(
                live_volatile_dirs(partition_id) <= 1,
                "after retire #{round} at most one volatile dir may survive, found {}",
                live_volatile_dirs(partition_id)
            );
            member = RaftPartition::bootstrap_single(
                0,
                partition_id,
                "127.0.0.1:0".into(),
                engine.clone(),
            )
            .await
            .expect("boot the successor volatile member");
        }
        member.retire().await.expect("retire the last member");
        assert_eq!(
            live_volatile_dirs(partition_id),
            0,
            "retiring the last member reclaims its staging dir too"
        );
    }

    /// #1473 DEFECT-CLASS GUARD: every engine-touching state-machine operation
    /// (apply, snapshot capture/build, receive, install) that runs or resumes
    /// after its member was retired is refused BEFORE it touches the engine or
    /// the snapshot dir — including an install whose receive began before the
    /// retirement (the "passed the fence, then parked" interleaving). One lock,
    /// one epoch: no operation needs a bespoke fence.
    #[tokio::test]
    async fn every_state_machine_operation_is_refused_after_retirement() {
        // A source with a deployed definition, to produce a real snapshot.
        let src = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        src.with(|j| {
            j.apply_command_at(deploy_command(), 1)
                .expect("deploy")
                .1
                .blocking_wait();
        })
        .await;
        let src_sm: Arc<PartitionStateMachine> =
            Arc::new(PartitionStateMachine::new_temp(src, 0).expect("src dir"));
        let mut src_builder = Arc::clone(&src_sm).get_snapshot_builder().await;
        let snap = src_builder.build_snapshot().await.expect("source snapshot");
        let mut bytes = Vec::new();
        {
            use tokio::io::AsyncReadExt;
            let mut reader = snap.snapshot;
            reader.read_to_end(&mut bytes).await.expect("read snapshot");
        }

        // The member under test: begin receiving BEFORE retirement.
        let dst = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let mut sm: Arc<PartitionStateMachine> =
            Arc::new(PartitionStateMachine::new_temp(dst.clone(), 0).expect("dst dir"));
        let mut received = sm.begin_receiving_snapshot().await.expect("begin receive");
        {
            use tokio::io::AsyncWriteExt;
            received.write_all(&bytes).await.expect("write body");
            received.flush().await.expect("flush body");
        }

        // Retire the member (the exclusive lifecycle lock ends its epoch).
        drop(dst.lifecycle_exclusive().await);

        // install: refused before deserialization/adoption — engine untouched.
        let install = sm.install_snapshot(&snap.meta, received).await;
        assert!(install.is_err(), "a retired member must refuse an install");
        let processes = dst.with(|j| j.state().processes.len()).await;
        assert_eq!(
            processes, 0,
            "a refused install never adopts into the engine"
        );
        assert!(!snapshot_ptr_path(&sm.snapshot_dir).is_file());

        // receive: refused.
        assert!(sm.begin_receiving_snapshot().await.is_err());

        // apply: refused, engine untouched.
        let applied = apply_entry(&sm, 1, vec![ReplicatedCommand::new(deploy_command(), 1)]).await;
        assert!(applied.is_err(), "a retired member must refuse an apply");
        let processes = dst.with(|j| j.state().processes.len()).await;
        assert_eq!(processes, 0, "a refused apply never reaches the engine");

        // capture/build: no capture, so the build fails before file I/O.
        let mut builder = Arc::clone(&sm).get_snapshot_builder().await;
        assert!(
            builder.captured.is_none(),
            "a retired member captures nothing"
        );
        assert!(builder.build_snapshot().await.is_err());
        assert!(!snapshot_ptr_path(&sm.snapshot_dir).is_file());

        // A SUCCESSOR bound to the new epoch on the same engine is admitted.
        let successor: Arc<PartitionStateMachine> =
            Arc::new(PartitionStateMachine::new_temp(dst.clone(), 0).expect("successor dir"));
        apply_entry(
            &successor,
            1,
            vec![ReplicatedCommand::new(deploy_command(), 1)],
        )
        .await
        .expect("the successor applies");
        for dir in [
            &src_sm.snapshot_dir,
            &sm.snapshot_dir,
            &successor.snapshot_dir,
        ] {
            let _ = std::fs::remove_dir_all(dir);
        }
    }

    /// #1473 (review): a member that REOPENS a durable snapshot dir continues in
    /// a strictly newer generation, so a late predecessor build/install can never
    /// collide with (or be mistaken for) the successor's artifact on the shared
    /// dir. The generation is derived from the durable pointer's file name.
    #[test]
    fn a_reopened_snapshot_dir_continues_in_a_newer_generation() {
        assert_eq!(snapshot_generation_of("snap-1.bin"), 0);
        assert_eq!(snapshot_generation_of("snap-g1-1.bin"), 1);
        assert_eq!(snapshot_generation_of("snap-installed-g3-2.bin"), 2 + 1);
        assert_eq!(snapshot_generation_of("snap-g41-7.bin"), 41);
        // An unrecognized shape is generation 0 (pre-#1473), never a panic.
        assert_eq!(snapshot_generation_of("unrelated.bin"), 0);
    }

    /// #1473 DEFECT-CLASS GUARD (drain): retirement waits for every in-flight
    /// shared holder of the engine lifecycle lock (a parked apply / build /
    /// install) and fails CLOSED past its bound, so a rebuild never proceeds
    /// over predecessor work still touching the engine. Once the holder leaves,
    /// retirement succeeds.
    #[tokio::test]
    async fn retire_drains_in_flight_work_and_fails_closed_past_the_bound() {
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let member = RaftPartition::bootstrap_single(0, 0, "127.0.0.1:0".into(), engine.clone())
            .await
            .expect("boot a volatile single voter");
        // Simulate a parked apply/install: hold the member's epoch shared.
        let in_flight = engine
            .lifecycle_enter(engine.lifecycle_epoch())
            .await
            .expect("the live member's epoch is admitted");
        let blocked = member
            .retire_within(std::time::Duration::from_millis(50))
            .await;
        assert!(
            blocked.is_err(),
            "retire must fail closed while work is in flight"
        );
        drop(in_flight);
        let exclusive = member
            .retire_within(std::time::Duration::from_secs(5))
            .await
            .expect("retire succeeds once the in-flight work drained");
        assert!(member.is_retired());
        // While the rebuild holds the exclusive guard, epoch-agnostic fan-out
        // (lifecycle_shared) cannot interleave with its engine resolution.
        let fan_out = tokio::time::timeout(
            std::time::Duration::from_millis(50),
            engine.lifecycle_shared(),
        )
        .await;
        assert!(fan_out.is_err(), "fan-out must wait for the rebuild's swap");
        drop(exclusive);
        let _fan_out =
            tokio::time::timeout(std::time::Duration::from_secs(5), engine.lifecycle_shared())
                .await
                .expect("fan-out proceeds after the swap");
    }

    /// #1473 (review): `begin_receiving_snapshot` holds the member's
    /// epoch-checked lifecycle guard across its orphan sweep AND the
    /// `truncate(true)` file open — not a bare `is_retired()` probe — so a
    /// predecessor receive parked in that open cannot truncate the successor's
    /// incoming snapshot on the shared dir (both members derive
    /// `incoming-<pid>-<seq>.tmp` from the same partition + process id, and
    /// each member's `recv_idx` restarts at 0, so the names collide).
    ///
    /// The interleaving this guards, deterministically: a receive is parked
    /// INSIDE the state machine's receive (an in-flight shared guard held by a
    /// detached task — the same shape as openraft's sm worker, which
    /// `Raft::shutdown` does NOT join) → retirement's exclusive acquisition
    /// must wait for it (it cannot construct the successor over the parked
    /// open) → the receive completes → retirement drains and retires the epoch
    /// → the successor's receive on the same dir is admitted under the new
    /// epoch, its file intact.
    #[tokio::test]
    async fn receive_holds_the_lifecycle_guard_through_the_sweep_and_file_open() {
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let member = RaftPartition::bootstrap_single(0, 0, "127.0.0.1:0".into(), engine.clone())
            .await
            .expect("boot a volatile single voter");
        // A predecessor state machine on a DURABLE-style dir (survives retire).
        let dir = unique_log_dir("1473-recv");
        std::fs::create_dir_all(&dir).expect("recv dir");
        let mut predecessor: Arc<PartitionStateMachine> = Arc::new(
            PartitionStateMachine::new(
                engine.clone(),
                0,
                dir.clone(),
                None,
                0,
                false,
                Arc::new(AtomicU64::new(u64::MAX)),
            )
            .expect("predecessor sm"),
        );

        // Park a receive INSIDE the sweep+open on a detached task (the sm-worker
        // shape): it takes the member's shared lifecycle guard — exactly what
        // `begin_receiving_snapshot` now holds across the sweep + file open —
        // and keeps it held open-ended, modelling the predecessor suspended in
        // its file open. A barrier reports it parked.
        let (opened_tx, opened_rx) = tokio::sync::oneshot::channel::<()>();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let parked = {
            let sm = Arc::clone(&predecessor);
            tokio::spawn(async move {
                let mut sm = sm;
                // Hold the shared guard across the receive's sweep + file open,
                // as the #1473 fix does, and keep it held past the open.
                let _guard = sm.enter_lifecycle().await.expect("live epoch admitted");
                let _file = sm
                    .begin_receiving_snapshot()
                    .await
                    .expect("receive opens its incoming file");
                let _ = opened_tx.send(());
                let _ = release_rx.await;
            })
        };
        opened_rx
            .await
            .expect("the receive parked with its file open");

        // While that receive's guard is in flight, retirement's exclusive
        // acquisition cannot complete — the rebuild's successor construction is
        // never interleaved with the parked open.
        let blocked = member
            .retire_within(std::time::Duration::from_millis(50))
            .await;
        assert!(
            blocked.is_err(),
            "retirement must wait for a receive parked in its file open"
        );

        // Complete the parked receive; retirement now drains and retires.
        let _ = release_tx.send(());
        parked.await.expect("the parked receive finished");
        let exclusive = member
            .retire_within(std::time::Duration::from_secs(5))
            .await
            .expect("retire succeeds once the parked receive left");
        assert!(member.is_retired());
        drop(exclusive);

        // A SUCCESSOR bound to the new epoch receives into the same dir without
        // any predecessor open still able to truncate its file.
        let mut successor: Arc<PartitionStateMachine> = Arc::new(
            PartitionStateMachine::new(
                engine.clone(),
                0,
                dir.clone(),
                None,
                0,
                false,
                Arc::new(AtomicU64::new(u64::MAX)),
            )
            .expect("successor sm on the predecessor's durable dir"),
        );
        let incoming = successor
            .begin_receiving_snapshot()
            .await
            .expect("the successor receives under the new epoch");
        let incoming_path = incoming.path.clone();
        assert!(
            incoming_path.starts_with(&dir),
            "the successor's incoming file lives in the shared dir"
        );
        assert!(
            incoming_path.is_file(),
            "no predecessor open truncated the successor's incoming snapshot"
        );
        drop(incoming);
        // And the RETIRED predecessor is refused before it touches the dir.
        assert!(predecessor.begin_receiving_snapshot().await.is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #1880: a 3-voter partition under the benchmark's load shape —
    /// concurrent creates carrying a 10 KB variable payload proposed to the
    /// leader, interleaved with leader-local (soft) activations and replicated
    /// completions — must never trip the replica-divergence fail-stop: every
    /// replica applies the same committed entries to the same state.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn three_voters_stay_convergent_under_concurrent_create_complete_load() {
        use nanobpmn_engine_core::Value;

        use crate::raft_net::LocalCluster;
        let cluster = LocalCluster::default();
        let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
        let mut parts = Vec::new();
        for id in 0u64..3 {
            let store_dir = unique_log_dir(&format!("1880-spill-{id}"));
            std::fs::create_dir_all(&store_dir).expect("store dir");
            let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
            engine
                .with(move |j| {
                    let spill = Arc::new(
                        nano_server_storage::varspill::VarSpillStore::open(Some(
                            &store_dir.join("var-spill.sqlite"),
                        ))
                        .expect("open spill store"),
                    );
                    // One store per node backs both tiers, as in production.
                    j.set_spill(Arc::clone(&spill), 0);
                    j.set_cold_spill(spill, 1, 0);
                    j.set_replicated_apply(true);
                })
                .await;
            let p = RaftPartition::bootstrap_member(id, 0, engine, transport.clone(), None, false)
                .await
                .expect("boot member");
            cluster.register(0, id, p.raft.clone());
            parts.push(p);
        }
        let mut members = BTreeMap::new();
        for id in 0u64..3 {
            members.insert(id, BasicNode::new(format!("local-{id}")));
        }
        parts[0].initialize(members).await.expect("form group");
        assert!(
            wait_until(3_000, || parts[0].raft.metrics().borrow().current_leader
                == Some(0))
            .await
        );
        let parts = Arc::new(parts);
        let leader = &parts[0];
        leader
            .propose(
                Command::DeployProcess(
                    ProcessBuilder::new("bench")
                        .start_event("s")
                        .service_task("t", "work")
                        .end_event("e")
                        .connect("s", "t")
                        .connect("t", "e")
                        .build()
                        .expect("valid process"),
                ),
                1_000,
            )
            .await
            .expect("deploy");
        leader
            .propose(Command::SetLenientCompletion { lenient: true }, 1_001)
            .await
            .expect("lenient");
        let payload = "x".repeat(10 * 1024);
        let clock = Arc::new(AtomicU64::new(2_000));
        let creates_per_producer = 60u64;
        let producers = 25u64;
        let mut tasks = Vec::new();
        for _ in 0..producers {
            let parts = Arc::clone(&parts);
            let clock = Arc::clone(&clock);
            let payload = payload.clone();
            tasks.push(tokio::spawn(async move {
                for _ in 0..creates_per_producer {
                    let mut vars = BTreeMap::new();
                    vars.insert("payload".to_string(), Value::Str(payload.clone()));
                    let now = clock.fetch_add(1, Ordering::Relaxed);
                    parts[0]
                        .propose(Command::create_instance_with("bench", vars), now)
                        .await
                        .expect("create");
                }
            }));
        }
        let total = producers * creates_per_producer;
        let completed = Arc::new(AtomicU64::new(0));
        for w in 0..10u64 {
            let parts = Arc::clone(&parts);
            let clock = Arc::clone(&clock);
            let completed = Arc::clone(&completed);
            tasks.push(tokio::spawn(async move {
                while completed.load(Ordering::Relaxed) < total {
                    let now = clock.fetch_add(1, Ordering::Relaxed);
                    let jobs = parts[0]
                        .sm_engine()
                        .with(move |j| {
                            j.activate_jobs_with_fetch(
                                "work",
                                format!("w{w}"),
                                8,
                                60_000,
                                now,
                                Vec::new(),
                            )
                        })
                        .await;
                    if jobs.is_empty() {
                        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                        continue;
                    }
                    for job in jobs {
                        let now = clock.fetch_add(1, Ordering::Relaxed);
                        let item = parts[0]
                            .propose_result(
                                Command::complete_job_with(
                                    job.key,
                                    BTreeMap::from([
                                        ("payload".to_string(), Value::Str("done".into())),
                                        ("w".to_string(), Value::Int(w as i64)),
                                    ]),
                                ),
                                now,
                            )
                            .await
                            .expect("complete");
                        if item.error.is_none() {
                            completed.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
            }));
        }
        // Compaction churn: every node snapshots (and the leader purges its
        // log) mid-load, so lagging followers resync through snapshot installs.
        let compacting = Arc::new(AtomicBool::new(true));
        let compactor = {
            let parts = Arc::clone(&parts);
            let compacting = Arc::clone(&compacting);
            tokio::spawn(async move {
                while compacting.load(Ordering::Relaxed) {
                    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
                    for p in parts.iter() {
                        let _ = p.raft.trigger().snapshot().await;
                    }
                    // The leader's background tick sheds hot RAM (leader-local).
                    parts[0]
                        .sm_engine()
                        .with(|j| {
                            j.maybe_var_spill_pressure();
                            j.maybe_cold_spill();
                        })
                        .await;
                    let applied = parts[0].raft.metrics().borrow().snapshot;
                    if let Some(applied) = applied {
                        let _ = parts[0].raft.trigger().purge_log(applied.index).await;
                    }
                }
            })
        };
        // Bounded: a fail-stopped follower pair loses quorum, which would
        // otherwise park `propose` (and the completion pollers) forever
        // instead of reporting the regression.
        tokio::time::timeout(std::time::Duration::from_secs(180), async {
            for t in tasks {
                t.await.expect("load task");
            }
        })
        .await
        .expect("load phase timed out (quorum lost — a replica fail-stopped?)");
        compacting.store(false, Ordering::Relaxed);
        compactor.await.expect("compactor");
        wait_all_applied(&parts).await;
        // Matching applied indices do not prove the snapshots succeeded: a
        // snapshot storage error shuts the core down after its last apply.
        // Force one more snapshot on every voter and wait (bounded) for its
        // publication at the final applied index, then check core health.
        for (id, p) in parts.iter().enumerate() {
            let target = p.raft.metrics().borrow().last_applied.map(|l| l.index);
            // A trigger landing while a build is in flight is a no-op, so
            // re-trigger until the publication reaches the target.
            let mut published = false;
            for _ in 0..60 {
                p.raft.trigger().snapshot().await.expect("trigger snapshot");
                let raft = &p.raft;
                if wait_until(500, || {
                    raft.metrics().borrow().snapshot.map(|l| l.index) >= target
                })
                .await
                {
                    published = true;
                    break;
                }
            }
            assert!(
                published,
                "node {id} did not publish a snapshot at {target:?}: {:?}",
                p.raft.metrics().borrow()
            );
            assert!(
                p.raft.metrics().borrow().running_state.is_ok(),
                "node {id} Raft core shut down: {:?}",
                p.raft.metrics().borrow().running_state
            );
        }
        for (id, p) in parts.iter().enumerate() {
            assert_eq!(p.divergence(), None, "node {id} diverged");
        }
        let claims: Vec<_> = parts.iter().map(|p| p.digest_claim()).collect();
        assert!(claims[0].is_some(), "the leader recorded a chain");
        assert_eq!(claims[0], claims[1], "follower 1 chain differs");
        assert_eq!(claims[0], claims[2], "follower 2 chain differs");
        for p in parts.iter() {
            p.raft.shutdown().await.ok();
        }
    }

    // --- #2387: the multi-entry staging protocol across an RF=3 group ---
    //
    // Defect class: a staged install unit spans several Raft entries, so the
    // staging buffer is replicated state that must survive every lifecycle
    // event of a replica — a leader lost mid-stage, a follower rebuilt from a
    // snapshot taken mid-stage, a node restarted mid-stage — and end
    // byte-identical on every replica, the unit published whole or not at
    // all.

    /// A process-deployment record for the staged-unit tests.
    fn staged_record(id: &str, key: u64) -> Event {
        Event::ProcessDeployed {
            deployment_key: key,
            process_definition_key: key,
            version: 1,
            process: ProcessBuilder::new(id)
                .start_event("s")
                .end_event("e")
                .connect("s", "e")
                .build()
                .expect("valid process"),
        }
    }

    fn staged_install(id: &str, key: u64, stage: nanobpmn_engine_core::InstallStage) -> Command {
        Command::InstallDeployment {
            events: vec![staged_record(id, key)],
            stage,
            fragment: None,
        }
    }

    /// The replica's whole engine state, serialized: replicas are compared
    /// byte for byte.
    async fn state_bytes(engine: &DeepthiHandle) -> Vec<u8> {
        engine
            .with(|j| serde_json::to_vec(&j.engine().snapshot().state).expect("state encodes"))
            .await
    }

    /// `(staged record count, published?)` per id, read from `engine`.
    async fn staged_view(engine: &DeepthiHandle, ids: &[&'static str]) -> (usize, Vec<bool>) {
        let ids = ids.to_vec();
        engine
            .with(move |j| {
                let state = j.engine().state();
                (
                    state.staged_deployment_install.len(),
                    ids.iter()
                        .map(|id| state.latest_active_process(id).is_some())
                        .collect(),
                )
            })
            .await
    }

    /// Waits until `part` has applied at least `index`.
    async fn applied_at_least(part: &RaftPartition, index: u64) -> bool {
        wait_until(10_000, || {
            part.raft
                .metrics()
                .borrow()
                .last_applied
                .is_some_and(|l| l.index >= index)
        })
        .await
    }

    fn last_log_index(part: &RaftPartition) -> u64 {
        part.raft.metrics().borrow().last_log_index.unwrap_or(0)
    }

    /// Boots `voters` in-process members of partition 0 over `cluster`
    /// (node 0 elected leader); returns the partitions and their engines.
    async fn boot_staging_group(
        cluster: &crate::raft_net::LocalCluster,
        voters: u64,
    ) -> (Vec<RaftPartition>, Vec<DeepthiHandle>) {
        let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
        let (mut parts, mut engines) = (Vec::new(), Vec::new());
        for id in 0..voters {
            let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
            let p = RaftPartition::bootstrap_member(
                id,
                0,
                engine.clone(),
                transport.clone(),
                None,
                false,
            )
            .await
            .expect("boot member");
            cluster.register(0, id, p.raft.clone());
            parts.push(p);
            engines.push(engine);
        }
        let mut members = BTreeMap::new();
        for id in 0..voters {
            members.insert(id, BasicNode::new(format!("local-{id}")));
        }
        parts[0].initialize(members).await.expect("form group");
        assert!(
            wait_until(3_000, || parts[0].raft.metrics().borrow().current_leader
                == Some(0))
            .await,
            "node 0 should win the initial election"
        );
        (parts, engines)
    }

    /// Stages `Begin` + `Continue` of unit `unit` (records `a`, `b`) through
    /// `leader` and waits until every part applied them.
    async fn stage_two_batches(leader: &RaftPartition, parts: &[&RaftPartition], unit: u64) {
        use nanobpmn_engine_core::InstallStage as S;
        leader
            .propose(staged_install("a", 11, S::Begin { unit }), 1_000)
            .await
            .expect("begin");
        leader
            .propose(staged_install("b", 12, S::Continue { unit, seq: 1 }), 1_001)
            .await
            .expect("continue");
        let idx = last_log_index(leader);
        for (n, p) in parts.iter().enumerate() {
            assert!(applied_at_least(p, idx).await, "part {n} applies the stage");
        }
    }

    /// Asserts every engine holds byte-identical state.
    async fn assert_byte_identical(engines: &[&DeepthiHandle], what: &str) {
        let reference = state_bytes(engines[0]).await;
        for (n, e) in engines.iter().enumerate().skip(1) {
            assert!(
                state_bytes(e).await == reference,
                "{what}: replica {n} state differs byte-wise from replica 0"
            );
        }
    }

    /// #2387: the leader dies mid-stage (`Begin`, `Continue` committed, no
    /// `Commit`). The new leader either COMPLETES the unit (the retried
    /// `Commit`) or DISCARDS it (a fresh reconcile pass `Begin`s a new unit),
    /// and both survivors end byte-identical, the unit published whole or
    /// not at all.
    async fn leader_killed_mid_stage(complete: bool) {
        use nanobpmn_engine_core::InstallStage as S;
        let cluster = crate::raft_net::LocalCluster::default();
        let (parts, engines) = boot_staging_group(&cluster, 3).await;
        stage_two_batches(&parts[0], &[&parts[0], &parts[1], &parts[2]], 7).await;
        for e in &engines {
            assert_eq!(staged_view(e, &["a", "b"]).await, (2, vec![false, false]));
        }
        assert_byte_identical(&[&engines[0], &engines[1], &engines[2]], "mid-stage").await;

        parts[0].raft.shutdown().await.ok();
        assert!(
            wait_until(10_000, || matches!(
                parts[1].raft.metrics().borrow().current_leader,
                Some(1) | Some(2)
            ))
            .await,
            "the survivors elect a new leader"
        );
        let new_leader = parts[1]
            .raft
            .metrics()
            .borrow()
            .current_leader
            .and_then(|id| usize::try_from(id).ok())
            .expect("new leader");
        let leader = &parts[new_leader];
        if complete {
            leader
                .propose(
                    staged_install("c", 13, S::Commit { unit: 7, seq: 2 }),
                    1_002,
                )
                .await
                .expect("commit");
        } else {
            leader
                .propose(staged_install("d", 14, S::Begin { unit: 8 }), 1_002)
                .await
                .expect("fresh begin");
            leader
                .propose(
                    staged_install("e", 15, S::Commit { unit: 8, seq: 1 }),
                    1_003,
                )
                .await
                .expect("fresh commit");
            // The stale unit's late Commit publishes nothing.
            leader
                .propose(
                    staged_install("c", 13, S::Commit { unit: 7, seq: 2 }),
                    1_004,
                )
                .await
                .expect("stale commit applies (as a no-op)");
        }
        let idx = last_log_index(leader);
        for p in [&parts[1], &parts[2]] {
            assert!(
                applied_at_least(p, idx).await,
                "survivor applies the outcome"
            );
        }
        let ids = ["a", "b", "c", "d", "e"];
        let want = if complete {
            vec![true, true, true, false, false]
        } else {
            vec![false, false, false, true, true]
        };
        for e in [&engines[1], &engines[2]] {
            assert_eq!(staged_view(e, &ids).await, (0, want.clone()));
        }
        assert_byte_identical(&[&engines[1], &engines[2]], "after failover").await;
        for p in &parts[1..] {
            p.raft.shutdown().await.ok();
        }
    }

    /// #2578: a chunked signal broadcast survives a leader change. The
    /// continuation is replicated engine state, so the new leader resumes the
    /// chain where the killed one left it: every subscriber at broadcast time
    /// receives the signal exactly once, a duplicate proposal of the finished
    /// chain is a no-op, and the survivors end byte-identical.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn rf3_chunked_broadcast_resumes_exactly_once_after_failover() {
        const CAP: usize = 3;
        const SUBSCRIBERS: usize = 8;
        let cluster = crate::raft_net::LocalCluster::default();
        let (parts, engines) = boot_staging_group(&cluster, 3).await;
        for e in &engines {
            e.with(|j| j.set_fanout_cap_ceiling_for_test(CAP)).await;
        }
        let process = ProcessBuilder::new("await-signal")
            .start_event("s")
            .signal_intermediate_catch_event("await", "all-clear")
            .end_event("e")
            .connect("s", "await")
            .connect("await", "e")
            .build()
            .expect("valid process");
        let leader = &parts[0];
        leader
            .propose(Command::DeployProcess(process), 1_000)
            .await
            .expect("deploy");
        for n in 0..SUBSCRIBERS {
            leader
                .propose(Command::create_instance("await-signal"), 1_001 + n as u64)
                .await
                .expect("create");
        }
        let correlated = |events: &[Event]| {
            events
                .iter()
                .filter(|e| matches!(e, Event::SignalCorrelated { .. }))
                .count()
        };
        let first = leader
            .propose(
                Command::BroadcastSignal {
                    signal_name: "all-clear".into(),
                    variables: BTreeMap::new(),
                    signal_key: None,
                },
                2_000,
            )
            .await
            .expect("broadcast");
        assert_eq!(correlated(&first), CAP, "the first chunk is capped");
        let pending = |e: &DeepthiHandle| {
            let e = e.clone();
            async move { e.with(|j| j.engine().pending_fanout_keys()).await }
        };
        let keys = pending(&engines[0]).await;
        assert_eq!(keys.len(), 1, "the continuation is recorded");
        let second = leader
            .propose(Command::ContinueFanout { key: keys[0] }, 2_001)
            .await
            .expect("second chunk");
        assert_eq!(correlated(&second), CAP);
        let idx = last_log_index(leader);
        for p in &parts {
            assert!(
                applied_at_least(p, idx).await,
                "every replica applies chunk 2"
            );
        }

        parts[0].raft.shutdown().await.ok();
        assert!(
            wait_until(10_000, || matches!(
                parts[1].raft.metrics().borrow().current_leader,
                Some(1) | Some(2)
            ))
            .await,
            "the survivors elect a new leader"
        );
        let new_leader = parts[1]
            .raft
            .metrics()
            .borrow()
            .current_leader
            .and_then(|id| usize::try_from(id).ok())
            .expect("new leader");
        let leader = &parts[new_leader];
        // The new leader's tick reads the replicated continuation.
        assert_eq!(pending(&engines[new_leader]).await, keys);
        let mut total = correlated(&first) + correlated(&second);
        let mut now = 3_000;
        while let Some(key) = pending(&engines[new_leader]).await.first().copied() {
            let events = leader
                .propose(Command::ContinueFanout { key }, now)
                .await
                .expect("next chunk");
            assert!(correlated(&events) <= CAP);
            total += correlated(&events);
            now += 1;
        }
        assert_eq!(total, SUBSCRIBERS, "every subscriber got the signal once");
        let dup = leader
            .propose(Command::ContinueFanout { key: keys[0] }, now)
            .await
            .expect("duplicate proposal applies as a no-op");
        assert!(dup.is_empty(), "a finished chain never repeats: {dup:?}");
        let idx = last_log_index(leader);
        for p in [&parts[1], &parts[2]] {
            assert!(applied_at_least(p, idx).await, "survivor applies the chain");
        }
        for e in [&engines[1], &engines[2]] {
            let completed = e
                .with(|j| {
                    j.engine()
                        .state()
                        .instances
                        .values()
                        .filter(|i| {
                            i.state == nanobpmn_engine_core::ProcessInstanceState::Completed
                        })
                        .count()
                })
                .await;
            assert_eq!(completed, SUBSCRIBERS);
            assert!(pending(e).await.is_empty());
        }
        assert_byte_identical(&[&engines[1], &engines[2]], "after failover").await;
        for p in &parts[1..] {
            p.raft.shutdown().await.ok();
        }
    }

    /// #2578 mixed-version fence: while any member lacks
    /// `fanout-bounds-v1` the leader marks nothing, so every replica applies
    /// a signal broadcast unbounded (the previous release's semantics: all
    /// subscribers in ONE entry, no continuation recorded). Control: the same
    /// broadcast in an all-new group is chunked, proving the capability gate
    /// (not the test ceiling) selects the semantics.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn mixed_version_group_keeps_unbounded_fanout() {
        use crate::raft_net::LocalCluster;
        let cluster = LocalCluster::default();
        let mixed: Arc<dyn RaftTransport> = Arc::new(MixedVersion {
            inner: cluster.clone(),
            legacy: 2,
        });
        let (correlated, pending, marked) = broadcast_on_group(cluster, mixed).await;
        assert!(!marked, "a mixed-version group never marks an entry");
        assert_eq!(correlated, 8, "one unbounded entry correlates everyone");
        assert!(
            pending.iter().all(|p| *p == 0),
            "no continuation: {pending:?}"
        );

        let cluster = LocalCluster::default();
        let all_new: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
        let (correlated, pending, marked) = broadcast_on_group(cluster, all_new).await;
        assert!(marked, "an all-new group marks the entry");
        assert_eq!(correlated, 3, "the marked entry is capped");
        assert!(pending.iter().all(|p| *p == 1), "continuation: {pending:?}");
    }

    /// Boots a 3-voter p0 group over `transport` with a fan-out test ceiling
    /// of 3 records and 2 KiB, parks one instance on a call activity whose called instance
    /// holds 8 user tasks under a signal boundary, broadcasts the signal and
    /// returns: whether the committed entry was marked
    /// `fanout_teardown_continuations`, whether the broadcast entry recorded
    /// a forced teardown continuation (with its #3558 replay fence), and
    /// each replica's `fanout_teardown_continuations_required` latch. The
    /// replicas are asserted byte-identical.
    async fn teardown_on_group(
        cluster: crate::raft_net::LocalCluster,
        transport: Arc<dyn RaftTransport>,
    ) -> (bool, bool, Vec<bool>) {
        let mut parts = Vec::new();
        let mut engines = Vec::new();
        for id in 0u64..3 {
            let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
            engine
                .with(|j| {
                    j.set_fanout_cap_ceiling_for_test(3);
                    j.set_fanout_byte_budget_ceiling_for_test(2 * 1024);
                })
                .await;
            let p = RaftPartition::bootstrap_member(
                id,
                0,
                engine.clone(),
                transport.clone(),
                None,
                false,
            )
            .await
            .expect("boot member");
            cluster.register(0, id, p.raft.clone());
            parts.push(p);
            engines.push(engine);
        }
        let mut members = BTreeMap::new();
        for id in 0u64..3 {
            members.insert(id, BasicNode::new(format!("local-{id}")));
        }
        parts[0].initialize(members).await.expect("form group");
        assert!(
            wait_until(3_000, || parts[0].raft.metrics().borrow().current_leader
                == Some(0))
            .await
        );
        let mut child = ProcessBuilder::new("wide-child")
            .start_event("cs")
            .parallel_gateway("fork")
            .parallel_gateway("join")
            .end_event("ce")
            .connect("cs", "fork")
            .connect("join", "ce");
        for i in 0..8 {
            let t = format!("ct{i}");
            child = child
                .user_task(t.clone())
                .connect("fork", t.clone())
                .connect(t, "join");
        }
        let parent = ProcessBuilder::new("await-signal")
            .start_event("start")
            .call_activity("call", "wide-child")
            .end_event("end")
            .end_event("after")
            .connect("start", "call")
            .connect("call", "end")
            .signal_boundary_event("sig", "call", "all-clear")
            .connect("sig", "after")
            .build()
            .expect("valid parent");
        parts[0]
            .propose(
                Command::DeployProcess(child.build().expect("valid child")),
                1_000,
            )
            .await
            .expect("deploy child");
        parts[0]
            .propose(Command::DeployProcess(parent), 1_001)
            .await
            .expect("deploy parent");
        parts[0]
            .propose(Command::create_instance("await-signal"), 1_002)
            .await
            .expect("create");
        let events = parts[0]
            .propose(
                Command::BroadcastSignal {
                    signal_name: "all-clear".into(),
                    variables: BTreeMap::new(),
                    signal_key: None,
                },
                2_000,
            )
            .await
            .expect("broadcast");
        let forced = events.iter().any(|e| {
            matches!(e, Event::FanoutContinuationRecorded { continuation, .. }
                if continuation.is_forced_teardown())
        });
        let fenced = events
            .iter()
            .any(|e| matches!(e, Event::FanoutTeardownForced { .. }));
        assert_eq!(forced, fenced, "a forced record travels with its fence");
        let idx = last_log_index(&parts[0]);
        for p in &parts {
            assert!(applied_at_least(p, idx).await, "every replica applies");
        }
        let mut latched = Vec::new();
        for e in &engines {
            latched.push(
                e.with(|j| j.engine().fanout_teardown_continuations_required())
                    .await,
            );
        }
        assert_byte_identical(
            &[&engines[0], &engines[1], &engines[2]],
            "after the teardown broadcast",
        )
        .await;
        let marked = cluster_capability_gate(
            &parts[0].raft,
            transport.as_ref(),
            nano_falcon_protocol::cluster_join::FEATURE_FANOUT_TEARDOWN_CONTINUATIONS,
        )
        .await;
        for p in &parts {
            p.raft.shutdown().await.ok();
        }
        (marked, forced, latched)
    }

    /// #3558 review: the `fanout_teardown_continuations` entry mark, driven
    /// through Raft apply. While a member lacks the capability the leader
    /// marks nothing and every replica tears the oversized recipient down
    /// inline (no forced continuation, no latch); in an all-capable group the
    /// mark reaches every replica's apply, which splits the teardown into a
    /// forced continuation. Removing the apply-side setter fails the control.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn teardown_continuation_mark_reaches_raft_apply() {
        use crate::raft_net::LocalCluster;
        let cluster = LocalCluster::default();
        // The legacy member lacks only the teardown capability, so the
        // entry is still byte-bounded and the inline path is the gate's.
        let mixed: Arc<dyn RaftTransport> = Arc::new(LacksFeature {
            inner: cluster.clone(),
            legacy: 2,
            feature: nano_falcon_protocol::cluster_join::FEATURE_FANOUT_TEARDOWN_CONTINUATIONS,
        });
        let (marked, forced, latched) = teardown_on_group(cluster, mixed).await;
        assert!(!marked, "a mixed-version group never marks an entry");
        assert!(!forced, "inline teardown records no forced continuation");
        assert_eq!(latched, vec![false; 3]);

        let cluster = LocalCluster::default();
        let all_new: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
        let (marked, forced, latched) = teardown_on_group(cluster, all_new).await;
        assert!(marked, "an all-new group marks the entry");
        assert!(forced, "the marked entry splits the teardown");
        assert_eq!(latched, vec![true; 3]);
    }

    /// Boots a 3-voter p0 group over `transport` with a fan-out test ceiling
    /// of 4 records and 2 KiB, parks one instance with 40 sibling embedded
    /// sub-processes (each holding a user task) under a signal boundary,
    /// broadcasts the signal and returns: whether the leader's gate marks
    /// `scope_teardown_stages`, whether the broadcast entry journaled the
    /// #3698 `ScopeTeardownStaged` fence, and each replica's
    /// `scope_teardown_stages_required` latch. The replicas are asserted
    /// byte-identical.
    async fn scope_stages_on_group(
        cluster: crate::raft_net::LocalCluster,
        transport: Arc<dyn RaftTransport>,
    ) -> (bool, bool, Vec<bool>) {
        let mut parts = Vec::new();
        let mut engines = Vec::new();
        for id in 0u64..3 {
            let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
            engine
                .with(|j| {
                    j.set_fanout_cap_ceiling_for_test(4);
                    j.set_fanout_byte_budget_ceiling_for_test(2 * 1024);
                })
                .await;
            let p = RaftPartition::bootstrap_member(
                id,
                0,
                engine.clone(),
                transport.clone(),
                None,
                false,
            )
            .await
            .expect("boot member");
            cluster.register(0, id, p.raft.clone());
            parts.push(p);
            engines.push(engine);
        }
        let mut members = BTreeMap::new();
        for id in 0u64..3 {
            members.insert(id, BasicNode::new(format!("local-{id}")));
        }
        parts[0].initialize(members).await.expect("form group");
        assert!(
            wait_until(3_000, || parts[0].raft.metrics().borrow().current_leader
                == Some(0))
            .await
        );
        let mut b = ProcessBuilder::new("await-signal")
            .start_event("start")
            .end_event("end")
            .end_event("after")
            .sub_process("outer", "outer_start")
            .start_event("outer_start")
            .parallel_gateway("fork")
            .parallel_gateway("join")
            .end_event("outer_end")
            .connect("start", "outer")
            .connect("outer", "end")
            .connect("outer_start", "fork")
            .connect("join", "outer_end")
            .contained_in("outer_start", "outer")
            .contained_in("fork", "outer")
            .contained_in("join", "outer")
            .contained_in("outer_end", "outer")
            .signal_boundary_event("sig", "outer", "all-clear")
            .connect("sig", "after");
        for i in 0..40 {
            let (s, ss, se, t) = (
                format!("s{i}"),
                format!("s{i}_start"),
                format!("s{i}_end"),
                format!("s{i}_task"),
            );
            b = b
                .sub_process(s.clone(), ss.clone())
                .start_event(ss.clone())
                .user_task(t.clone())
                .end_event(se.clone())
                .connect(ss.clone(), t.clone())
                .connect(t.clone(), se.clone())
                .connect("fork", s.clone())
                .connect(s.clone(), "join")
                .contained_in(s.clone(), "outer")
                .contained_in(ss, s.clone())
                .contained_in(t, s.clone())
                .contained_in(se, s);
        }
        parts[0]
            .propose(
                Command::DeployProcess(b.build().expect("valid model")),
                1_000,
            )
            .await
            .expect("deploy");
        parts[0]
            .propose(Command::create_instance("await-signal"), 1_001)
            .await
            .expect("create");
        let events = parts[0]
            .propose(
                Command::BroadcastSignal {
                    signal_name: "all-clear".into(),
                    variables: BTreeMap::new(),
                    signal_key: None,
                },
                2_000,
            )
            .await
            .expect("broadcast");
        let fenced = events
            .iter()
            .any(|e| matches!(e, Event::ScopeTeardownStaged { .. }));
        let idx = last_log_index(&parts[0]);
        for p in &parts {
            assert!(applied_at_least(p, idx).await, "every replica applies");
        }
        let mut latched = Vec::new();
        for e in &engines {
            latched.push(
                e.with(|j| j.engine().scope_teardown_stages_required())
                    .await,
            );
        }
        assert_byte_identical(
            &[&engines[0], &engines[1], &engines[2]],
            "after the scope teardown broadcast",
        )
        .await;
        let marked = cluster_capability_gate(
            &parts[0].raft,
            transport.as_ref(),
            nano_falcon_protocol::cluster_join::FEATURE_SCOPE_TEARDOWN_STAGES,
        )
        .await;
        for p in &parts {
            p.raft.shutdown().await.ok();
        }
        (marked, fenced, latched)
    }

    /// #3698 (operator ruling on #4034): the `scope_teardown_stages` entry
    /// mark, driven through Raft apply in a mixed-version group. While a
    /// member lacks `scope-teardown-stages-v1` the leader marks nothing and
    /// every replica announces every container at once (no fence, no latch),
    /// as the previous release does; in an all-capable group the mark
    /// reaches every replica's apply, which stages the announcements behind
    /// the replay fence. Removing the apply-side setter fails the control.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn scope_teardown_stages_mark_reaches_raft_apply() {
        use crate::raft_net::LocalCluster;
        let cluster = LocalCluster::default();
        let mixed: Arc<dyn RaftTransport> = Arc::new(LacksFeature {
            inner: cluster.clone(),
            legacy: 2,
            feature: nano_falcon_protocol::cluster_join::FEATURE_SCOPE_TEARDOWN_STAGES,
        });
        let (marked, fenced, latched) = scope_stages_on_group(cluster, mixed).await;
        assert!(!marked, "a mixed-version group never marks an entry");
        assert!(!fenced, "the legacy path journals no stage fence");
        assert_eq!(latched, vec![false; 3]);

        let cluster = LocalCluster::default();
        let all_new: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
        let (marked, fenced, latched) = scope_stages_on_group(cluster, all_new).await;
        assert!(marked, "an all-new group marks the entry");
        assert!(fenced, "the marked entry stages the announcements");
        assert_eq!(latched, vec![true; 3]);
    }

    /// #2700 mixed-version fence: an older replica ignores the replicated
    /// `caller` and journals no `CallerAttributed` record, so its entry
    /// digest chain would diverge from an upgraded replica's. While any group
    /// member lacks `caller-attribution-v1` the leader strips the caller, so
    /// every replica journals the command unattributed; the control, an
    /// all-new group, attributes the same command.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn mixed_version_group_replicates_no_caller() {
        use crate::raft_net::LocalCluster;
        let cluster = LocalCluster::default();
        let mixed: Arc<dyn RaftTransport> = Arc::new(MixedVersion {
            inner: cluster.clone(),
            legacy: 2,
        });
        let attributed = attributed_deploy_on_group(cluster, mixed).await;
        assert!(
            attributed.iter().all(|n| *n == 0),
            "a mixed-version group journals no caller on any replica: {attributed:?}"
        );

        let cluster = LocalCluster::default();
        let all_new: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
        let attributed = attributed_deploy_on_group(cluster, all_new).await;
        assert!(
            attributed.iter().all(|n| *n == 1),
            "an all-new group attributes the command on every replica: {attributed:?}"
        );
    }

    /// Boots a 3-voter p0 group over `transport`, proposes a deploy inside a
    /// caller scope and returns, per replica, how many `CallerAttributed`
    /// records its journal holds once every replica applied the entry.
    async fn attributed_deploy_on_group(
        cluster: crate::raft_net::LocalCluster,
        transport: Arc<dyn RaftTransport>,
    ) -> Vec<usize> {
        let mut parts = Vec::new();
        let mut exports = Vec::new();
        for id in 0u64..3 {
            let mut journal = Journal::in_memory_partition(0);
            let (tx, rx) = std::sync::mpsc::channel();
            journal.set_exporter(tx, Arc::new(std::sync::atomic::AtomicU64::new(0)));
            exports.push(rx);
            let p = RaftPartition::bootstrap_member(
                id,
                0,
                DeepthiHandle::spawn(journal, 0, None),
                transport.clone(),
                None,
                false,
            )
            .await
            .expect("boot member");
            cluster.register(0, id, p.raft.clone());
            parts.push(p);
        }
        let mut members = BTreeMap::new();
        for id in 0u64..3 {
            members.insert(id, BasicNode::new(format!("local-{id}")));
        }
        parts[0].initialize(members).await.expect("form group");
        assert!(
            wait_until(3_000, || parts[0].raft.metrics().borrow().current_leader
                == Some(0))
            .await
        );
        crate::caller::scope(
            Some(nanobpmn_engine_core::CallerClaims::user("oidc:corp:alice")),
            parts[0].propose(deploy_command(), 1_000),
        )
        .await
        .expect("deploy");
        let idx = last_log_index(&parts[0]);
        for p in &parts {
            assert!(applied_at_least(p, idx).await, "every replica applies");
        }
        let mut attributed = Vec::new();
        for rx in &exports {
            let mut exported = Vec::new();
            while let Ok(batch) = rx.recv_timeout(std::time::Duration::from_secs(3)) {
                exported.extend(batch.events.iter().cloned());
                if exported
                    .iter()
                    .any(|e| matches!(e, Event::ProcessDeployed { .. }))
                {
                    break;
                }
            }
            assert!(
                exported
                    .iter()
                    .any(|e| matches!(e, Event::ProcessDeployed { .. })),
                "every replica exports the deploy: {exported:?}"
            );
            attributed.push(
                exported
                    .iter()
                    .filter(|e| matches!(e, Event::CallerAttributed { .. }))
                    .count(),
            );
        }
        for p in &parts {
            p.raft.shutdown().await.ok();
        }
        attributed
    }

    /// #2700 previous-release decoder regression: a release supporting at
    /// most `CLUSTER_VERSION_FANOUT_BOUNDS` ignores the unknown `caller`, so
    /// an attributed entry must carry a cluster version past it, whatever
    /// latch is also set — the old decoder then refuses it on local log
    /// reload instead of replaying it unattributed (a diverging digest).
    #[test]
    fn attributed_entry_is_rejected_by_previous_release_decoder() {
        const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 = CLUSTER_VERSION_FANOUT_BOUNDS;
        let cluster_version = |json: &str| -> u32 {
            serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
                .as_u64()
                .unwrap_or(0) as u32
        };
        for mask in 0u8..32 {
            let mut entry = ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 1);
            entry.start_dispatch_ack = mask & 1 != 0;
            entry.stored_value_bounds = mask & 2 != 0;
            entry.start_admission_shed = mask & 4 != 0;
            if mask & 8 != 0 {
                entry.enable_stored_value_bounds_v2();
            }
            if mask & 16 != 0 {
                entry.enable_fanout_bounds();
            }
            let plain = serde_json::to_string(&entry).unwrap();
            assert!(cluster_version(&plain) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION);
            entry.caller = Some(nanobpmn_engine_core::CallerClaims::user("oidc:corp:alice"));
            let attributed = serde_json::to_string(&entry).unwrap();
            assert_eq!(
                cluster_version(&attributed),
                CLUSTER_VERSION_CALLER_ATTRIBUTION,
                "{attributed}"
            );
            assert!(
                cluster_version(&attributed) > PREVIOUS_SUPPORTED_CLUSTER_VERSION,
                "{attributed}"
            );
            assert!(
                entry.approx_bytes() >= attributed.len() as u64,
                "{attributed}"
            );
            let back: ReplicatedCommand = serde_json::from_str(&attributed).unwrap();
            assert_eq!(back.caller, entry.caller);
            // A caller without its cluster version is refused, never guessed.
            let forged = attributed.replace(
                &format!(r#","cluster_version":{CLUSTER_VERSION_CALLER_ATTRIBUTION}"#),
                "",
            );
            assert!(serde_json::from_str::<ReplicatedCommand>(&forged).is_err());
        }
    }

    /// #3903: the encoder and decoder build latches through the one
    /// [`ClusterVersionLatches::derive`], so for every envelope latch
    /// combination over commands that do and do not carry command-derived
    /// latches, an encoded entry decodes to identical latches and the
    /// decoder accepts the writer's own stamp.
    #[test]
    fn every_latch_combination_round_trips_with_identical_latches() {
        use nanobpmn_engine_core::identity::{
            IdentityCommand, IdentityRecord, authz::AuthorizationPolicy,
        };
        let policy = AuthorizationPolicy {
            authorizations_enabled: true,
            multi_tenancy_checks_enabled: true,
        };
        let commands = [
            Command::Identity {
                command: IdentityCommand::Initialize(Default::default()),
                local_users_enabled: false,
                stamp_revisions: false,
            },
            Command::Identity {
                command: IdentityCommand::Initialize(Default::default()),
                local_users_enabled: false,
                stamp_revisions: true,
            },
            Command::Identity {
                command: IdentityCommand::SetEnforcementPolicy(policy),
                local_users_enabled: false,
                stamp_revisions: false,
            },
            Command::InstallDeployment {
                events: vec![Event::IdentityChanged {
                    revision: 1,
                    record: IdentityRecord::Initialized,
                }],
                stage: Default::default(),
                fragment: None,
            },
        ];
        for command in commands {
            for mask in 0u16..4096 {
                let mut entry = ReplicatedCommand::new(command.clone(), 1);
                entry.start_dispatch_ack = mask & 1 != 0;
                entry.stored_value_bounds = mask & 2 != 0;
                entry.start_admission_shed = mask & 4 != 0;
                if mask & 8 != 0 {
                    entry.enable_stored_value_bounds_v2();
                }
                if mask & 16 != 0 {
                    entry.enable_fanout_bounds();
                }
                if mask & 32 != 0 {
                    entry.caller =
                        Some(nanobpmn_engine_core::CallerClaims::user("oidc:corp:alice"));
                }
                if mask & 64 != 0 {
                    entry.enable_adhoc_tool_boundaries();
                }
                if mask & 128 != 0 {
                    entry.enable_fanout_byte_bounds();
                }
                if mask & 256 != 0 {
                    entry.enable_adhoc_script_tools();
                }
                if mask & 512 != 0 {
                    entry.enable_deployment_reused_definition();
                }
                if mask & 1024 != 0 {
                    entry.enable_usage_assigned_at();
                }
                if mask & 2048 != 0 {
                    entry.enable_fanout_teardown_continuations();
                }
                let latches = entry.cluster_version_latches();
                assert!(latches.accepts(latches.stamp()));
                let json = serde_json::to_string(&entry).unwrap();
                let back: ReplicatedCommand = serde_json::from_str(&json)
                    .unwrap_or_else(|e| panic!("mask {mask}: {e}: {json}"));
                assert_eq!(back.cluster_version_latches(), latches, "{json}");
            }
        }
    }

    /// #2827 / #3455 previous-release decoder regression: an entry carrying
    /// the replicated authorization enforcement policy (the command itself,
    /// or an install of its record) is stamped
    /// `CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY_V2` whatever latch or caller
    /// is also set, so every release that does not enforce the policy per
    /// command (v0.21 through v0.24.1 support at most
    /// `CLUSTER_VERSION_ADHOC_SCRIPT_TOOLS`) refuses it on log reload instead
    /// of applying attributed commands unchecked. This build round-trips it,
    /// still reloads the entry under the stamp the previous releases wrote,
    /// and refuses a stripped or otherwise forged stamp.
    #[test]
    fn enforcement_policy_entry_is_rejected_by_previous_release_decoder() {
        use nanobpmn_engine_core::identity::{
            IdentityCommand, IdentityRecord, authz::AuthorizationPolicy,
        };
        /// The newest cluster version v0.21 through v0.24.1 apply.
        const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 = CLUSTER_VERSION_ADHOC_SCRIPT_TOOLS;
        let policy = AuthorizationPolicy {
            authorizations_enabled: true,
            multi_tenancy_checks_enabled: true,
        };
        let cluster_version = |json: &str| -> u32 {
            serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
                .as_u64()
                .unwrap_or(0) as u32
        };
        let stamp = |version: u32| format!(r#","cluster_version":{version}"#);
        let carriers = [
            Command::Identity {
                command: IdentityCommand::SetEnforcementPolicy(policy),
                local_users_enabled: false,
                stamp_revisions: false,
            },
            Command::InstallDeployment {
                events: vec![Event::IdentityChanged {
                    revision: 0,
                    record: IdentityRecord::EnforcementPolicySet(policy),
                }],
                stage: Default::default(),
                fragment: None,
            },
        ];
        for command in carriers {
            for mask in 0u16..4096 {
                let mut entry = ReplicatedCommand::new(command.clone(), 1);
                // #3597: before the transition every member reads, the entry
                // keeps the pre-#3455 stamp and decodes unfenced.
                {
                    let mut unfenced = entry.clone();
                    unfenced.start_dispatch_ack = mask & 1 != 0;
                    let json = serde_json::to_string(&unfenced).unwrap();
                    assert_eq!(
                        Some(cluster_version(&json)),
                        unfenced.cluster_version_latches().legacy_stamp(),
                        "{json}"
                    );
                    let back: ReplicatedCommand = serde_json::from_str(&json).unwrap();
                    assert!(!back.enforcement_policy_fenced, "{json}");
                }
                // The transition (every member advertises `-v3`): stamp 17.
                entry.enable_enforcement_policy_fenced();
                entry.start_dispatch_ack = mask & 1 != 0;
                entry.stored_value_bounds = mask & 2 != 0;
                entry.start_admission_shed = mask & 4 != 0;
                if mask & 8 != 0 {
                    entry.enable_stored_value_bounds_v2();
                }
                if mask & 16 != 0 {
                    entry.enable_fanout_bounds();
                }
                if mask & 32 != 0 {
                    entry.caller =
                        Some(nanobpmn_engine_core::CallerClaims::user("oidc:corp:alice"));
                }
                if mask & 64 != 0 {
                    entry.enable_adhoc_tool_boundaries();
                }
                if mask & 128 != 0 {
                    entry.enable_fanout_byte_bounds();
                }
                if mask & 256 != 0 {
                    entry.enable_adhoc_script_tools();
                }
                // The fully upgraded propose batcher marks every entry
                // (#3080): stamp 13 must not override the policy stamp.
                if mask & 512 != 0 {
                    entry.enable_deployment_reused_definition();
                }
                // The batcher marks these two policy carriers as well
                // (#3278, #3049): stamps 14 / 15 must not override 16.
                if mask & 1024 != 0 {
                    entry.enable_usage_assigned_at();
                }
                if mask & 2048 != 0 {
                    entry.enable_fanout_teardown_continuations();
                }
                let json = serde_json::to_string(&entry).unwrap();
                assert_eq!(
                    cluster_version(&json),
                    CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY_V2,
                    "{json}"
                );
                assert!(cluster_version(&json) > PREVIOUS_SUPPORTED_CLUSTER_VERSION);
                // A node downgraded to a previous release refuses it on reload.
                assert!(
                    cluster_version_error(cluster_version(&json))
                        .contains("downgrading is not supported")
                );
                let back: ReplicatedCommand = serde_json::from_str(&json).unwrap();
                assert_eq!(back.command, entry.command);
                assert!(back.enforcement_policy_fenced, "{json}");
                assert_eq!(
                    back.deployment_reused_definition, entry.deployment_reused_definition,
                    "{json}"
                );
                assert_eq!(back.usage_assigned_at, entry.usage_assigned_at, "{json}");
                assert_eq!(
                    back.fanout_teardown_continuations, entry.fanout_teardown_continuations,
                    "{json}"
                );
                let current = stamp(CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY_V2);
                let forged = json.replace(&current, "");
                assert!(
                    serde_json::from_str::<ReplicatedCommand>(&forged).is_err(),
                    "{forged}"
                );
                // The stamp a previous release wrote for this entry still
                // reloads here (a log committed before the upgrade), and no
                // other stamp does.
                let previous = entry
                    .cluster_version_latches()
                    .legacy_stamp()
                    .expect("a policy-bearing entry has a legacy stamp");
                // A reused-definition mark (#3080) postdates v0.24.1: a
                // pre-#3455 build carrying it stamped the policy entry 13.
                if entry.fanout_teardown_continuations {
                    assert_eq!(
                        previous, CLUSTER_VERSION_FANOUT_TEARDOWN_CONTINUATIONS,
                        "{json}"
                    );
                } else if entry.usage_assigned_at {
                    assert_eq!(previous, CLUSTER_VERSION_USAGE_ASSIGNED_AT, "{json}");
                }
                let previous_bound = if entry.fanout_teardown_continuations {
                    CLUSTER_VERSION_FANOUT_TEARDOWN_CONTINUATIONS
                } else if entry.usage_assigned_at {
                    CLUSTER_VERSION_USAGE_ASSIGNED_AT
                } else if entry.deployment_reused_definition {
                    CLUSTER_VERSION_DEPLOYMENT_REUSED_DEFINITION
                } else {
                    PREVIOUS_SUPPORTED_CLUSTER_VERSION
                };
                assert!(previous <= previous_bound, "{json}");
                let legacy = json.replace(&current, &stamp(previous));
                let back: ReplicatedCommand =
                    serde_json::from_str(&legacy).unwrap_or_else(|e| panic!("{legacy}: {e}"));
                assert_eq!(back.command, entry.command);
                for other in 1..=SUPPORTED_CLUSTER_VERSION {
                    if other == previous || other == CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY_V2 {
                        continue;
                    }
                    let forged = json.replace(&current, &stamp(other));
                    assert!(
                        serde_json::from_str::<ReplicatedCommand>(&forged).is_err(),
                        "{forged}"
                    );
                }
            }
        }
        // Identity content without the policy keeps its previous stamp.
        let plain = ReplicatedCommand::new(
            Command::Identity {
                command: IdentityCommand::Initialize(Default::default()),
                local_users_enabled: false,
                stamp_revisions: false,
            },
            1,
        );
        let json = serde_json::to_string(&plain).unwrap();
        assert!(
            cluster_version(&json) <= CLUSTER_VERSION_CALLER_ATTRIBUTION,
            "{json}"
        );
        // An entry without the policy cannot borrow the policy stamp.
        let forged = json.replacen(
            '{',
            &format!(r#"{{"cluster_version":{CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY_V2},"#),
            1,
        );
        assert!(
            serde_json::from_str::<ReplicatedCommand>(&forged).is_err(),
            "{forged}"
        );
    }

    /// #3455: policy-bearing entries exactly as v0.24.1 stamped them still
    /// reload. The legacy stamps are fixed literals (7, 11, 12), not derived
    /// from the decoder's own precedence helper, so a precedence change that
    /// would strand an existing log fails here.
    #[test]
    fn v0_24_1_policy_entry_stamps_still_reload() {
        use nanobpmn_engine_core::identity::{
            IdentityCommand, IdentityRecord, authz::AuthorizationPolicy,
        };
        let policy = AuthorizationPolicy {
            authorizations_enabled: true,
            multi_tenancy_checks_enabled: true,
        };
        let identity = |stamp_revisions| Command::Identity {
            command: IdentityCommand::SetEnforcementPolicy(policy),
            local_users_enabled: false,
            stamp_revisions,
        };
        let install = |revision| Command::InstallDeployment {
            events: vec![Event::IdentityChanged {
                revision,
                record: IdentityRecord::EnforcementPolicySet(policy),
            }],
            stage: Default::default(),
            fragment: None,
        };
        let current = r#""cluster_version":17"#;
        // (command, script-tools mark, the literal stamp v0.24.1 wrote)
        let fixtures: [(Command, bool, &str); 6] = [
            (identity(false), false, r#""cluster_version":7"#),
            (install(0), false, r#""cluster_version":7"#),
            (identity(true), false, r#""cluster_version":11"#),
            (install(3), false, r#""cluster_version":11"#),
            (identity(false), true, r#""cluster_version":12"#),
            (install(0), true, r#""cluster_version":12"#),
        ];
        for (command, script_tools, legacy) in fixtures {
            let mut entry = ReplicatedCommand::new(command.clone(), 1);
            // #3597: and this build, before the transition, writes exactly
            // the stamp v0.24.1 wrote.
            {
                let mut unfenced = entry.clone();
                if script_tools {
                    unfenced.enable_adhoc_script_tools();
                }
                let json = serde_json::to_string(&unfenced).unwrap();
                assert!(json.contains(legacy), "{json}");
            }
            entry.enable_enforcement_policy_fenced();
            if script_tools {
                entry.enable_adhoc_script_tools();
            }
            let json = serde_json::to_string(&entry).unwrap();
            assert!(json.contains(current), "{json}");
            let old = json.replace(current, legacy);
            let back: ReplicatedCommand =
                serde_json::from_str(&old).unwrap_or_else(|e| panic!("{old}: {e}"));
            assert_eq!(back.command, command, "{old}");
        }
    }

    /// #3455: an install carrying both a receive-task definition and the
    /// enforcement policy is stamped 14, and still reloads under the stamp a
    /// previous release wrote for it (9, the receive-task latch, when no
    /// higher-priority legacy flag is set). Any other stamp is refused.
    #[test]
    fn receive_task_and_policy_install_stamps_14_and_reloads_legacy_9() {
        use nanobpmn_engine_core::identity::{IdentityRecord, authz::AuthorizationPolicy};
        let process = nanobpmn_engine_core::bpmn::parse_bpmn(
            r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
            <bpmn:message id="M" name="go"><bpmn:extensionElements><zeebe:subscription correlationKey="=k" /></bpmn:extensionElements></bpmn:message>
            <bpmn:process id="p"><bpmn:startEvent id="s" /><bpmn:receiveTask id="r" messageRef="M" />
            <bpmn:sequenceFlow id="f" sourceRef="s" targetRef="r" /></bpmn:process></bpmn:definitions>"#,
        )
        .unwrap()
        .remove(0);
        let policy = AuthorizationPolicy {
            authorizations_enabled: true,
            multi_tenancy_checks_enabled: true,
        };
        let command = Command::InstallDeployment {
            events: vec![
                Event::ProcessDeployed {
                    deployment_key: 1,
                    process_definition_key: 2,
                    version: 1,
                    process,
                },
                Event::IdentityChanged {
                    revision: 0,
                    record: IdentityRecord::EnforcementPolicySet(policy),
                },
            ],
            stage: Default::default(),
            fragment: None,
        };
        assert!(command.carries_receive_task());
        assert!(command.carries_enforcement_policy());
        let mut entry = ReplicatedCommand::new(command.clone(), 1);
        assert_eq!(
            entry.cluster_version_latches().stamp(),
            CLUSTER_VERSION_RECEIVE_TASK,
            "#3597: unfenced, the stamp a previous release wrote"
        );
        entry.enable_enforcement_policy_fenced();
        let latches = entry.cluster_version_latches();
        assert_eq!(latches.stamp(), CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY_V2);
        assert_eq!(latches.legacy_stamp(), Some(CLUSTER_VERSION_RECEIVE_TASK));
        let json = serde_json::to_string(&entry).unwrap();
        let current = r#""cluster_version":17"#;
        assert!(json.contains(current), "{json}");
        for other in 1..=SUPPORTED_CLUSTER_VERSION {
            let forged = json.replace(current, &format!(r#""cluster_version":{other}"#));
            let decoded = serde_json::from_str::<ReplicatedCommand>(&forged);
            if other == 9 || other == 17 {
                let back = decoded.unwrap_or_else(|e| panic!("{forged}: {e}"));
                assert_eq!(back.command, command, "{forged}");
            } else {
                assert!(decoded.is_err(), "{forged}");
            }
        }
    }

    /// Boots a 3-voter p0 group over `transport` with a fan-out test ceiling
    /// of 3, broadcasts a signal to 8 waiting instances and returns the
    /// correlations the broadcast entry produced, each replica's pending
    /// continuation count, and whether the committed entry was marked.
    async fn broadcast_on_group(
        cluster: crate::raft_net::LocalCluster,
        transport: Arc<dyn RaftTransport>,
    ) -> (usize, Vec<usize>, bool) {
        let mut parts = Vec::new();
        let mut engines = Vec::new();
        for id in 0u64..3 {
            let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
            engine.with(|j| j.set_fanout_cap_ceiling_for_test(3)).await;
            let p = RaftPartition::bootstrap_member(
                id,
                0,
                engine.clone(),
                transport.clone(),
                None,
                false,
            )
            .await
            .expect("boot member");
            cluster.register(0, id, p.raft.clone());
            parts.push(p);
            engines.push(engine);
        }
        let mut members = BTreeMap::new();
        for id in 0u64..3 {
            members.insert(id, BasicNode::new(format!("local-{id}")));
        }
        parts[0].initialize(members).await.expect("form group");
        assert!(
            wait_until(3_000, || parts[0].raft.metrics().borrow().current_leader
                == Some(0))
            .await
        );
        let process = ProcessBuilder::new("await-signal")
            .start_event("s")
            .signal_intermediate_catch_event("await", "all-clear")
            .end_event("e")
            .connect("s", "await")
            .connect("await", "e")
            .build()
            .expect("valid process");
        parts[0]
            .propose(Command::DeployProcess(process), 1_000)
            .await
            .expect("deploy");
        for n in 0..8u64 {
            parts[0]
                .propose(Command::create_instance("await-signal"), 1_001 + n)
                .await
                .expect("create");
        }
        let events = parts[0]
            .propose(
                Command::BroadcastSignal {
                    signal_name: "all-clear".into(),
                    variables: BTreeMap::new(),
                    signal_key: None,
                },
                2_000,
            )
            .await
            .expect("broadcast");
        let correlated = events
            .iter()
            .filter(|e| matches!(e, Event::SignalCorrelated { .. }))
            .count();
        let idx = last_log_index(&parts[0]);
        for p in &parts {
            assert!(applied_at_least(p, idx).await, "every replica applies");
        }
        let mut pending = Vec::new();
        for e in &engines {
            pending.push(e.with(|j| j.engine().pending_fanout_keys().len()).await);
        }
        let marked = cluster_capability_gate(
            &parts[0].raft,
            transport.as_ref(),
            nano_falcon_protocol::cluster_join::FEATURE_FANOUT_BOUNDS,
        )
        .await;
        for p in &parts {
            p.raft.shutdown().await.ok();
        }
        (correlated, pending, marked)
    }

    /// #2578 previous-release decoder regression: a release supporting at
    /// most `CLUSTER_VERSION_STORED_VALUE_BOUNDS_V2` ignores the unknown
    /// `fanout_bounds` flag, so a marked entry must carry a cluster version
    /// past it, whatever other latch is set — the old decoder then refuses
    /// it on local log reload instead of replaying it unbounded.
    #[test]
    fn fanout_marked_entry_is_rejected_by_previous_release_decoder() {
        const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 = CLUSTER_VERSION_STORED_VALUE_BOUNDS_V2;
        let cluster_version = |json: &str| -> u32 {
            serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
                .as_u64()
                .unwrap_or(0) as u32
        };
        for mask in 0u8..16 {
            let mut entry = ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 1);
            entry.start_dispatch_ack = mask & 1 != 0;
            entry.stored_value_bounds = mask & 2 != 0;
            entry.start_admission_shed = mask & 4 != 0;
            if mask & 8 != 0 {
                entry.enable_stored_value_bounds_v2();
            }
            let unmarked = serde_json::to_string(&entry).unwrap();
            assert!(cluster_version(&unmarked) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION);
            entry.enable_fanout_bounds();
            let marked = serde_json::to_string(&entry).unwrap();
            assert!(
                cluster_version(&marked) > PREVIOUS_SUPPORTED_CLUSTER_VERSION,
                "{marked}"
            );
            assert!(entry.approx_bytes() >= marked.len() as u64, "{marked}");
            let back: ReplicatedCommand = serde_json::from_str(&marked).unwrap();
            assert!(back.fanout_bounds);
        }
    }

    /// #3278 (#3357 review): an entry marked `usage_assigned_at` round-trips,
    /// accounts for its bytes, and carries a cluster version the previous
    /// release (supporting at most `CLUSTER_VERSION_ADHOC_SCRIPT_TOOLS`)
    /// refuses on log reload, whatever other latches are set; unmarked, it
    /// keeps the previous release's shape.
    #[test]
    fn usage_assigned_at_marked_entry_is_rejected_by_previous_release_decoder() {
        const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 =
            CLUSTER_VERSION_DEPLOYMENT_REUSED_DEFINITION;
        let cluster_version = |json: &str| -> u32 {
            serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
                .as_u64()
                .unwrap_or(0) as u32
        };
        for mask in 0u8..8 {
            let mut entry = ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 1);
            if mask & 1 != 0 {
                entry.enable_adhoc_script_tools();
            }
            if mask & 2 != 0 {
                entry.enable_fanout_byte_bounds();
            }
            if mask & 4 != 0 {
                entry.enable_deployment_reused_definition();
            }
            let unmarked = serde_json::to_string(&entry).unwrap();
            assert!(!unmarked.contains("usage_assigned_at"), "{unmarked}");
            assert!(cluster_version(&unmarked) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION);
            entry.enable_usage_assigned_at();
            let marked = serde_json::to_string(&entry).unwrap();
            assert_eq!(cluster_version(&marked), CLUSTER_VERSION_USAGE_ASSIGNED_AT);
            assert!(entry.approx_bytes() >= marked.len() as u64, "{marked}");
            let back: ReplicatedCommand = serde_json::from_str(&marked).unwrap();
            assert!(back.usage_assigned_at);
        }
    }

    /// #2578: the fan-out latch's cluster version is single-sourced. It is
    /// the next version after every earlier latch (none shares it), it is
    /// the newest version this build supports, and the design doc quotes
    /// exactly this value, so the docs cannot drift from the wire.
    #[test]
    fn fanout_cluster_version_is_single_sourced() {
        let earlier = [
            CLUSTER_VERSION_BASE,
            CLUSTER_VERSION_START_DISPATCH_ACK,
            CLUSTER_VERSION_STORED_VALUE_BOUNDS,
            CLUSTER_VERSION_START_ADMISSION_SHED,
            CLUSTER_VERSION_STORED_VALUE_BOUNDS_V2,
        ];
        let newest_earlier = earlier.iter().copied().max().unwrap();
        assert_eq!(CLUSTER_VERSION_FANOUT_BOUNDS, newest_earlier + 1);
        assert_eq!(
            CLUSTER_VERSION_CALLER_ATTRIBUTION,
            CLUSTER_VERSION_FANOUT_BOUNDS + 1
        );
        assert_eq!(
            SUPPORTED_CLUSTER_VERSION,
            CLUSTER_VERSION_SCOPE_TEARDOWN_STAGES
        );
        assert_eq!(
            CLUSTER_VERSION_SCOPE_TEARDOWN_STAGES,
            CLUSTER_VERSION_CONFIG_DISTRIBUTION + 1
        );
        assert_eq!(
            CLUSTER_VERSION_CONFIG_DISTRIBUTION,
            CLUSTER_VERSION_BOUNDARY_CANCELING_LISTENERS + 1
        );
        assert_eq!(
            CLUSTER_VERSION_BOUNDARY_CANCELING_LISTENERS,
            CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY_V2 + 1
        );
        assert_eq!(
            CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY_V2,
            CLUSTER_VERSION_MESSAGE_CORRELATION_AUTHZ + 1
        );
        assert_eq!(
            CLUSTER_VERSION_MESSAGE_CORRELATION_AUTHZ,
            CLUSTER_VERSION_FANOUT_TEARDOWN_CONTINUATIONS + 1
        );
        assert_eq!(
            CLUSTER_VERSION_FANOUT_TEARDOWN_CONTINUATIONS,
            CLUSTER_VERSION_USAGE_ASSIGNED_AT + 1
        );
        assert_eq!(
            CLUSTER_VERSION_USAGE_ASSIGNED_AT,
            CLUSTER_VERSION_DEPLOYMENT_REUSED_DEFINITION + 1
        );
        assert_eq!(
            CLUSTER_VERSION_DEPLOYMENT_REUSED_DEFINITION,
            CLUSTER_VERSION_ADHOC_SCRIPT_TOOLS + 1
        );
        assert_eq!(
            CLUSTER_VERSION_ADHOC_SCRIPT_TOOLS,
            CLUSTER_VERSION_IDENTITY_REVISION + 1
        );
        assert_eq!(
            CLUSTER_VERSION_IDENTITY_REVISION,
            CLUSTER_VERSION_FANOUT_BYTE_BOUNDS + 1
        );
        assert_eq!(
            CLUSTER_VERSION_FANOUT_BYTE_BOUNDS,
            CLUSTER_VERSION_RECEIVE_TASK + 1
        );
        assert_eq!(
            CLUSTER_VERSION_RECEIVE_TASK,
            CLUSTER_VERSION_ADHOC_TOOL_BOUNDARIES + 1
        );
        assert_eq!(
            CLUSTER_VERSION_ADHOC_TOOL_BOUNDARIES,
            CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY + 1
        );
        assert_eq!(
            CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY,
            CLUSTER_VERSION_CALLER_ATTRIBUTION + 1
        );
        assert_eq!(
            ClusterVersionLatches {
                fanout_bounds: true,
                ..Default::default()
            }
            .stamp(),
            CLUSTER_VERSION_FANOUT_BOUNDS
        );
        let doc_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../../docs/command-fanout-bounding-design.md");
        let doc = std::fs::read_to_string(&doc_path).unwrap();
        let quoted = format!("`CLUSTER_VERSION_FANOUT_BOUNDS` ({CLUSTER_VERSION_FANOUT_BOUNDS})");
        assert!(
            doc.contains(&quoted),
            "{} must quote {quoted}",
            doc_path.display()
        );
    }

    /// #2803 previous-release decoder regression: a release supporting at
    /// most `CLUSTER_VERSION_FANOUT_BYTE_BOUNDS` drops identity revisions,
    /// so a stamped identity command or a revision-carrying install must be
    /// stamped `CLUSTER_VERSION_IDENTITY_REVISION` (the old decoder refuses it
    /// on log reload), its charge covers the stamp, and a stripped stamp is
    /// refused. An unstamped command keeps its previous shape.
    #[test]
    fn identity_revision_entry_is_rejected_by_previous_release_decoder() {
        use nanobpmn_engine_core::identity::{IdentityCommand, IdentityRecord};
        const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 = CLUSTER_VERSION_FANOUT_BYTE_BOUNDS;
        let cluster_version = |json: &str| -> u32 {
            serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
                .as_u64()
                .unwrap_or(0) as u32
        };
        let identity = |stamp_revisions| Command::Identity {
            command: IdentityCommand::Initialize(Default::default()),
            local_users_enabled: false,
            stamp_revisions,
        };
        let unstamped = serde_json::to_string(&ReplicatedCommand::new(identity(false), 1)).unwrap();
        assert!(cluster_version(&unstamped) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION);
        let install = |revision| Command::InstallDeployment {
            events: vec![nanobpmn_engine_core::Event::IdentityChanged {
                record: IdentityRecord::Initialized,
                revision,
            }],
            stage: nanobpmn_engine_core::InstallStage::Publish,
            fragment: None,
        };
        for (plain, command) in [(identity(false), identity(true)), (install(0), install(3))] {
            assert!(!plain.carries_identity_revision());
            assert!(command.carries_identity_revision());
            let plain = ReplicatedCommand::new(plain, 1);
            let plain_json = serde_json::to_string(&plain).unwrap();
            assert!(cluster_version(&plain_json) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION);
            let bare = ReplicatedCommand::new(command.clone(), 1);
            let json = serde_json::to_string(&bare).unwrap();
            assert_eq!(
                cluster_version(&json),
                CLUSTER_VERSION_IDENTITY_REVISION,
                "{json}"
            );
            assert!(cluster_version(&json) > PREVIOUS_SUPPORTED_CLUSTER_VERSION);
            let back: ReplicatedCommand = serde_json::from_str(&json).unwrap();
            assert_eq!(back.command, command);
            let forged = json.replace(
                &format!(r#","cluster_version":{CLUSTER_VERSION_IDENTITY_REVISION}"#),
                "",
            );
            assert_ne!(forged, json);
            // The charge covers the bytes the stamp adds to the entry.
            assert!(
                IDENTITY_REVISION_CLUSTER_VERSION_FIELD_BYTES >= (json.len() - forged.len()) as u64
            );
            assert!(
                bare.approx_bytes()
                    >= plain.approx_bytes() + IDENTITY_REVISION_CLUSTER_VERSION_FIELD_BYTES
            );
            assert!(
                serde_json::from_str::<ReplicatedCommand>(&forged).is_err(),
                "{forged}"
            );
        }
    }

    /// #3454 previous-release decoder regression: a release supporting at
    /// most `CLUSTER_VERSION_ADHOC_SCRIPT_TOOLS` ignores the unknown
    /// `synchronous_correlation` field and would authorize the entry as a
    /// publication, so a synchronous correlation must be stamped
    /// `CLUSTER_VERSION_MESSAGE_CORRELATION_AUTHZ` (the old decoder refuses
    /// it on log reload), its charge covers the stamp, and a stripped stamp
    /// is refused. A publication keeps its previous shape.
    #[test]
    fn synchronous_correlation_entry_is_rejected_by_previous_release_decoder() {
        const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 = CLUSTER_VERSION_ADHOC_SCRIPT_TOOLS;
        let cluster_version = |json: &str| -> u32 {
            serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
                .as_u64()
                .unwrap_or(0) as u32
        };
        let correlation = |synchronous_correlation| Command::CorrelateMessage {
            synchronous_correlation,
            message_name: "m".into(),
            correlation_key: "k".into(),
            variables: Default::default(),
            business_id: None,
            message_key: None,
            time_to_live: None,
            message_id: None,
            deadline: None,
        };
        let plain = ReplicatedCommand::new(correlation(false), 1);
        let plain_json = serde_json::to_string(&plain).unwrap();
        assert!(cluster_version(&plain_json) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION);
        let command = correlation(true);
        assert!(command.carries_synchronous_correlation());
        let bare = ReplicatedCommand::new(command.clone(), 1);
        let json = serde_json::to_string(&bare).unwrap();
        assert_eq!(
            cluster_version(&json),
            CLUSTER_VERSION_MESSAGE_CORRELATION_AUTHZ,
            "{json}"
        );
        assert!(cluster_version(&json) > PREVIOUS_SUPPORTED_CLUSTER_VERSION);
        let back: ReplicatedCommand = serde_json::from_str(&json).unwrap();
        assert_eq!(back.command, command);
        let forged = json.replace(
            &format!(r#","cluster_version":{CLUSTER_VERSION_MESSAGE_CORRELATION_AUTHZ}"#),
            "",
        );
        assert_ne!(forged, json);
        assert!(
            MESSAGE_CORRELATION_AUTHZ_CLUSTER_VERSION_FIELD_BYTES
                >= (json.len() - forged.len()) as u64
        );
        assert!(
            bare.approx_bytes()
                >= plain.approx_bytes() + MESSAGE_CORRELATION_AUTHZ_CLUSTER_VERSION_FIELD_BYTES
        );
        assert!(
            serde_json::from_str::<ReplicatedCommand>(&forged).is_err(),
            "{forged}"
        );
    }

    /// #3927 wire shape: the envelope bit and the id-bearing open stay
    /// within the cluster version a v0.27.0 (#3923) binary supports (the bit
    /// itself is kept off any peer lacking its capability by
    /// `required_features_for`); absent, the bit decodes as `false`, and the
    /// byte charge covers it.
    #[test]
    fn subscription_process_id_entries_stay_decodable_by_v0_27_0() {
        const V0_27_0_SUPPORTED_CLUSTER_VERSION: u32 = CLUSTER_VERSION_CONFIG_DISTRIBUTION;
        let cluster_version = |json: &str| -> u32 {
            serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
                .as_u64()
                .unwrap_or(0) as u32
        };
        let command = Command::OpenMessageSubscription {
            subscription_key: 10,
            instance_key: 11,
            element_instance_key: 12,
            element_id: "catch".into(),
            message_name: "m".into(),
            correlation_key: "k".into(),
            kind: nanobpmn_engine_core::MessageSubscriptionKind::IntermediateCatch,
            delivery_key: 0,
            start_message_key: None,
            process_id: Some("p".into()),
        };
        assert!(command.carries_subscription_process_id());
        let bearing = ReplicatedCommand::new(command.clone(), 1);
        let json = serde_json::to_string(&bearing).unwrap();
        assert!(
            cluster_version(&json) <= V0_27_0_SUPPORTED_CLUSTER_VERSION,
            "{json}"
        );
        assert!(!json.contains("subscription_process_id"), "{json}");
        let back: ReplicatedCommand = serde_json::from_str(&json).unwrap();
        assert_eq!(back.command, command);
        assert!(!back.subscription_process_id);

        let mut carried = ReplicatedCommand::new(Command::create_instance("p"), 1);
        let plain_json = serde_json::to_string(&carried).unwrap();
        let plain_bytes = carried.approx_bytes();
        carried.enable_subscription_process_id();
        let json = serde_json::to_string(&carried).unwrap();
        assert!(json.contains(r#""subscription_process_id":true"#), "{json}");
        assert!(
            cluster_version(&json) <= V0_27_0_SUPPORTED_CLUSTER_VERSION,
            "{json}"
        );
        let back: ReplicatedCommand = serde_json::from_str(&json).unwrap();
        assert!(back.subscription_process_id);
        assert!(carried.approx_bytes() - plain_bytes >= (json.len() - plain_json.len()) as u64);
    }

    /// #3606 previous-release decoder regression: a release supporting at
    /// most `CLUSTER_VERSION_BOUNDARY_CANCELING_LISTENERS` drops the unknown
    /// `revision` of a distributed copy (and cannot decode an
    /// acknowledgement), so an entry carrying a distribution must be stamped
    /// `CLUSTER_VERSION_CONFIG_DISTRIBUTION` (the old decoder refuses it on
    /// log reload instead of silently applying it unordered), its charge
    /// covers the stamp, and a stripped stamp is refused. Legacy shapes (an
    /// unrevisioned copy, an authoritative write) keep their previous stamp,
    /// so retained legacy logs still decode.
    #[test]
    fn config_distribution_entry_is_rejected_by_previous_release_decoder() {
        use nanobpmn_engine_core::DistributionTarget;
        const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 =
            CLUSTER_VERSION_BOUNDARY_CANCELING_LISTENERS;
        let cluster_version = |json: &str| -> u32 {
            serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
                .as_u64()
                .unwrap_or(0) as u32
        };
        let listener = nanobpmn_engine_core::GlobalTaskListener {
            id: "l".into(),
            job_type: "j".into(),
            event_types: Vec::new(),
            retries: 1,
            after_non_global: false,
            priority: 0,
            source: Default::default(),
        };
        let create_var = |distributed, revision| Command::CreateClusterVariable {
            tenant_id: None,
            name: "v".into(),
            value: nanobpmn_engine_core::Value::Null,
            kind: Default::default(),
            metadata: Default::default(),
            distributed,
            revision,
        };
        let delete_var = |distributed, revision| Command::DeleteClusterVariable {
            tenant_id: None,
            name: "v".into(),
            distributed,
            revision,
        };
        let create_listener = |distributed, revision| Command::CreateGlobalTaskListener {
            listener: listener.clone(),
            distributed,
            revision,
        };
        let delete_listener = |distributed, revision| Command::DeleteGlobalTaskListener {
            id: "l".into(),
            distributed,
            revision,
        };
        let ack = Command::AcknowledgeDistribution {
            target: DistributionTarget::GlobalTaskListener { id: "l".into() },
            revision: 3,
        };
        let families: [&dyn Fn(bool, u64) -> Command; 4] =
            [&create_var, &delete_var, &create_listener, &delete_listener];
        let mut carrying = vec![(None, ack)];
        for family in families {
            // Legacy shapes: an unrevisioned copy and an authoritative write.
            for legacy in [family(true, 0), family(false, 0)] {
                assert!(!legacy.carries_distribution_revision());
                let json = serde_json::to_string(&ReplicatedCommand::new(legacy, 1)).unwrap();
                assert!(
                    cluster_version(&json) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION,
                    "{json}"
                );
            }
            carrying.push((Some(family(true, 0)), family(true, 7)));
        }
        for (plain, command) in carrying {
            assert!(command.carries_distribution_revision());
            let bare = ReplicatedCommand::new(command.clone(), 1);
            let json = serde_json::to_string(&bare).unwrap();
            assert_eq!(
                cluster_version(&json),
                CLUSTER_VERSION_CONFIG_DISTRIBUTION,
                "{json}"
            );
            assert!(cluster_version(&json) > PREVIOUS_SUPPORTED_CLUSTER_VERSION);
            let back: ReplicatedCommand = serde_json::from_str(&json).unwrap();
            assert_eq!(back.command, command);
            let forged = json.replace(
                &format!(r#","cluster_version":{CLUSTER_VERSION_CONFIG_DISTRIBUTION}"#),
                "",
            );
            assert_ne!(forged, json);
            assert!(
                CONFIG_DISTRIBUTION_CLUSTER_VERSION_FIELD_BYTES
                    >= (json.len() - forged.len()) as u64
            );
            // The same copy without its revision is charged less the stamp.
            if let Some(plain) = plain {
                let plain = ReplicatedCommand::new(plain, 1);
                assert!(
                    bare.approx_bytes()
                        >= plain.approx_bytes() + CONFIG_DISTRIBUTION_CLUSTER_VERSION_FIELD_BYTES
                );
            }
            assert!(
                serde_json::from_str::<ReplicatedCommand>(&forged).is_err(),
                "{forged}"
            );
        }
    }

    /// #632 previous-release decoder regression: a release supporting at most
    /// `CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY` ignores the unknown
    /// `adhoc_tool_boundaries` flag, so a marked entry must carry
    /// `CLUSTER_VERSION_ADHOC_TOOL_BOUNDARIES` whatever other latch, caller or
    /// policy is set — the old decoder then refuses it on log reload instead
    /// of replaying it with the previous routing. An unmarked entry keeps its
    /// previous stamp (and so its byte-identical shape), and a stripped stamp
    /// is refused.
    #[test]
    fn adhoc_tool_boundaries_entry_is_rejected_by_previous_release_decoder() {
        use nanobpmn_engine_core::identity::{IdentityCommand, authz::AuthorizationPolicy};
        const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 = CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY;
        let cluster_version = |json: &str| -> u32 {
            serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
                .as_u64()
                .unwrap_or(0) as u32
        };
        let commands = [
            Command::TriggerTimers { now: 1 },
            Command::Identity {
                command: IdentityCommand::SetEnforcementPolicy(AuthorizationPolicy {
                    authorizations_enabled: true,
                    multi_tenancy_checks_enabled: false,
                }),
                local_users_enabled: false,
                stamp_revisions: false,
            },
        ];
        for command in commands {
            for mask in 0u8..64 {
                let mut entry = ReplicatedCommand::new(command.clone(), 1);
                // #3597: the fully upgraded batcher stamps the policy too.
                entry.enable_enforcement_policy_fenced();
                entry.start_dispatch_ack = mask & 1 != 0;
                entry.stored_value_bounds = mask & 2 != 0;
                entry.start_admission_shed = mask & 4 != 0;
                if mask & 8 != 0 {
                    entry.enable_stored_value_bounds_v2();
                }
                if mask & 16 != 0 {
                    entry.enable_fanout_bounds();
                }
                if mask & 32 != 0 {
                    entry.caller =
                        Some(nanobpmn_engine_core::CallerClaims::user("oidc:corp:alice"));
                }
                let unmarked = serde_json::to_string(&entry).unwrap();
                assert!(!unmarked.contains("adhoc_tool_boundaries"), "{unmarked}");
                // #3455: the policy outranks every latch, marked or not.
                let policy = entry.command.carries_enforcement_policy();
                let marked_version = if policy {
                    CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY_V2
                } else {
                    CLUSTER_VERSION_ADHOC_TOOL_BOUNDARIES
                };
                assert!(
                    policy || cluster_version(&unmarked) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION,
                    "{unmarked}"
                );
                let back: ReplicatedCommand = serde_json::from_str(&unmarked).unwrap();
                assert!(!back.adhoc_tool_boundaries);
                let unmarked_bytes = entry.approx_bytes();
                entry.enable_adhoc_tool_boundaries();
                let marked = serde_json::to_string(&entry).unwrap();
                assert!(
                    marked.contains(r#""adhoc_tool_boundaries":true"#),
                    "{marked}"
                );
                assert_eq!(cluster_version(&marked), marked_version, "{marked}");
                assert!(cluster_version(&marked) > PREVIOUS_SUPPORTED_CLUSTER_VERSION);
                // The mark's charge covers the bytes it adds to the entry.
                assert!(
                    entry.approx_bytes() - unmarked_bytes
                        >= (marked.len() as u64).saturating_sub(unmarked.len() as u64),
                    "{marked}"
                );
                let back: ReplicatedCommand = serde_json::from_str(&marked).unwrap();
                assert!(back.adhoc_tool_boundaries);
                assert_eq!(back.command, entry.command);
                let forged = marked.replace(&format!(r#","cluster_version":{marked_version}"#), "");
                assert!(
                    serde_json::from_str::<ReplicatedCommand>(&forged).is_err(),
                    "{forged}"
                );
            }
        }
    }

    /// #2584 previous-release decoder regression: a release supporting at
    /// most `CLUSTER_VERSION_RECEIVE_TASK` ignores the unknown
    /// `fanout_byte_bounds` flag, so a marked entry must carry
    /// `CLUSTER_VERSION_FANOUT_BYTE_BOUNDS` whatever other latch or caller is
    /// set; an unmarked entry keeps its previous stamp and shape, a stripped
    /// stamp is refused, and the mark selects the engine byte budget.
    #[test]
    fn fanout_byte_bounds_entry_is_rejected_by_previous_release_decoder() {
        const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 = CLUSTER_VERSION_RECEIVE_TASK;
        let cluster_version = |json: &str| -> u32 {
            serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
                .as_u64()
                .unwrap_or(0) as u32
        };
        for mask in 0u8..64 {
            let mut entry = ReplicatedCommand::new(
                Command::BroadcastSignal {
                    signal_name: "s".into(),
                    variables: Default::default(),
                    signal_key: None,
                },
                1,
            );
            entry.start_dispatch_ack = mask & 1 != 0;
            entry.stored_value_bounds = mask & 2 != 0;
            entry.start_admission_shed = mask & 4 != 0;
            if mask & 8 != 0 {
                entry.enable_fanout_bounds();
            }
            if mask & 16 != 0 {
                entry.enable_adhoc_tool_boundaries();
            }
            if mask & 32 != 0 {
                entry.caller = Some(nanobpmn_engine_core::CallerClaims::user("oidc:corp:alice"));
            }
            let unmarked = serde_json::to_string(&entry).unwrap();
            assert!(!unmarked.contains("fanout_byte_bounds"), "{unmarked}");
            assert!(
                cluster_version(&unmarked) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION,
                "{unmarked}"
            );
            let back: ReplicatedCommand = serde_json::from_str(&unmarked).unwrap();
            assert!(!back.fanout_byte_bounds);
            assert_eq!(
                back.fanout_byte_budget(),
                nanobpmn_engine_core::LEGACY_FANOUT_BYTE_BUDGET
            );
            let unmarked_bytes = entry.approx_bytes();
            entry.enable_fanout_byte_bounds();
            let marked = serde_json::to_string(&entry).unwrap();
            assert!(marked.contains(r#""fanout_byte_bounds":true"#), "{marked}");
            assert_eq!(
                cluster_version(&marked),
                CLUSTER_VERSION_FANOUT_BYTE_BOUNDS,
                "{marked}"
            );
            assert!(cluster_version(&marked) > PREVIOUS_SUPPORTED_CLUSTER_VERSION);
            assert!(
                entry.approx_bytes() - unmarked_bytes >= (marked.len() - unmarked.len()) as u64,
                "{marked}"
            );
            let back: ReplicatedCommand = serde_json::from_str(&marked).unwrap();
            assert!(back.fanout_byte_bounds);
            assert_eq!(
                back.fanout_byte_budget(),
                nanobpmn_engine_core::MAX_FANOUT_EMITTED_BYTES_PER_COMMAND
            );
            let forged = marked.replace(
                &format!(r#","cluster_version":{CLUSTER_VERSION_FANOUT_BYTE_BOUNDS}"#),
                "",
            );
            assert!(
                serde_json::from_str::<ReplicatedCommand>(&forged).is_err(),
                "{forged}"
            );
        }
    }

    /// #2906 previous-release decoder regression: a release supporting at most
    /// `CLUSTER_VERSION_FANOUT_BYTE_BOUNDS` ignores the unknown
    /// `adhoc_script_tools` flag (and would route a tool's job result to the
    /// container's flow scope), so a marked entry must carry
    /// `CLUSTER_VERSION_ADHOC_SCRIPT_TOOLS` whatever other latch is set. An
    /// unmarked entry keeps its previous stamp and shape, the mark's charge
    /// covers its bytes, and a stripped stamp is refused.
    #[test]
    fn adhoc_script_tools_entry_is_rejected_by_previous_release_decoder() {
        const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 = CLUSTER_VERSION_FANOUT_BYTE_BOUNDS;
        let cluster_version = |json: &str| -> u32 {
            serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
                .as_u64()
                .unwrap_or(0) as u32
        };
        for mask in 0u8..16 {
            let mut entry = ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 1);
            entry.start_dispatch_ack = mask & 1 != 0;
            entry.stored_value_bounds = mask & 2 != 0;
            if mask & 4 != 0 {
                entry.enable_fanout_bounds();
            }
            if mask & 8 != 0 {
                entry.enable_adhoc_tool_boundaries();
            }
            let unmarked = serde_json::to_string(&entry).unwrap();
            assert!(!unmarked.contains("adhoc_script_tools"), "{unmarked}");
            assert!(cluster_version(&unmarked) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION);
            let back: ReplicatedCommand = serde_json::from_str(&unmarked).unwrap();
            assert!(!back.adhoc_script_tools);
            let unmarked_bytes = entry.approx_bytes();
            entry.enable_adhoc_script_tools();
            let marked = serde_json::to_string(&entry).unwrap();
            assert!(marked.contains(r#""adhoc_script_tools":true"#), "{marked}");
            assert_eq!(
                cluster_version(&marked),
                CLUSTER_VERSION_ADHOC_SCRIPT_TOOLS,
                "{marked}"
            );
            assert!(
                entry.approx_bytes() - unmarked_bytes >= (marked.len() - unmarked.len()) as u64,
                "{marked}"
            );
            let back: ReplicatedCommand = serde_json::from_str(&marked).unwrap();
            assert!(back.adhoc_script_tools);
            let forged = marked.replace(
                &format!(r#","cluster_version":{CLUSTER_VERSION_ADHOC_SCRIPT_TOOLS}"#),
                "",
            );
            assert!(
                serde_json::from_str::<ReplicatedCommand>(&forged).is_err(),
                "{forged}"
            );
        }
    }

    /// #3080 previous-release decoder regression: a release supporting at most
    /// `CLUSTER_VERSION_ADHOC_SCRIPT_TOOLS` ignores the unknown
    /// `deployment_reused_definition` flag (and would journal an identical
    /// redeployment's `DeploymentCreated` without the reused definition), so
    /// a marked entry must carry `CLUSTER_VERSION_DEPLOYMENT_REUSED_DEFINITION`
    /// whatever other latch is set. An unmarked entry keeps its previous
    /// stamp and shape, the mark's charge covers its bytes, and a stripped
    /// stamp is refused.
    #[test]
    fn deployment_reused_definition_entry_is_rejected_by_previous_release_decoder() {
        const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 = CLUSTER_VERSION_ADHOC_SCRIPT_TOOLS;
        let cluster_version = |json: &str| -> u32 {
            serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
                .as_u64()
                .unwrap_or(0) as u32
        };
        for mask in 0u8..32 {
            let mut entry = ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 1);
            entry.start_dispatch_ack = mask & 1 != 0;
            entry.stored_value_bounds = mask & 2 != 0;
            if mask & 4 != 0 {
                entry.enable_fanout_bounds();
            }
            if mask & 8 != 0 {
                entry.enable_adhoc_tool_boundaries();
            }
            if mask & 16 != 0 {
                entry.enable_adhoc_script_tools();
            }
            let unmarked = serde_json::to_string(&entry).unwrap();
            assert!(
                !unmarked.contains("deployment_reused_definition"),
                "{unmarked}"
            );
            assert!(cluster_version(&unmarked) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION);
            let back: ReplicatedCommand = serde_json::from_str(&unmarked).unwrap();
            assert!(!back.deployment_reused_definition);
            let unmarked_bytes = entry.approx_bytes();
            entry.enable_deployment_reused_definition();
            let marked = serde_json::to_string(&entry).unwrap();
            assert!(
                marked.contains(r#""deployment_reused_definition":true"#),
                "{marked}"
            );
            assert_eq!(
                cluster_version(&marked),
                CLUSTER_VERSION_DEPLOYMENT_REUSED_DEFINITION,
                "{marked}"
            );
            assert!(cluster_version(&marked) > PREVIOUS_SUPPORTED_CLUSTER_VERSION);
            assert!(
                entry.approx_bytes() - unmarked_bytes >= (marked.len() - unmarked.len()) as u64,
                "{marked}"
            );
            let back: ReplicatedCommand = serde_json::from_str(&marked).unwrap();
            assert!(back.deployment_reused_definition);
            let forged = marked.replace(
                &format!(r#","cluster_version":{CLUSTER_VERSION_DEPLOYMENT_REUSED_DEFINITION}"#),
                "",
            );
            assert!(
                serde_json::from_str::<ReplicatedCommand>(&forged).is_err(),
                "{forged}"
            );
        }
    }

    /// #3733 previous-release decoder regression: a release supporting at most
    /// `CLUSTER_VERSION_BOUNDARY_CANCELING_LISTENERS` ignores the unknown
    /// `config_distribution` flag (and would journal a configuration write
    /// without its revision and pending distribution), so a marked entry
    /// carries `CLUSTER_VERSION_CONFIG_DISTRIBUTION`. Only configuration
    /// commands are marked; an unmarked one keeps its previous stamp and
    /// shape, the mark's charge covers its bytes, and a stripped stamp is
    /// refused.
    #[test]
    fn config_distribution_marked_entry_is_rejected_by_previous_release_decoder() {
        const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 =
            CLUSTER_VERSION_BOUNDARY_CANCELING_LISTENERS;
        let cluster_version = |json: &str| -> u32 {
            serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
                .as_u64()
                .unwrap_or(0) as u32
        };
        let commands = [
            Command::CreateClusterVariable {
                tenant_id: None,
                name: "x".into(),
                value: nanobpmn_engine_core::Value::Int(1),
                kind: Default::default(),
                metadata: Default::default(),
                distributed: false,
                revision: 0,
            },
            Command::UpdateClusterVariable {
                tenant_id: None,
                name: "x".into(),
                value: nanobpmn_engine_core::Value::Int(2),
                metadata: Default::default(),
            },
            Command::DeleteClusterVariable {
                tenant_id: None,
                name: "x".into(),
                distributed: false,
                revision: 0,
            },
            Command::DeleteGlobalTaskListener {
                id: "l".into(),
                distributed: false,
                revision: 0,
            },
        ];
        for command in commands {
            let mut entry = ReplicatedCommand::new(command, 1);
            let unmarked = serde_json::to_string(&entry).unwrap();
            assert!(!unmarked.contains("config_distribution"), "{unmarked}");
            assert!(cluster_version(&unmarked) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION);
            let back: ReplicatedCommand = serde_json::from_str(&unmarked).unwrap();
            assert!(!back.config_distribution);
            let unmarked_bytes = entry.approx_bytes();
            entry.enable_config_distribution();
            let marked = serde_json::to_string(&entry).unwrap();
            assert!(marked.contains(r#""config_distribution":true"#), "{marked}");
            assert_eq!(
                cluster_version(&marked),
                CLUSTER_VERSION_CONFIG_DISTRIBUTION,
                "{marked}"
            );
            assert!(
                entry.approx_bytes() - unmarked_bytes >= (marked.len() - unmarked.len()) as u64,
                "{marked}"
            );
            let back: ReplicatedCommand = serde_json::from_str(&marked).unwrap();
            assert!(back.config_distribution);
            let forged = marked.replace(
                &format!(r#","cluster_version":{CLUSTER_VERSION_CONFIG_DISTRIBUTION}"#),
                "",
            );
            assert!(
                serde_json::from_str::<ReplicatedCommand>(&forged).is_err(),
                "{forged}"
            );
        }
        // A non-configuration command is never marked, so its stamp is
        // unchanged.
        let mut other = ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 1);
        other.enable_config_distribution();
        assert!(!other.config_distribution);
    }

    /// #3733 review: every configuration lifecycle command is marked once the
    /// cluster supports the ordered semantics (a revision-0 copy included, so
    /// it cannot bypass the stale-copy check); a command carrying a
    /// distribution revision applies ordered even unmarked; and an unmarked
    /// authoritative write is refused pre-log (retryably) instead of
    /// committing a write nothing distributes. Copies are never refused.
    #[test]
    fn config_distribution_mark_eligibility_and_unmarked_authoritative_refusal() {
        let cv_create = |distributed: bool, revision: u64| Command::CreateClusterVariable {
            tenant_id: None,
            name: "x".into(),
            value: nanobpmn_engine_core::Value::Int(1),
            kind: Default::default(),
            metadata: Default::default(),
            distributed,
            revision,
        };
        let cv_delete = |distributed: bool, revision: u64| Command::DeleteClusterVariable {
            tenant_id: None,
            name: "x".into(),
            distributed,
            revision,
        };
        let gtl_delete = |distributed: bool, revision: u64| Command::DeleteGlobalTaskListener {
            id: "l".into(),
            distributed,
            revision,
        };
        // Revision-0 copies are now eligible for the mark.
        for command in [cv_create(true, 0), cv_delete(true, 0), gtl_delete(true, 0)] {
            let mut entry = ReplicatedCommand::new(command, 1);
            entry.enable_config_distribution();
            assert!(entry.config_distribution, "{:?}", entry.command);
            // A copy is never refused pre-log, marked or not.
            entry.config_distribution = false;
            assert!(pre_log_rejection(&entry).is_none(), "{:?}", entry.command);
        }
        // A revisioned copy applies ordered even unmarked; a revision-0 one
        // follows the mark.
        for command in [cv_create(true, 3), cv_delete(true, 3), gtl_delete(true, 3)] {
            assert!(config_distribution_semantics(&command, false));
        }
        assert!(!config_distribution_semantics(&cv_create(true, 0), false));
        assert!(config_distribution_semantics(&cv_create(true, 0), true));
        // Unmarked authoritative writes are refused with a retryable 503;
        // marked ones propose.
        let authoritative = [
            cv_create(false, 0),
            cv_delete(false, 0),
            gtl_delete(false, 0),
            Command::UpdateClusterVariable {
                tenant_id: None,
                name: "x".into(),
                value: nanobpmn_engine_core::Value::Int(2),
                metadata: Default::default(),
            },
        ];
        for command in authoritative {
            let mut entry = ReplicatedCommand::new(command, 1);
            let rejected = pre_log_rejection(&entry).expect("refused pre-log");
            assert_eq!(rejected.error.as_ref().map(|e| e.0), Some(503));
            assert!(rejected.events.is_empty());
            entry.enable_config_distribution();
            assert!(pre_log_rejection(&entry).is_none(), "{:?}", entry.command);
        }
    }

    /// #3558 previous-release decoder regression: a release supporting at most
    /// `CLUSTER_VERSION_USAGE_ASSIGNED_AT` ignores the unknown
    /// `fanout_teardown_continuations` flag (and would tear a signal
    /// recipient's descendants down inline), so a marked entry must carry
    /// `CLUSTER_VERSION_FANOUT_TEARDOWN_CONTINUATIONS` whatever other latch is
    /// set, and that release's decoder refuses it. An unmarked entry keeps
    /// its previous stamp and shape (and applies as before), the mark's
    /// charge covers its bytes, and a stripped stamp is refused.
    #[test]
    fn fanout_teardown_continuations_entry_is_rejected_by_previous_release_decoder() {
        const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 = CLUSTER_VERSION_USAGE_ASSIGNED_AT;
        let cluster_version = |json: &str| -> u32 {
            serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
                .as_u64()
                .unwrap_or(0) as u32
        };
        for mask in 0u8..32 {
            let mut entry = ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 1);
            entry.start_dispatch_ack = mask & 1 != 0;
            entry.stored_value_bounds = mask & 2 != 0;
            if mask & 4 != 0 {
                entry.enable_fanout_bounds();
            }
            if mask & 8 != 0 {
                entry.enable_fanout_byte_bounds();
            }
            if mask & 16 != 0 {
                entry.enable_adhoc_script_tools();
            }
            let unmarked = serde_json::to_string(&entry).unwrap();
            assert!(
                !unmarked.contains("fanout_teardown_continuations"),
                "{unmarked}"
            );
            assert!(cluster_version(&unmarked) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION);
            let back: ReplicatedCommand = serde_json::from_str(&unmarked).unwrap();
            assert!(!back.fanout_teardown_continuations);
            let unmarked_bytes = entry.approx_bytes();
            entry.enable_fanout_teardown_continuations();
            let marked = serde_json::to_string(&entry).unwrap();
            assert!(
                marked.contains(r#""fanout_teardown_continuations":true"#),
                "{marked}"
            );
            assert_eq!(
                cluster_version(&marked),
                CLUSTER_VERSION_FANOUT_TEARDOWN_CONTINUATIONS,
                "{marked}"
            );
            assert!(cluster_version(&marked) > PREVIOUS_SUPPORTED_CLUSTER_VERSION);
            assert!(
                entry.approx_bytes() - unmarked_bytes >= (marked.len() - unmarked.len()) as u64,
                "{marked}"
            );
            let back: ReplicatedCommand = serde_json::from_str(&marked).unwrap();
            assert!(back.fanout_teardown_continuations);
            let forged = marked.replace(
                &format!(r#","cluster_version":{CLUSTER_VERSION_FANOUT_TEARDOWN_CONTINUATIONS}"#),
                "",
            );
            assert!(
                serde_json::from_str::<ReplicatedCommand>(&forged).is_err(),
                "{forged}"
            );
        }
    }

    /// #3464 previous-release decoder regression: a release supporting at most
    /// `CLUSTER_VERSION_FANOUT_TEARDOWN_CONTINUATIONS` ignores the unknown
    /// `boundary_canceling_listeners` flag (and would interrupt a timer
    /// boundary synchronously on log reload after a rollback), so a marked
    /// entry must carry `CLUSTER_VERSION_BOUNDARY_CANCELING_LISTENERS`
    /// whatever other latch is set. An unmarked entry keeps its previous
    /// stamp and shape, the mark's charge covers its bytes, and a stripped
    /// stamp is refused.
    #[test]
    fn boundary_canceling_listeners_entry_is_rejected_by_previous_release_decoder() {
        const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 =
            CLUSTER_VERSION_FANOUT_TEARDOWN_CONTINUATIONS;
        let cluster_version = |json: &str| -> u32 {
            serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
                .as_u64()
                .unwrap_or(0) as u32
        };
        for mask in 0u8..128 {
            let mut entry = ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 1);
            entry.start_dispatch_ack = mask & 1 != 0;
            entry.stored_value_bounds = mask & 2 != 0;
            if mask & 4 != 0 {
                entry.enable_fanout_bounds();
            }
            if mask & 8 != 0 {
                entry.enable_adhoc_tool_boundaries();
            }
            if mask & 16 != 0 {
                entry.enable_adhoc_script_tools();
            }
            if mask & 32 != 0 {
                entry.enable_deployment_reused_definition();
            }
            if mask & 64 != 0 {
                entry.enable_fanout_teardown_continuations();
            }
            let unmarked = serde_json::to_string(&entry).unwrap();
            assert!(
                !unmarked.contains("boundary_canceling_listeners"),
                "{unmarked}"
            );
            assert!(cluster_version(&unmarked) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION);
            let back: ReplicatedCommand = serde_json::from_str(&unmarked).unwrap();
            assert!(!back.boundary_canceling_listeners);
            let unmarked_bytes = entry.approx_bytes();
            entry.enable_boundary_canceling_listeners();
            let marked = serde_json::to_string(&entry).unwrap();
            assert!(
                marked.contains(r#""boundary_canceling_listeners":true"#),
                "{marked}"
            );
            assert_eq!(
                cluster_version(&marked),
                CLUSTER_VERSION_BOUNDARY_CANCELING_LISTENERS,
                "{marked}"
            );
            assert!(cluster_version(&marked) > PREVIOUS_SUPPORTED_CLUSTER_VERSION);
            assert!(
                entry.approx_bytes() - unmarked_bytes >= (marked.len() - unmarked.len()) as u64,
                "{marked}"
            );
            let back: ReplicatedCommand = serde_json::from_str(&marked).unwrap();
            assert!(back.boundary_canceling_listeners);
            let forged = marked.replace(
                &format!(r#","cluster_version":{CLUSTER_VERSION_BOUNDARY_CANCELING_LISTENERS}"#),
                "",
            );
            assert!(
                serde_json::from_str::<ReplicatedCommand>(&forged).is_err(),
                "{forged}"
            );
        }
    }

    /// #2906: an entry carrying a script-task ad-hoc tool definition that the
    /// leader could NOT mark `adhoc_script_tools` (a member predates it) is
    /// refused before it is logged, since that member cannot decode it; a
    /// marked one, or an unmarked one without a script tool, is proposed.
    #[test]
    fn unmarked_script_tool_deploy_is_refused_pre_log() {
        let xml = r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                          xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
          <bpmn:process id="agentic">
            <bpmn:startEvent id="s" />
            <bpmn:adHocSubProcess id="agent">
              <bpmn:scriptTask id="tool">
                <bpmn:extensionElements>
                  <zeebe:script expression="=1" resultVariable="r" />
                </bpmn:extensionElements>
              </bpmn:scriptTask>
            </bpmn:adHocSubProcess>
            <bpmn:endEvent id="e" />
            <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="agent" />
            <bpmn:sequenceFlow id="f2" sourceRef="agent" targetRef="e" />
          </bpmn:process>
        </bpmn:definitions>"#;
        let def = nanobpmn_engine_core::bpmn::parse_bpmn(xml)
            .unwrap()
            .remove(0);
        assert!(def.has_adhoc_script_tools());
        let mut unmarked = ReplicatedCommand::new(Command::DeployProcess(def), 1);
        let rejected = pre_log_rejection(&unmarked).expect("refused pre-log");
        assert!(
            format!("{rejected:?}").contains("adhoc-script-tools-v1"),
            "{rejected:?}"
        );
        unmarked.enable_adhoc_script_tools();
        assert!(pre_log_rejection(&unmarked).is_none());
        let plain = ReplicatedCommand::new(Command::TriggerTimers { now: 1 }, 1);
        assert!(pre_log_rejection(&plain).is_none());
    }

    /// #2751 review: a decoder without the `ReceiveTask` variant refuses a
    /// receive-task entry. The previous release decodes the command first, so
    /// it fails closed with the unknown-variant error (simulated by renaming
    /// the variant this build knows); this build checks the version first, so
    /// a future variant past its supported version gets the cluster-version
    /// diagnostic rather than an unknown-variant error.
    #[test]
    fn receive_task_entry_fails_closed_on_a_decoder_without_the_variant() {
        let model = nanobpmn_engine_core::bpmn::parse_bpmn(
            r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
            <bpmn:message id="M" name="go"><bpmn:extensionElements><zeebe:subscription correlationKey="=k" /></bpmn:extensionElements></bpmn:message>
            <bpmn:process id="p"><bpmn:startEvent id="s" /><bpmn:receiveTask id="r" messageRef="M" />
            <bpmn:sequenceFlow id="f" sourceRef="s" targetRef="r" /></bpmn:process></bpmn:definitions>"#,
        )
        .unwrap()
        .remove(0);
        let entry = ReplicatedCommand::new(Command::DeployProcess(model), 1);
        let json = serde_json::to_string(&entry).unwrap();
        assert!(json.contains(r#""ReceiveTask""#), "{json}");
        let unknown = json.replace(r#""ReceiveTask""#, r#""FutureTask""#);
        let err = serde_json::from_str::<ReplicatedCommand>(&unknown)
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default();
        assert!(err.contains("FutureTask"), "{err}");
        let future_version = SUPPORTED_CLUSTER_VERSION + 1;
        let future = unknown.replace(
            &format!(r#""cluster_version":{CLUSTER_VERSION_RECEIVE_TASK}"#),
            &format!(r#""cluster_version":{future_version}"#),
        );
        assert_ne!(future, unknown);
        let err = serde_json::from_str::<ReplicatedCommand>(&future)
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default();
        assert!(
            err.contains(&format!("committed cluster version {future_version}"))
                && err.contains("downgrading is not supported"),
            "{err}"
        );
    }

    /// #2751 previous-release decoder regression: an entry carrying a
    /// receive-task definition (a deploy command, or an install whose records
    /// hold one, staged ones included) is stamped
    /// `CLUSTER_VERSION_RECEIVE_TASK` whatever other latch or mark is set, so
    /// a release supporting at most `CLUSTER_VERSION_ADHOC_TOOL_BOUNDARIES`
    /// refuses it on log reload (fail closed; see
    /// `receive_task_entry_fails_closed_on_a_decoder_without_the_variant`
    /// for the actual rejection). An entry
    /// without one keeps its previous stamp, a stripped stamp is refused,
    /// and the entry's size charge covers the stamp it adds.
    #[test]
    fn receive_task_entry_is_rejected_by_previous_release_decoder() {
        use nanobpmn_engine_core::{Event, InstallStage};
        const PREVIOUS_SUPPORTED_CLUSTER_VERSION: u32 = CLUSTER_VERSION_ADHOC_TOOL_BOUNDARIES;
        let cluster_version = |json: &str| -> u32 {
            serde_json::from_str::<serde_json::Value>(json).unwrap()["cluster_version"]
                .as_u64()
                .unwrap_or(0) as u32
        };
        let model = |message_ref: &str| {
            nanobpmn_engine_core::bpmn::parse_bpmn(&format!(
                r#"<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0">
                <bpmn:message id="M" name="go"><bpmn:extensionElements><zeebe:subscription correlationKey="=k" /></bpmn:extensionElements></bpmn:message>
                <bpmn:process id="p"><bpmn:startEvent id="s" /><bpmn:receiveTask id="r" {message_ref}/>
                <bpmn:sequenceFlow id="f" sourceRef="s" targetRef="r" /></bpmn:process></bpmn:definitions>"#
            ))
            .unwrap()
            .remove(0)
        };
        let waiting = model(r#"messageRef="M" "#);
        let inert = model("");
        let deployed = |process| Event::ProcessDeployed {
            deployment_key: 1,
            process_definition_key: 2,
            version: 1,
            process,
        };
        let install = |events| Command::InstallDeployment {
            events,
            stage: InstallStage::Publish,
            fragment: None,
        };
        let staged = |record| Event::DeploymentInstallStaged {
            records: vec![record],
            unit: 1,
            seq: 0,
            marked: false,
        };
        let commands = [
            (Command::DeployProcess(waiting.clone()), true),
            (Command::DeployProcess(inert.clone()), false),
            (
                Command::DeployResources(vec![inert.clone(), waiting.clone()]),
                true,
            ),
            (
                Command::DeployBundle(nanobpmn_engine_core::DeploymentBundle {
                    processes: vec![waiting.clone()],
                    ..Default::default()
                }),
                true,
            ),
            (install(vec![deployed(waiting.clone())]), true),
            (install(vec![deployed(inert.clone())]), false),
            (install(vec![staged(deployed(waiting.clone()))]), true),
        ];
        for (command, carries) in commands {
            assert_eq!(command.carries_receive_task(), carries, "{command:?}");
            for mask in 0u8..4 {
                let mut entry = ReplicatedCommand::new(command.clone(), 1);
                if mask & 1 != 0 {
                    entry.enable_adhoc_tool_boundaries();
                }
                if mask & 2 != 0 {
                    entry.caller =
                        Some(nanobpmn_engine_core::CallerClaims::user("oidc:corp:alice"));
                }
                let json = serde_json::to_string(&entry).unwrap();
                let back: ReplicatedCommand = serde_json::from_str(&json).unwrap();
                assert_eq!(back.command, entry.command);
                if !carries {
                    assert!(
                        cluster_version(&json) <= PREVIOUS_SUPPORTED_CLUSTER_VERSION,
                        "{json}"
                    );
                    continue;
                }
                assert_eq!(
                    cluster_version(&json),
                    CLUSTER_VERSION_RECEIVE_TASK,
                    "{json}"
                );
                assert!(cluster_version(&json) > PREVIOUS_SUPPORTED_CLUSTER_VERSION);
                // The envelope's charge (beyond the command's own estimate)
                // grows by at least the bytes the stamp adds over the same
                // envelope around a command without a receive task.
                let mut bare = entry.clone();
                bare.command = Command::TriggerTimers { now: 1 };
                let len = |c: &Command| serde_json::to_vec(c).unwrap().len() as i64;
                let envelope_json = |e: &ReplicatedCommand| {
                    serde_json::to_string(e).unwrap().len() as i64 - len(&e.command)
                };
                let envelope_charge = |e: &ReplicatedCommand| {
                    e.approx_bytes() as i64 - e.command.approx_bytes() as i64
                };
                assert!(
                    envelope_charge(&entry) - envelope_charge(&bare)
                        >= envelope_json(&entry) - envelope_json(&bare),
                    "{json}"
                );
                let forged = json.replace(
                    &format!(r#","cluster_version":{CLUSTER_VERSION_RECEIVE_TASK}"#),
                    "",
                );
                assert!(
                    serde_json::from_str::<ReplicatedCommand>(&forged).is_err(),
                    "{forged}"
                );
            }
        }
    }

    /// #2578 wire shape: the fan-out mark is additive (absent decodes as
    /// unbounded, the previous release's behaviour), stamps the cluster
    /// version a previous release refuses, and selects the engine cap.
    #[test]
    fn fanout_bounds_mark_wire_shape() {
        let plain = ReplicatedCommand::new(Command::ResolveIncident { incident_key: 7 }, 1);
        let plain_json = serde_json::to_string(&plain).unwrap();
        assert!(!plain_json.contains("fanout_bounds"), "{plain_json}");
        let back: ReplicatedCommand = serde_json::from_str(&plain_json).unwrap();
        assert!(!back.fanout_bounds);
        assert_eq!(back.fanout_cap(), usize::MAX);
        let mut marked = plain.clone();
        marked.enable_fanout_bounds();
        let marked_json = serde_json::to_string(&marked).unwrap();
        assert!(
            marked_json.contains(r#""fanout_bounds":true"#),
            "{marked_json}"
        );
        assert!(
            marked_json.contains(&format!(
                r#""cluster_version":{CLUSTER_VERSION_FANOUT_BOUNDS}"#
            )),
            "{marked_json}"
        );
        assert!(marked.approx_bytes() >= marked_json.len() as u64);
        let back: ReplicatedCommand = serde_json::from_str(&marked_json).unwrap();
        assert!(back.fanout_bounds);
        assert_eq!(
            back.fanout_cap(),
            nanobpmn_engine_core::MAX_FANOUT_PER_COMMAND
        );
        // A mark without its cluster version is refused, never guessed.
        let forged = marked_json.replace(
            &format!(r#","cluster_version":{CLUSTER_VERSION_FANOUT_BOUNDS}"#),
            "",
        );
        assert!(serde_json::from_str::<ReplicatedCommand>(&forged).is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn rf3_new_leader_completes_a_unit_staged_by_a_killed_leader() {
        leader_killed_mid_stage(true).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn rf3_new_leader_discards_a_unit_staged_by_a_killed_leader() {
        leader_killed_mid_stage(false).await;
    }

    /// #2387: a replica rebuilt from a snapshot taken MID-STAGE (the log
    /// purged past the `Begin`) restores the staging buffer, so the unit's
    /// `Commit` publishes the same whole unit on it as on the replicas that
    /// applied every staged entry — byte-identical across the RF=3 group.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn rf3_follower_restored_from_a_mid_stage_snapshot_publishes_identically() {
        use nanobpmn_engine_core::InstallStage as S;
        let cluster = crate::raft_net::LocalCluster::default();
        let (mut parts, mut engines) = boot_staging_group(&cluster, 2).await;
        stage_two_batches(&parts[0], &[&parts[0], &parts[1]], 9).await;
        let applied = parts[0].compact_to_applied(5_000).await.expect("compact");
        assert!(
            parts[0]
                .raft
                .metrics()
                .borrow()
                .purged
                .is_some_and(|p| p.index >= applied),
            "the staged entries are purged: only the snapshot carries them"
        );

        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
        let fresh = RaftPartition::bootstrap_member(2, 0, engine.clone(), transport, None, true)
            .await
            .expect("boot fresh replica");
        cluster.register(0, 2, fresh.raft.clone());
        parts[0]
            .add_learner(2, BasicNode::new("local-2"))
            .await
            .expect("add learner");
        assert!(
            wait_until(10_000, || fresh
                .raft
                .metrics()
                .borrow()
                .snapshot
                .is_some_and(|s| s.index >= applied))
            .await,
            "the fresh replica installs the mid-stage snapshot"
        );
        parts.push(fresh);
        engines.push(engine);
        assert_eq!(
            staged_view(&engines[2], &["a", "b"]).await,
            (2, vec![false, false]),
            "the snapshot carries the staging buffer, nothing published"
        );
        assert_byte_identical(
            &[&engines[0], &engines[1], &engines[2]],
            "mid-stage snapshot",
        )
        .await;

        parts[0]
            .propose(
                staged_install("c", 13, S::Commit { unit: 9, seq: 2 }),
                1_002,
            )
            .await
            .expect("commit");
        let idx = last_log_index(&parts[0]);
        for (n, p) in parts.iter().enumerate() {
            assert!(
                applied_at_least(p, idx).await,
                "part {n} applies the commit"
            );
        }
        for e in &engines {
            assert_eq!(
                staged_view(e, &["a", "b", "c"]).await,
                (0, vec![true, true, true])
            );
        }
        assert_byte_identical(&[&engines[0], &engines[1], &engines[2]], "after commit").await;
        for p in parts {
            p.raft.shutdown().await.ok();
        }
    }

    /// #2387: a replica that RESTARTS mid-stage (durable journal, staged
    /// entries applied, no `Commit` yet) recovers the staging buffer from its
    /// journal, so the `Commit` publishes the whole unit on it exactly as on
    /// its two peers that never restarted — byte-identical, all three.
    #[tokio::test]
    async fn rf3_replica_restarted_mid_stage_publishes_identically() {
        use nanobpmn_engine_core::InstallStage as S;
        let dir = unique_log_dir("2387-restart");
        let snaps = dir.join("snapshots");
        let new_sm = |engine: &DeepthiHandle, tag: &str| {
            Arc::new(
                PartitionStateMachine::new(
                    engine.clone(),
                    0,
                    snaps.join(tag),
                    None,
                    0,
                    false,
                    Arc::new(AtomicU64::new(u64::MAX)),
                )
                .expect("sm"),
            )
        };
        let one = |command: Command, now: u64| vec![ReplicatedCommand::new(command, now)];
        let begin = staged_install("a", 11, S::Begin { unit: 5 });
        let cont = staged_install("b", 12, S::Continue { unit: 5, seq: 1 });
        let commit = staged_install("c", 13, S::Commit { unit: 5, seq: 2 });
        let mut engines = Vec::new();
        let mut sms = Vec::new();
        for n in 0..3 {
            let engine = durable_engine(&dir.join(format!("node{n}")));
            let sm = new_sm(&engine, &format!("node{n}"));
            apply_entry(&sm, 1, one(begin.clone(), 1)).await.expect("1");
            apply_entry(&sm, 2, one(cont.clone(), 2)).await.expect("2");
            engines.push(engine);
            sms.push(sm);
        }
        // Node 2 restarts mid-stage.
        let restarted_sm = sms.pop().expect("node 2");
        drop(restarted_sm);
        let restarted = engines.pop().expect("node 2");
        shutdown_engine(restarted).await;
        let engine = durable_engine(&dir.join("node2"));
        let sm = new_sm(&engine, "node2");
        sm.restore_newest_boot_state().await.expect("boot state");
        let (applied, _) = sm.clone().applied_state().await.expect("applied");
        assert_eq!(applied.map(|l| l.index), Some(2), "seeded from the journal");
        engines.push(engine);
        sms.push(sm);
        assert_eq!(
            staged_view(&engines[2], &["a", "b"]).await,
            (2, vec![false, false]),
            "the staging buffer is recovered from the journal"
        );
        assert_byte_identical(&[&engines[0], &engines[1], &engines[2]], "after restart").await;
        for sm in &sms {
            apply_entry(sm, 3, one(commit.clone(), 3)).await.expect("3");
        }
        for e in &engines {
            assert_eq!(
                staged_view(e, &["a", "b", "c"]).await,
                (0, vec![true, true, true])
            );
        }
        assert_byte_identical(&[&engines[0], &engines[1], &engines[2]], "after commit").await;
        drop(sms);
        for e in engines {
            shutdown_engine(e).await;
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[cfg(test)]
mod install_fragment_identity_tests {
    use super::install_fragments;

    /// #2701 review: the fragmenter stamps the typed identity flag on EVERY
    /// slice of an `IdentityChanged` record and on none of any other record,
    /// so the transport never classifies a fragment from its bytes.
    #[test]
    fn every_slice_carries_the_records_typed_identity_flag() {
        use nanobpmn_engine_core::Event;
        use nanobpmn_engine_core::identity::IdentityRecord;
        let id = Event::IdentityChanged {
            revision: 0,
            record: IdentityRecord::Initialized,
        };
        let other = Event::DeploymentInstallFragmentStaged {
            unit: 1,
            seq: 0,
            bytes: r#"{"IdentityChanged":{"id":"x"}}"#.repeat(40),
            identity: false,
            model_capabilities: Vec::new(),
            revision: false,
        };
        for (event, want) in [(id, true), (other, false)] {
            let mut pieces = None;
            for limit in 300..4096u64 {
                if let Some(p) = install_fragments(&event, limit) {
                    pieces = Some(p);
                    break;
                }
            }
            let pieces = pieces.expect("some limit fragments the record");
            assert!(!pieces.is_empty());
            assert!(pieces.iter().all(|p| p.identity == want), "{event:?}");
        }
    }
    /// #2803 review: the fragmenter stamps the typed revision flag on EVERY
    /// slice of a record carrying identity revisions and on none of an
    /// unstamped one, so a fragmented stamped sync still requires
    /// `identity-revision-v1` from the peer.
    #[test]
    fn every_slice_carries_the_records_typed_revision_flag() {
        use nanobpmn_engine_core::Event;
        use nanobpmn_engine_core::identity::IdentityRecord;
        let record = |revision| Event::IdentityChanged {
            revision,
            record: IdentityRecord::Initialized,
        };
        for (event, want) in [(record(5), true), (record(0), false)] {
            let mut pieces = None;
            for limit in 300..4096u64 {
                if let Some(p) = install_fragments(&event, limit)
                    && p.len() > 1
                {
                    pieces = Some(p);
                    break;
                }
            }
            let pieces = pieces.expect("some limit fragments the record");
            assert!(pieces.iter().all(|p| p.revision == want), "{event:?}");
        }
    }
}

/// On-disk format pin (#111) for `current-snapshot.json`: the golden is the
/// exact form the openraft 0.9.24 build writes, so an openraft upgrade that
/// changes `LogId`/`StoredMembership` serialization fails here before a node
/// reopens its snapshot pointer.
#[cfg(test)]
mod snapshot_ptr_format_compat_tests {
    use super::*;

    const PTR: &str = r#"{"file":"snap-3-2-77-0.bin","last_log_id":{"leader_id":{"term":3,"node_id":2},"index":77},"last_membership":{"log_id":{"leader_id":{"term":3,"node_id":2},"index":7},"membership":{"configs":[[1,2,3]],"nodes":{"1":{"addr":"a:1"},"2":{"addr":"b:2"},"3":{"addr":"c:3"}}}},"snapshot_id":"3-2-77-0"}"#;
    const PTR_EMPTY: &str = r#"{"file":"snap-0.bin","last_log_id":null,"last_membership":{"log_id":null,"membership":{"configs":[],"nodes":{}}},"snapshot_id":"--0"}"#;

    #[test]
    fn snapshot_pointer_json_is_stable() {
        for golden in [PTR, PTR_EMPTY] {
            let decoded: PersistedSnapshotPtr = serde_json::from_str(golden)
                .unwrap_or_else(|e| panic!("golden no longer decodes: {e}\n{golden}"));
            assert_eq!(serde_json::to_string(&decoded).unwrap(), golden);
        }
    }
}

/// The leader commit an AppendEntries proves (#3723): only one Raft accepted
/// (`Success`/`PartialSuccess`). A rejected request (`HigherVote` from a stale
/// leader or superseded lineage, or a log `Conflict`) proves nothing.
fn accepted_leader_commit(
    leader_commit: Option<u64>,
    resp: &crate::raft_net::RaftRpcResponse,
) -> Option<u64> {
    match resp {
        crate::raft_net::RaftRpcResponse::AppendEntries(
            openraft::raft::AppendEntriesResponse::Success
            | openraft::raft::AppendEntriesResponse::PartialSuccess(_),
        ) => leader_commit,
        _ => None,
    }
}

/// A member awaits the leader's state (#3723) while it is a recovery receiver,
/// or, until it has latched `caught_up`: a leader until it has applied an
/// entry of its own term; any other member until it has seen an accepted
/// leader commit and applied through it. `applied` and `leader_commit` are
/// `index + 1` (`0` = none). Restored or snapshot-first state with no accepted
/// AppendEntries yet (`leader_commit == 0`) is NOT authoritative. A `defunct`
/// member (Raft `Shutdown`, or divergence-latched) always awaits, even past
/// the catch-up latch: it no longer applies the leader's log.
fn awaiting_leader_state(
    defunct: bool,
    recovering: bool,
    caught_up: bool,
    leader_applied_own_term: bool,
    applied: u64,
    leader_commit: u64,
) -> bool {
    if defunct || recovering {
        return true;
    }
    if caught_up || leader_applied_own_term {
        return false;
    }
    leader_commit == 0 || applied < leader_commit
}

#[cfg(test)]
mod awaiting_leader_state_tests {
    use openraft::raft::AppendEntriesResponse;

    use super::{accepted_leader_commit, awaiting_leader_state};
    use crate::raft_net::RaftRpcResponse;

    #[test]
    fn fresh_or_recovering_receivers_await_leader_state() {
        assert!(awaiting_leader_state(false, false, false, false, 0, 0));
        assert!(awaiting_leader_state(false, true, false, false, 0, 0));
        assert!(awaiting_leader_state(false, true, true, true, 5, 5));
    }

    #[test]
    fn restored_or_snapshot_first_follower_awaits_a_leader_commit() {
        // Restart before any RPC, or a snapshot delivered before the first
        // AppendEntries: applied > 0 but no leader commit accepted yet.
        assert!(awaiting_leader_state(false, false, false, false, 1, 0));
        assert!(awaiting_leader_state(false, false, false, false, 500, 0));
    }

    #[test]
    fn leader_is_confirmed_by_applying_its_own_term() {
        assert!(!awaiting_leader_state(false, false, false, true, 7, 0));
        assert!(awaiting_leader_state(false, false, false, false, 7, 0));
    }

    #[test]
    fn receiver_paused_between_catch_up_batches_still_awaits() {
        assert!(awaiting_leader_state(false, false, false, false, 1, 10));
        assert!(awaiting_leader_state(false, false, false, false, 9, 10));
        assert!(!awaiting_leader_state(false, false, false, false, 10, 10));
    }

    #[test]
    fn defunct_member_awaits_even_after_catch_up_latch() {
        // Shutdown or divergence-latched: never authoritative, latched or not.
        assert!(awaiting_leader_state(true, false, true, false, 10, 10));
        assert!(awaiting_leader_state(true, false, false, true, 10, 10));
        assert!(awaiting_leader_state(true, false, true, true, 7, 0));
    }

    #[test]
    fn caught_up_latch_tolerates_normal_follower_lag() {
        assert!(!awaiting_leader_state(false, false, true, false, 9, 10));
    }

    #[test]
    fn only_accepted_append_entries_record_commit_evidence() {
        let ae = |r| RaftRpcResponse::AppendEntries(r);
        assert_eq!(
            accepted_leader_commit(Some(9), &ae(AppendEntriesResponse::Success)),
            Some(9)
        );
        assert_eq!(
            accepted_leader_commit(Some(9), &ae(AppendEntriesResponse::PartialSuccess(None))),
            Some(9)
        );
        assert_eq!(
            accepted_leader_commit(Some(9), &ae(AppendEntriesResponse::Conflict(None))),
            None
        );
        assert_eq!(
            accepted_leader_commit(
                Some(9),
                &ae(AppendEntriesResponse::HigherVote(openraft::Vote::default()))
            ),
            None
        );
    }
}
