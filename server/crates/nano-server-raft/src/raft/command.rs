//! The replicated command envelope, entry versions and cluster-version latches.

use super::*;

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
    /// Whether a byte-bounded broadcast this entry runs may stage an
    /// oversized signal recipient's output across commands (#3611, #4052,
    /// [`Engine::set_signal_output_staging`](nanobpmn_engine_core::Engine::set_signal_output_staging)).
    /// Decided once by the proposing leader — `true` only on an entry also
    /// marked `fanout_byte_bounds`, while every member advertises
    /// [`FEATURE_SIGNAL_OUTPUT_STAGING`](nano_falcon_protocol::cluster_join::FEATURE_SIGNAL_OUTPUT_STAGING)
    /// — and applied as written on every replica; a marked entry is stamped
    /// [`CLUSTER_VERSION_SIGNAL_OUTPUT_STAGING`] so an older binary refuses
    /// it on log reload. Additive: absent decodes as `false` and delivers the
    /// recipient whole, as the previous release did; omitted when `false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub signal_output_staging: bool,
    /// Whether an ad-hoc sub-process completing in this entry applies its
    /// own `zeebe:output` mappings (#4222,
    /// [`Engine::set_adhoc_container_outputs`](nanobpmn_engine_core::Engine::set_adhoc_container_outputs)).
    /// Decided once by the proposing leader — `true` only while every member
    /// advertises
    /// [`FEATURE_ADHOC_CONTAINER_OUTPUTS`](nano_falcon_protocol::cluster_join::FEATURE_ADHOC_CONTAINER_OUTPUTS)
    /// — and applied as written on every replica; a marked entry is stamped
    /// [`CLUSTER_VERSION_ADHOC_CONTAINER_OUTPUTS`] so an older binary refuses
    /// it on log reload. Additive: absent decodes as `false` and completes the
    /// container as the previous release did; omitted when `false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub adhoc_container_outputs: bool,
    /// The capabilities this entry activates through the generic one-way
    /// latch (#4237), by stable capability name (sorted, never empty when
    /// present). Decided once by the proposing leader — non-empty only while
    /// every member advertises each named capability AND
    /// [`FEATURE_CAPABILITY_ACTIVATION_LATCH`](nano_falcon_protocol::cluster_join::FEATURE_CAPABILITY_ACTIVATION_LATCH)
    /// — and applied as written on every replica: the first entry naming a
    /// capability journals `CapabilitiesActivated`, after which every
    /// replica applies every entry under it whatever later entries carry. A
    /// marked entry is stamped [`CLUSTER_VERSION_CAPABILITY_ACTIVATION`] so
    /// an older binary refuses it on log reload; a name this build does not
    /// know fails the decode closed. Additive: absent decodes as empty;
    /// omitted when empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub activate_capabilities: Vec<String>,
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
pub(super) struct ReplicatedCommandWireOut<'a> {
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
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    signal_output_staging: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    adhoc_container_outputs: bool,
    #[serde(skip_serializing_if = "<[String]>::is_empty")]
    activate_capabilities: &'a [String],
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
            signal_output_staging: self.signal_output_staging,
            adhoc_container_outputs: self.adhoc_container_outputs,
            activate_capabilities: &self.activate_capabilities,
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

pub(super) fn legacy_entry_version() -> u32 {
    ENTRY_VERSION_LEGACY
}

pub(super) fn is_legacy_entry_version(version: &u32) -> bool {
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
pub(super) const CALL_TREE_COMMAND_KEY_EXTRA_BYTES: u64 = 10;

/// Serialized size of `,"entry_version":2` (#2284).
pub(super) const ENTRY_VERSION_FIELD_BYTES: u64 = 18;

/// Serialized-size estimate of one `terminal_deadlines` entry: a JSON
/// `"<key>":<deadline>,` pair with both numbers at full `u64` width (#1856
/// review). Deliberately an upper bound so batch accounting never undercounts.
pub(super) const TERMINAL_DEADLINE_ENTRY_BYTES: u64 = 44;

/// Fixed overhead of a non-empty map: `,"terminal_deadlines":{}`.
pub(super) const TERMINAL_DEADLINES_FIELD_BYTES: u64 = 24;

/// Serialized size of `,"remote_buffered_delivery":true` (#1949).
pub(super) const REMOTE_BUFFERED_DELIVERY_FIELD_BYTES: u64 = 32;

/// Serialized size of `,"event_gateway_runtime":true` (#2004).
pub(super) const EVENT_GATEWAY_RUNTIME_FIELD_BYTES: u64 = 29;
/// Serialized size of `,"boundary_canceling_listeners":true,"cluster_version":18`
/// (#3464): the mark plus the cluster version it implies, an upper bound
/// whatever other latch is also set.
pub(super) const BOUNDARY_CANCELING_LISTENERS_FIELD_BYTES: u64 = 57;
/// Serialized size of `,"message_correlation_ack_v2":true` (#2037).
pub(super) const MESSAGE_CORRELATION_ACK_V2_FIELD_BYTES: u64 = 34;
/// Serialized size of `,"start_dispatch_ack":true,"cluster_version":1`
/// (#2404): the latch flag plus the cluster version it implies.
pub(super) const START_DISPATCH_ACK_FIELD_BYTES: u64 = 46;
/// Serialized size of `,"stored_value_bounds":true` (#2390).
pub(super) const STORED_VALUE_BOUNDS_FIELD_BYTES: u64 = 27;
/// Serialized size of `,"fanout_bounds":true,"cluster_version":5` (#2578):
/// the mark plus the cluster version it implies, an upper bound whatever
/// other latch is also set.
pub(super) const FANOUT_BOUNDS_FIELD_BYTES: u64 = 41;
/// Serialized size of `,"start_admission_shed":true` (#2277).
pub(super) const START_ADMISSION_SHED_FIELD_BYTES: u64 = 28;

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
pub(super) const STORED_VALUE_BOUNDS_CLUSTER_VERSION_FIELD_BYTES: u64 = 20;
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
pub(super) const START_ADMISSION_SHED_CLUSTER_VERSION_FIELD_BYTES: u64 = 20;
/// Serialized size of `,"stored_value_bounds_v2":true` (#2608). The entry
/// is always also marked `stored_value_bounds`, whose charge already counts
/// the one-digit cluster version.
pub(super) const STORED_VALUE_BOUNDS_V2_FIELD_BYTES: u64 = 30;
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
pub const SUPPORTED_CLUSTER_VERSION: u32 = CLUSTER_VERSION_NESTED_ADHOC_END_LISTENERS;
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
pub(super) const IDENTITY_REVISION_CLUSTER_VERSION_FIELD_BYTES: u64 = 21;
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
pub(super) const CONFIG_DISTRIBUTION_CLUSTER_VERSION_FIELD_BYTES: u64 = 21;
/// Serialized size of `,"subscription_process_id":true` (#3927).
pub(super) const SUBSCRIPTION_PROCESS_ID_FIELD_BYTES: u64 = 31;
/// Serialized size of `,"config_distribution":true` (#3733); the cluster
/// version it implies is charged with [`CONFIG_DISTRIBUTION_CLUSTER_VERSION_FIELD_BYTES`].
pub(super) const CONFIG_DISTRIBUTION_FIELD_BYTES: u64 = 27;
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
pub(super) const SCOPE_TEARDOWN_STAGES_FIELD_BYTES: u64 = 50;
/// The cluster version of an entry marked for the #3611 staged signal
/// recipient output (`signal_output_staging`, #4052). A binary supporting at
/// most [`CLUSTER_VERSION_SCOPE_TEARDOWN_STAGES`] ignores the unknown flag
/// and cannot decode the `SignalOutputStaged` records upgraded replicas
/// journal for it, so it would fail closed on them. Stamping it past that
/// release makes the old decoder refuse the entry on log reload; the outbound
/// capability gate protects replication.
pub const CLUSTER_VERSION_SIGNAL_OUTPUT_STAGING: u32 = 21;
/// Serialized size of `,"signal_output_staging":true,"cluster_version":21`
/// (#4052): the mark plus the cluster version it implies, an upper bound
/// whatever other latch is also set.
pub(super) const SIGNAL_OUTPUT_STAGING_FIELD_BYTES: u64 = 50;
/// The cluster version of an entry marked for the #4222 ad-hoc container
/// output mappings (`adhoc_container_outputs`). A binary supporting at most
/// [`CLUSTER_VERSION_SIGNAL_OUTPUT_STAGING`] ignores the unknown flag and
/// would complete an ad-hoc sub-process without applying its own
/// `zeebe:output` mappings where upgraded replicas apply them, so its journal
/// would diverge. Stamping it past that release makes the old decoder fail
/// closed on log reload; the outbound capability gate protects replication.
pub const CLUSTER_VERSION_ADHOC_CONTAINER_OUTPUTS: u32 = 22;
/// Serialized size of `,"adhoc_container_outputs":true,"cluster_version":22`
/// (#4222): the mark plus the cluster version it implies, an upper bound
/// whatever other latch is also set.
pub(super) const ADHOC_CONTAINER_OUTPUTS_FIELD_BYTES: u64 = 52;
/// The cluster version of an entry that activates capabilities through the
/// generic one-way latch (#4237, `activate_capabilities`). A binary
/// supporting at most [`CLUSTER_VERSION_ADHOC_CONTAINER_OUTPUTS`] ignores the
/// unknown field and would never record the latch, so it would switch the
/// activated features back off while a member is down where upgraded
/// replicas keep them on. Stamping it past that release makes the old decoder
/// fail closed on log reload; the outbound capability gate protects
/// replication.
pub const CLUSTER_VERSION_CAPABILITY_ACTIVATION: u32 = 23;
/// Serialized size of `,"activate_capabilities":[],"cluster_version":23`
/// (#4237) without the names: the field plus the cluster version it
/// implies, an upper bound whatever other latch is also set. Each name adds
/// its length plus [`CAPABILITY_NAME_OVERHEAD_BYTES`].
pub(super) const CAPABILITY_ACTIVATION_FIELD_BYTES: u64 = 48;
/// Quotes and separator around one activated capability name (#4237).
pub(super) const CAPABILITY_NAME_OVERHEAD_BYTES: u64 = 3;
/// The cluster version of an entry carrying a definition whose ad-hoc
/// sub-process takes part in compensation (#633, #4730). A binary supporting
/// at most [`CLUSTER_VERSION_CAPABILITY_ACTIVATION`] would otherwise run the
/// container without compensating. That binary checks the version before it
/// decodes the command, so it refuses the entry on log reload with the
/// operator-readable cluster-version error. Content-derived through
/// [`model_capability_cluster_version`], so it cannot drift from what the
/// entry carries.
pub const CLUSTER_VERSION_ADHOC_COMPENSATION: u32 = 24;
/// The cluster version of an entry carrying a definition with an embedded
/// sub-process tool in a nested ad-hoc container (#4729, #4730). A binary
/// supporting at most [`CLUSTER_VERSION_ADHOC_COMPENSATION`] would otherwise
/// decode it and resolve the tool's flow scope to the outer container.
/// Content-derived like that version.
pub const CLUSTER_VERSION_NESTED_ADHOC_SUBPROCESS: u32 = 25;
/// The cluster version of an entry carrying a definition whose ad-hoc tool
/// declares a job priority (#4663). A binary supporting at most
/// [`CLUSTER_VERSION_NESTED_ADHOC_SUBPROCESS`] would otherwise decode it and
/// drop the priority. Content-derived like that version.
pub const CLUSTER_VERSION_JOB_PRIORITY: u32 = 26;
/// The cluster version of an entry carrying a definition with an event
/// sub-process directly inside an ad-hoc sub-process (#4717). A binary
/// supporting at most [`CLUSTER_VERSION_JOB_PRIORITY`] would
/// otherwise decode it, never arm the event sub-process and complete the
/// container around it. Content-derived like that version.
pub const CLUSTER_VERSION_ADHOC_EVENT_SUBPROCESS: u32 = 27;
/// The cluster version of an entry carrying a definition whose nested ad-hoc
/// container has `end` execution listeners (#4862). A binary supporting at most
/// [`CLUSTER_VERSION_ADHOC_EVENT_SUBPROCESS`] would otherwise decode it and
/// complete the container without running them. Content-derived like that
/// version.
pub const CLUSTER_VERSION_NESTED_ADHOC_END_LISTENERS: u32 = 28;
/// Serialized size of `,"cluster_version":28` (#4730): charged whenever an
/// entry carries a stamped model shape, an upper bound whatever other latch is
/// set.
pub(super) const MODEL_SHAPE_CLUSTER_VERSION_FIELD_BYTES: u64 = 21;

/// The cluster version that introduced each
/// [`MODEL_CAPABILITIES`](nanobpmn_engine_core::model_capability::MODEL_CAPABILITIES)
/// entry (#4730): the single table an entry's model-shape stamp is derived
/// from. A new capability takes a NEW version here (one a released binary
/// already supports would not make that binary refuse it) and becomes
/// [`SUPPORTED_CLUSTER_VERSION`]; a test fails until it is listed. `None` for a
/// name this build does not know.
pub fn model_capability_cluster_version(capability: &str) -> Option<u32> {
    use nanobpmn_engine_core::model_capability::{
        ADHOC_COMPENSATION_CAPABILITY, ADHOC_EVENT_SUBPROCESS_CAPABILITY, JOB_PRIORITY_CAPABILITY,
        NESTED_ADHOC_END_LISTENERS_CAPABILITY, NESTED_ADHOC_SUBPROCESS_CAPABILITY,
        RECEIVE_TASK_CAPABILITY,
    };
    match capability {
        RECEIVE_TASK_CAPABILITY => Some(CLUSTER_VERSION_RECEIVE_TASK),
        ADHOC_COMPENSATION_CAPABILITY => Some(CLUSTER_VERSION_ADHOC_COMPENSATION),
        NESTED_ADHOC_SUBPROCESS_CAPABILITY => Some(CLUSTER_VERSION_NESTED_ADHOC_SUBPROCESS),
        JOB_PRIORITY_CAPABILITY => Some(CLUSTER_VERSION_JOB_PRIORITY),
        ADHOC_EVENT_SUBPROCESS_CAPABILITY => Some(CLUSTER_VERSION_ADHOC_EVENT_SUBPROCESS),
        NESTED_ADHOC_END_LISTENERS_CAPABILITY => Some(CLUSTER_VERSION_NESTED_ADHOC_END_LISTENERS),
        _ => None,
    }
}

/// The newest cluster version among `capabilities`, or
/// [`CLUSTER_VERSION_BASE`] when none stamps the entry. Receive tasks are left
/// to their own latch (`receive_task`): released builds write their install
/// fragments unstamped, and those entries must still reload.
pub(super) fn model_shape_cluster_version(capabilities: &[&str]) -> u32 {
    capabilities
        .iter()
        .filter(|cap| **cap != nanobpmn_engine_core::model_capability::RECEIVE_TASK_CAPABILITY)
        .filter_map(|cap| model_capability_cluster_version(cap))
        .max()
        .unwrap_or(CLUSTER_VERSION_BASE)
}
/// Serialized size of `,"deployment_reused_definition":true,"cluster_version":13`
/// (#3080): the mark plus the cluster version it implies, an upper bound
/// whatever other latch is also set.
pub(super) const DEPLOYMENT_REUSED_DEFINITION_FIELD_BYTES: u64 = 57;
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
pub(super) const ADHOC_SCRIPT_TOOLS_FIELD_BYTES: u64 = 47;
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
pub(super) const USAGE_ASSIGNED_AT_FIELD_BYTES: u64 = 46;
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
pub(super) const FANOUT_TEARDOWN_CONTINUATIONS_FIELD_BYTES: u64 = 58;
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
pub(super) const MESSAGE_CORRELATION_AUTHZ_CLUSTER_VERSION_FIELD_BYTES: u64 = 21;
/// Serialized size of `,"adhoc_tool_boundaries":true,"cluster_version":8`
/// (#632): the mark plus the cluster version it implies, an upper bound
/// whatever other latch is also set.
pub(super) const ADHOC_TOOL_BOUNDARIES_FIELD_BYTES: u64 = 49;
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
pub(super) const RECEIVE_TASK_CLUSTER_VERSION_FIELD_BYTES: u64 = 20;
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
pub(super) const FANOUT_BYTE_BOUNDS_FIELD_BYTES: u64 = 47;
/// Serialized size of `,"cluster_version":17` (#2827, #3455): charged
/// whenever an entry carries the policy, an upper bound whatever other latch
/// is set.
pub(super) const AUTHZ_ENFORCEMENT_POLICY_CLUSTER_VERSION_FIELD_BYTES: u64 = 21;
/// Serialized size of `,"cluster_version":6` plus `,"caller":` (#2700): the
/// fixed part of an attributed entry's charge; the claims are measured.
pub(super) const CALLER_FIELD_BYTES: u64 = 20 + 10;

pub(super) fn is_base_cluster_version(version: &u32) -> bool {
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
    pub signal_output_staging: bool,
    pub adhoc_container_outputs: bool,
    pub capability_activation: bool,
    /// The newest cluster version among the model shapes the entry carries
    /// (#4730, [`model_capability_cluster_version`]); the base version when
    /// it carries none.
    pub model_shape_version: u32,
}

impl ClusterVersionLatches {
    /// The cluster version an entry with these latches is stamped with: the
    /// single derivation used when encoding an entry and when validating a
    /// decoded one, so the stamp cannot drift from the flags.
    pub fn stamp(&self) -> u32 {
        // #4730: a model shape raises the stamp to the version that introduced
        // it, whatever else the entry carries.
        self.latch_stamp().max(self.model_shape_version)
    }

    /// The stamp of everything but the entry's model shapes.
    fn latch_stamp(&self) -> u32 {
        if self.capability_activation {
            // #4237: newer than every latch, so a release that predates the
            // generic activation latch refuses an activating entry whatever
            // else it carries.
            CLUSTER_VERSION_CAPABILITY_ACTIVATION
        } else if self.adhoc_container_outputs {
            // #4222: newer than every latch, so a release that predates the
            // ad-hoc container output mappings refuses a marked entry
            // whatever else it carries.
            CLUSTER_VERSION_ADHOC_CONTAINER_OUTPUTS
        } else if self.signal_output_staging {
            // #4052: newer than every latch, so a release that predates the
            // staged signal output refuses a marked entry whatever else it
            // carries.
            CLUSTER_VERSION_SIGNAL_OUTPUT_STAGING
        } else if self.scope_teardown_stages {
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
            && !self.scope_teardown_stages
            && !self.signal_output_staging
            && !self.adhoc_container_outputs
            && !self.capability_activation
            && self.model_shape_version == CLUSTER_VERSION_BASE)
            .then(|| self.pre_enforcement_stamp())
    }

    /// The #3455 stamp of a policy-bearing entry, accepted on reload whatever
    /// the entry's fence flag (a #3455 release writes it unconditionally);
    /// `None` when the entry carries no policy (or a newer latch stamps it).
    pub fn fenced_stamp(&self) -> Option<u32> {
        (self.enforcement_policy
            && !self.boundary_canceling_listeners
            && !self.distribution_revision
            && !self.scope_teardown_stages
            && !self.signal_output_staging
            && !self.adhoc_container_outputs
            && !self.capability_activation
            && self.model_shape_version == CLUSTER_VERSION_BASE)
            .then_some(CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY_V2)
    }

    /// Whether a decoded entry's `found` stamp is legal for these latches:
    /// [`Self::stamp`], [`Self::legacy_stamp`] or [`Self::fenced_stamp`].
    /// The single validation rule.
    ///
    /// An entry with ad-hoc compensation (#633) or a nested ad-hoc sub-process
    /// tool (#4729) is also legal under the stamp it had before #4730: `main`
    /// builds between those changes and #4730 (never a release) wrote it
    /// without the model-shape version, and this build applies it the same.
    /// A later shape is stamped from its first build, so do not extend this.
    pub fn accepts(&self, found: u32) -> bool {
        self.accepts_exactly(found)
            || (matches!(
                self.model_shape_version,
                CLUSTER_VERSION_ADHOC_COMPENSATION | CLUSTER_VERSION_NESTED_ADHOC_SUBPROCESS
            ) && Self {
                model_shape_version: CLUSTER_VERSION_BASE,
                ..*self
            }
            .accepts_exactly(found))
    }

    fn accepts_exactly(&self, found: u32) -> bool {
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
    pub(super) fn pre_enforcement_stamp(&self) -> u32 {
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
    pub signal_output_staging: bool,
    pub adhoc_container_outputs: bool,
    pub capability_activation: bool,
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
            signal_output_staging,
            adhoc_container_outputs,
            capability_activation,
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
            signal_output_staging,
            adhoc_container_outputs,
            capability_activation,
            model_shape_version: model_shape_cluster_version(
                &command.required_model_capabilities_with(
                    nanobpmn_engine_core::model_capability::element_kind_capability,
                ),
            ),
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
    pub(super) fn cluster_version_latches(&self) -> ClusterVersionLatches {
        ClusterVersionLatches::derive(&self.command, self.envelope_latch_flags())
    }

    /// The envelope half of this entry's latches, as written to the wire.
    pub(super) fn envelope_latch_flags(&self) -> EnvelopeLatchFlags {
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
            signal_output_staging: self.signal_output_staging,
            adhoc_container_outputs: self.adhoc_container_outputs,
            capability_activation: !self.activate_capabilities.is_empty(),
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
        let latches = self.cluster_version_latches();
        let model_shape = if latches.model_shape_version == CLUSTER_VERSION_BASE {
            0
        } else {
            MODEL_SHAPE_CLUSTER_VERSION_FIELD_BYTES
        };
        let distribution = if latches.distribution_revision {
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
        let output_staging = if self.signal_output_staging {
            SIGNAL_OUTPUT_STAGING_FIELD_BYTES
        } else {
            0
        };
        let container_outputs = if self.adhoc_container_outputs {
            ADHOC_CONTAINER_OUTPUTS_FIELD_BYTES
        } else {
            0
        };
        let activation = if self.activate_capabilities.is_empty() {
            0
        } else {
            self.activate_capabilities
                .iter()
                .fold(CAPABILITY_ACTIVATION_FIELD_BYTES, |sum, name| {
                    sum + name.len() as u64 + CAPABILITY_NAME_OVERHEAD_BYTES
                })
        };
        let sync_correlation = if self.command.carries_synchronous_correlation() {
            MESSAGE_CORRELATION_AUTHZ_CLUSTER_VERSION_FIELD_BYTES
        } else {
            0
        };
        self.command.approx_bytes()
            + subscription_carried
            + scope_stages
            + output_staging
            + container_outputs
            + activation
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
            + model_shape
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
    pub(super) fn strip_terminal_deadlines(&mut self) {
        self.terminal_deadlines.clear();
    }

    /// Drops the caller (#2700): replicated only while every group member
    /// advertises
    /// [`FEATURE_CALLER_ATTRIBUTION`](nano_falcon_protocol::cluster_join::FEATURE_CALLER_ATTRIBUTION).
    pub(super) fn strip_caller(&mut self) {
        self.caller = None;
    }

    /// Clears the sequence-flow ids of the definitions this item deploys or
    /// installs (#4128): called by the propose batcher while any member
    /// predates them, so the entry decodes the same on every replica.
    pub(super) fn strip_sequence_flow_ids(&mut self) {
        self.command.strip_sequence_flow_ids();
    }

    /// Whether this item needs
    /// [`FEATURE_CANCEL_SUSPENDED_INSTANCE`](nano_falcon_protocol::cluster_join::FEATURE_CANCEL_SUSPENDED_INSTANCE)
    /// on every member (#1863).
    pub(super) fn terminates_suspended(&self) -> bool {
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
    pub(super) fn strip_terminate_suspended(&mut self) {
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
    pub(super) fn enable_remote_buffered_delivery(&mut self) {
        self.remote_buffered_delivery = true;
    }

    /// Enables the #2004 event-gateway runtime for this command: called by
    /// the propose batcher only once every member advertises
    /// [`FEATURE_EVENT_GATEWAY_RUNTIME`](nano_falcon_protocol::cluster_join::FEATURE_EVENT_GATEWAY_RUNTIME).
    pub(super) fn enable_event_gateway_runtime(&mut self) {
        self.event_gateway_runtime = true;
    }

    /// Enables the #3464 boundary `canceling`-listener deferral for this
    /// command: called by the propose batcher only once every member
    /// advertises
    /// [`FEATURE_BOUNDARY_CANCELING_LISTENERS`](nano_falcon_protocol::cluster_join::FEATURE_BOUNDARY_CANCELING_LISTENERS).
    pub(super) fn enable_boundary_canceling_listeners(&mut self) {
        self.boundary_canceling_listeners = true;
    }

    /// Enables the `message-correlation-ack-v2` latch for this command
    /// (#2037): called by the propose batcher only once every member
    /// advertises
    /// [`FEATURE_MESSAGE_CORRELATION_ACK_V2`](nano_falcon_protocol::cluster_join::FEATURE_MESSAGE_CORRELATION_ACK_V2).
    pub(super) fn enable_message_correlation_ack_v2(&mut self) {
        self.message_correlation_ack_v2 = true;
    }

    /// Enables the `start-dispatch-ack-v1` latch for this command (#2404):
    /// called by the propose batcher only once every member advertises
    /// [`FEATURE_START_DISPATCH_ACK`](nano_falcon_protocol::cluster_join::FEATURE_START_DISPATCH_ACK).
    pub(super) fn enable_start_dispatch_ack(&mut self) {
        self.start_dispatch_ack = true;
    }

    /// Marks this command for the #2390 input bounds: called by the propose
    /// batcher only once every member advertises
    /// [`FEATURE_STORED_VALUE_BOUNDS`](nano_falcon_protocol::cluster_join::FEATURE_STORED_VALUE_BOUNDS).
    pub(super) fn enable_stored_value_bounds(&mut self) {
        self.stored_value_bounds = true;
    }

    /// Marks this command for the #2608 shared DMN evaluation budget: called
    /// by the propose batcher only once every member advertises
    /// [`FEATURE_STORED_VALUE_BOUNDS_V2`](nano_falcon_protocol::cluster_join::FEATURE_STORED_VALUE_BOUNDS_V2).
    /// The v2 bounds extend v1, so an entry not marked for v1 is left as is.
    pub(super) fn enable_stored_value_bounds_v2(&mut self) {
        if self.stored_value_bounds {
            self.stored_value_bounds_v2 = true;
        }
    }

    /// Marks this command for the #2578 fan-out bounds: called by the propose
    /// batcher only once every member advertises
    /// [`FEATURE_FANOUT_BOUNDS`](nano_falcon_protocol::cluster_join::FEATURE_FANOUT_BOUNDS).
    pub(super) fn enable_fanout_bounds(&mut self) {
        self.fanout_bounds = true;
    }

    /// Marks this command for the #632 ad-hoc tool-boundary semantics: called
    /// by the propose batcher only once every member advertises
    /// [`FEATURE_ADHOC_TOOL_BOUNDARIES`](nano_falcon_protocol::cluster_join::FEATURE_ADHOC_TOOL_BOUNDARIES).
    pub(super) fn enable_adhoc_tool_boundaries(&mut self) {
        self.adhoc_tool_boundaries = true;
    }

    /// Marks this command for the #2906 ad-hoc script-tool semantics: called
    /// by the propose batcher only once every member advertises
    /// [`FEATURE_ADHOC_SCRIPT_TOOLS`](nano_falcon_protocol::cluster_join::FEATURE_ADHOC_SCRIPT_TOOLS).
    pub(super) fn enable_adhoc_script_tools(&mut self) {
        self.adhoc_script_tools = true;
    }

    /// Marks this command for the #2584 emitted-bytes bound on fan-out
    /// chunks: called by the propose batcher only once every member
    /// advertises
    /// [`FEATURE_FANOUT_BYTE_BOUNDS`](nano_falcon_protocol::cluster_join::FEATURE_FANOUT_BYTE_BOUNDS).
    pub(super) fn enable_fanout_byte_bounds(&mut self) {
        self.fanout_byte_bounds = true;
    }

    /// Marks this command for the #3049 fan-out teardown continuations:
    /// called by the propose batcher only once every member advertises
    /// [`FEATURE_FANOUT_TEARDOWN_CONTINUATIONS`](nano_falcon_protocol::cluster_join::FEATURE_FANOUT_TEARDOWN_CONTINUATIONS).
    pub(super) fn enable_fanout_teardown_continuations(&mut self) {
        self.fanout_teardown_continuations = true;
    }

    /// Marks this command for the #3698 staged scope-teardown announcements:
    /// called by the propose batcher only once every member advertises
    /// [`FEATURE_SCOPE_TEARDOWN_STAGES`](nano_falcon_protocol::cluster_join::FEATURE_SCOPE_TEARDOWN_STAGES).
    /// Only an entry already marked for the #3049 teardown continuations is
    /// marked (an unsplit teardown never stages), so every other entry's
    /// stamp is unchanged.
    pub(super) fn enable_scope_teardown_stages(&mut self) {
        if self.fanout_teardown_continuations {
            self.scope_teardown_stages = true;
        }
    }

    /// Marks this command for the #3611 staged signal recipient output
    /// (#4052): called by the propose batcher only once every member
    /// advertises
    /// [`FEATURE_SIGNAL_OUTPUT_STAGING`](nano_falcon_protocol::cluster_join::FEATURE_SIGNAL_OUTPUT_STAGING).
    /// Only an entry already marked for the #2584 byte bounds is marked (an
    /// unbudgeted broadcast never stages), so every other entry's stamp is
    /// unchanged.
    pub(super) fn enable_signal_output_staging(&mut self) {
        if self.fanout_byte_bounds {
            self.signal_output_staging = true;
        }
    }

    /// Marks this command for the #4222 ad-hoc container output mappings:
    /// called by the propose batcher only once every member advertises
    /// [`FEATURE_ADHOC_CONTAINER_OUTPUTS`](nano_falcon_protocol::cluster_join::FEATURE_ADHOC_CONTAINER_OUTPUTS).
    /// A policy-bearing entry is left unmarked: it cannot complete an ad-hoc
    /// sub-process, and its stamp is the #3455 / #3597 policy stamp.
    pub(super) fn enable_adhoc_container_outputs(&mut self) {
        if !self.command.carries_enforcement_policy() {
            self.adhoc_container_outputs = true;
        }
    }

    /// Records on this command the capabilities it activates through the
    /// generic one-way latch (#4237): called by the propose batcher only once
    /// every member advertises each of them and the latch capability. A
    /// policy-bearing entry is left unmarked (its stamp is the #3455 /
    /// #3597 policy stamp); returns whether the command took the list.
    pub(crate) fn activate_capabilities(&mut self, features: &[&'static str]) -> bool {
        if features.is_empty() || self.command.carries_enforcement_policy() {
            return false;
        }
        let mut names: Vec<String> = features.iter().map(|f| (*f).to_string()).collect();
        names.sort();
        names.dedup();
        self.activate_capabilities = names;
        true
    }

    /// Marks this command for the #3080 reused-definition record: called by
    /// the propose batcher only once every member advertises
    /// [`FEATURE_DEPLOYMENT_REUSED_DEFINITION`](nano_falcon_protocol::cluster_join::FEATURE_DEPLOYMENT_REUSED_DEFINITION).
    pub(super) fn enable_deployment_reused_definition(&mut self) {
        self.deployment_reused_definition = true;
    }

    /// Marks a configuration command for the #3606 ordered-distribution
    /// semantics (#3733): called by the propose batcher only once every
    /// member advertises
    /// [`FEATURE_CONFIG_DISTRIBUTION`](nano_falcon_protocol::cluster_join::FEATURE_CONFIG_DISTRIBUTION).
    /// Every other command is left unmarked, so its stamp is unchanged.
    pub(super) fn enable_config_distribution(&mut self) {
        if self.command.is_config_lifecycle() {
            self.config_distribution = true;
        }
    }

    /// Marks this command to let routed openings carry the canonical
    /// subscription's process id (#3927): called by the propose batcher only
    /// once every member advertises
    /// [`FEATURE_SUBSCRIPTION_PROCESS_ID_ENVELOPE`](nano_falcon_protocol::cluster_join::FEATURE_SUBSCRIPTION_PROCESS_ID_ENVELOPE).
    pub(super) fn enable_subscription_process_id(&mut self) {
        self.subscription_process_id = true;
    }

    /// Marks this command to stamp `UserTaskAssigned::assigned_at` (#3278):
    /// called by the propose batcher only once every member advertises
    /// [`FEATURE_USAGE_METRICS`](nano_falcon_protocol::cluster_join::FEATURE_USAGE_METRICS).
    pub(super) fn enable_usage_assigned_at(&mut self) {
        self.usage_assigned_at = true;
    }

    /// Stamps a policy-bearing entry with the #3455 policy stamp (#3597):
    /// called by the propose batcher only once the partition's replicated
    /// `EnforcementPolicyFenced` state is applied (#3597 review).
    pub(super) fn enable_enforcement_policy_fenced(&mut self) {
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
    pub(super) fn shed_engine_starts(&mut self) {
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
pub(super) struct ReplicatedCommandWire {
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
    #[serde(default)]
    signal_output_staging: bool,
    #[serde(default)]
    adhoc_container_outputs: bool,
    #[serde(default)]
    activate_capabilities: Vec<String>,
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
pub(super) struct LegacyCommand {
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
                signal_output_staging: wire.signal_output_staging,
                adhoc_container_outputs: wire.adhoc_container_outputs,
                capability_activation: !wire.activate_capabilities.is_empty(),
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
        // #4237: fail closed on a capability name this build does not know,
        // rather than record a latch it cannot honour.
        if let Some(unknown) = super::capability_activation::first_unknown(
            wire.activate_capabilities.iter().map(String::as_str),
        ) {
            return Err(format!(
                "replicated entry activates unknown capability `{unknown}`"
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
            signal_output_staging: wire.signal_output_staging,
            adhoc_container_outputs: wire.adhoc_container_outputs,
            activate_capabilities: wire.activate_capabilities,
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
            signal_output_staging: false,
            adhoc_container_outputs: false,
            activate_capabilities: Vec::new(),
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
