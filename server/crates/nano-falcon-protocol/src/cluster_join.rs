//! Intra-cluster **join** handshake checks (#1661, ADR 0066 slice 2).
//!
//! Every `/cluster` WebSocket upgrade (both lanes of a `PeerLink`-style
//! connection) carries two headers in each direction:
//!
//! - [`CLUSTER_PARTITIONS_HEADER`]: the sender's `NANOBPMN_PARTITIONS`. The
//!   partition count decides key → partition placement and message-subscription
//!   routing, so it must be identical on every member for the life of the
//!   cluster. It is static deployment config (never changed at runtime), so it
//!   is **verified at join** rather than carried in replicated state: a member
//!   whose count differs is refused before any frame is exchanged, instead of
//!   silently routing to partitions the rest of the cluster places elsewhere.
//! - [`CLUSTER_FEATURES_HEADER`]: the replicated-command features this binary
//!   can decode. A leader emits a new command variant only once every member
//!   advertises the feature that introduced it (an older replica cannot decode
//!   it — the ADR 0066 "Rolling upgrade" row), and a node whose replicated
//!   state already depends on a feature refuses later joins that lack it.
//! - [`CLUSTER_VERSION_HEADER`]: the sender's release version
//!   (`NANOBPM_VERSION`, #1702). Raft members **re-execute** committed
//!   commands (ADR 0066, "Rolling upgrade", option C), so a determinism-affecting
//!   release the previous-release gate ratifies as an `upgrade-boundary` entry
//!   in `engine-core/examples/determinism/divergence-allowlist.json` (recorded in
//!   the append-only `upgrade-boundaries.json` ledger, which outlives allowlist
//!   expiry and is derived into [`UPGRADE_BOUNDARIES`] at build time)
//!   forbids mixed-version membership across it: a join whose two versions
//!   straddle a declared boundary is refused with
//!   [`JoinRejection::UpgradeBoundary`].
//!
//! A peer that sends no partition/feature headers is a pre-#1661 binary: it
//! is admitted (rolling upgrade) unless a feature is already required. A peer
//! that sends no version header is refused by any release-tagged node once a
//! boundary is declared — its side of the boundary is unknown (see
//! [`check_join`]).
//!
//!
/// Header carrying the sender's cluster-wide partition count.
pub const CLUSTER_PARTITIONS_HEADER: &str = "x-nano-cluster-partitions";

/// Header carrying the sender's observer node ids (`NANOBPMN_OBSERVERS`,
/// ADR 0072), canonical comma-separated ascending ids; absent or empty means
/// no observers. Every member must agree: placement round-robins over the
/// voting nodes only, so a disagreement would route partitions differently.
pub const CLUSTER_OBSERVERS_HEADER: &str = "x-nano-cluster-observers";

/// Header carrying the sender's supported replicated-command features
/// (comma-separated tokens).
pub const CLUSTER_FEATURES_HEADER: &str = "x-nano-cluster-features";

/// Header carrying the sender's release version (`NANOBPM_VERSION`, #1702).
pub const CLUSTER_VERSION_HEADER: &str = "x-nano-cluster-version";

/// Feature token: this binary decodes and applies
/// `Command::SetLenientCompletion` / `Event::LenientCompletionSet` (#1661).
pub const FEATURE_REPLICATED_LENIENT_COMPLETION: &str = "replicated-lenient-completion";

/// Replicated cluster-variable commands and events (#1657). Those Raft
/// entries are not decodable by an older binary, so a gateway emits them only
/// when every voter and learner advertises this (ADR 0066 rolling-upgrade gate).
pub const FEATURE_CLUSTER_VARIABLES: &str = "cluster-variables-v1";

/// Replicated global user-task listener commands and events (#3277). Like
/// cluster variables, those Raft entries (and a snapshot holding the
/// registry) are not decodable by an older binary, so a gateway emits them
/// only when every voter and learner advertises this.
pub const FEATURE_GLOBAL_LISTENERS: &str = "global-listeners-v1";

/// Ordered, durable configuration distribution (#3606): partition 0 stamps
/// every cluster-variable / global-listener write with a revision and
/// records it pending until `AcknowledgeDistribution`; other partitions
/// apply a revisioned copy only when it is newer (tombstones included). A
/// peer predating it cannot decode the acknowledgement and would apply the
/// copies last-writer-wins, so its replica would diverge; a gateway writes
/// configuration only when every voter and learner advertises this.
pub const FEATURE_CONFIG_DISTRIBUTION: &str = "config-distribution-v1";

/// Replicated exporting control (#3276): this binary decodes and applies
/// `Command::SetExportingPhase` / `Event::ExportingPhaseSet` and serves the
/// intra-cluster `ExportingPhase` frame. A gateway pauses or resumes exporting
/// only when every peer advertises it (ADR 0066 rolling-upgrade gate).
pub const FEATURE_EXPORTING_CONTROL: &str = "exporting-control-v1";

/// Revision-fenced exporting control (#3427): this binary honours the
/// `revision` of `Command::SetExportingPhase` (ignores a stale one, records a
/// newer one even when the phase is unchanged). A binary with only
/// [`FEATURE_EXPORTING_CONTROL`] discards the revision and would apply the
/// command differently, so a revision-bearing request is admitted, and a
/// revision-bearing entry ships, only while every peer advertises this.
pub const FEATURE_EXPORTING_REVISION: &str = "exporting-revision-v1";

/// Safe soft pause (#3430): this binary installs the soft-pause compaction
/// hold atomically with the cursor read and restores the exporting phase on a
/// compacted-gap reseed and a snapshot adoption. An older binary applies
/// `ExportingPhase::SoftPaused` without those guarantees, so a soft-pause
/// request is admitted, and a soft-pause entry ships, only while every peer
/// advertises this.
pub const FEATURE_EXPORTING_SOFT_PAUSE: &str = "exporting-soft-pause-v1";

/// Per-replica exporting status (#3740): this binary answers the
/// intra-cluster `ExportingReplicaPhase` frame with its own applied exporting
/// phase of a partition it hosts. An older binary decodes no such frame, so
/// `GET /v2/exporting` aggregates over every replica only while every peer
/// advertises this, and otherwise fails closed (503): a replica it cannot
/// check makes the status unknowable.
pub const FEATURE_EXPORTING_REPLICA_STATUS: &str = "exporting-replica-status-v1";

/// Separate history files (ADR 0075): this binary answers the intra-cluster
/// `HistoryExchange` frame. An older binary decodes no such frame, so nothing
/// is sent to it: the update waits.
pub const FEATURE_HISTORY_EXCHANGE: &str = "history-exchange-v1";

/// Replica divergence digests (ADR 0066 slice 5, #1664): this binary records a
/// chain digest per applied Raft entry and compares the leader's claim. A
/// leader stamps claims only while EVERY other member advertises this, so a
/// mixed-version cluster never compares (and never false-positives).
pub const FEATURE_REPLICA_DIGEST: &str = "replica-digest-v1";

/// Replicated digest **cutover** (#1692, #1715 review): this binary decodes
/// and applies the `digest_cutover` marker on a replicated batch, re-basing
/// its chain at the cutover entry's index. Gated separately from
/// [`FEATURE_REPLICA_DIGEST`] because the pre-cutover #1688 binary already
/// advertises that token yet IGNORES the marker — a cutover gated on it would
/// leave those followers on their old chain base while the leader re-bases,
/// permanently disabling divergence comparison between them.
pub const FEATURE_REPLICA_DIGEST_CUTOVER: &str = "replica-digest-cutover-v1";

/// Envelope soft-job terminal deadlines (#1570): this binary applies
/// `ReplicatedCommand::terminal_deadlines`. A pre-#1570 binary decodes but
/// IGNORES the map (recording `deadline: None`), so a leader emits stamps only
/// while every member advertises this, and never ships a stamped entry to a
/// peer that does not.
pub const FEATURE_TERMINAL_DEADLINES: &str = "terminal-deadlines-v1";

/// Cluster-wide publication gate (#1845): this binary answers the
/// `AwaitPendingOpens` probe. A node answers a create before routing its
/// cross-partition subscription opens only while EVERY peer advertises this,
/// because a publish entering through a peer that cannot be asked would not be
/// ordered behind the pending open.
pub const FEATURE_CLUSTER_PUBLICATION_GATE: &str = "cluster-publication-gate-v1";

/// Message buffering (#1874): this binary honours `CorrelateMessage`'s
/// `time_to_live` / `message_id`. A pre-#1874 binary decodes but IGNORES them
/// (never buffering, and seeding the command differently when a `message_id`
/// is present), so an entry carrying either never ships to a peer that does
/// not advertise this.
pub const FEATURE_MESSAGE_BUFFERING: &str = "message-buffering-v1";

/// Buffered peer publication (#1943): this binary's `PublishMessage` peer
/// handler honours the frame's `time_to_live` / `message_id`. A binary that
/// only advertises [`FEATURE_MESSAGE_BUFFERING`] (#1874) applies replicated
/// `CorrelateMessage` buffering but its `PublishMessage` handler ignores the
/// new frame fields, answering 200 without buffering or deduplicating — so a
/// buffered publication is only ever sent to a peer advertising this.
pub const FEATURE_PEER_PUBLISH_BUFFERING: &str = "peer-publish-buffering-v1";

/// Cancel of a SUSPENDED root instance (#1863): this binary applies
/// `Command::CancelInstance { terminate_suspended: true }` by terminating a
/// SUSPENDED instance. An older binary ignores the flag and REJECTS the
/// cancel (leaving the instance SUSPENDED), so a leader clears the flag — the
/// old behaviour everywhere — unless every voter and learner advertises this,
/// and never ships a flagged entry to a peer that does not.
pub const FEATURE_CANCEL_SUSPENDED_INSTANCE: &str = "cancel-suspended-instance-v1";

/// Ack-paced buffered-message delivery (#1949, Zeebe `CORRELATING`): this
/// binary applies `Command::AcknowledgeMessageCorrelation` and honours
/// `CorrelateMessageSubscription::ack_partition`. A pre-#1949 binary would drop
/// the field (never acking, stalling the drain) and reject the ack, so an
/// entry carrying either never ships to a peer that does not advertise this.
pub const FEATURE_MESSAGE_CORRELATION_ACK: &str = "message-correlation-ack-v1";

/// Event-based gateway runtime (#2004): this binary completes an event-based
/// gateway only when one of its own subscriptions triggers, activating just
/// the winning catch, and records the `EventGatewayRuntimeActivated` latch.
/// A pre-#2004 binary runs the #1676 sibling-withdrawal race instead, so the
/// leader enables the new runtime — in the entry, for every replica — only
/// while every member advertises this, and an entry carrying it never ships
/// to a peer that does not.
pub const FEATURE_EVENT_GATEWAY_RUNTIME: &str = "event-gateway-runtime-v1";
/// Interrupting timer boundaries run `canceling` task listeners (#3464): this
/// binary defers an interrupting timer boundary that fires on resting user
/// tasks (the task itself, or ones nested in a sub-process / multi-instance
/// body) behind their `canceling` listener chains, and records the
/// `BoundaryCancelingListenersActivated` latch. A pre-#3464 binary interrupts
/// synchronously, so the leader enables the new behaviour — in the entry, for
/// every replica — only while every member advertises this, and an entry
/// carrying it never ships to a peer that does not.
pub const FEATURE_BOUNDARY_CANCELING_LISTENERS: &str = "boundary-canceling-listeners-v1";
/// Resolved consumption metadata on ack-paced acknowledgements (#2037): the
/// ack carries the element the delivery was actually consumed at (after a
/// migration between reservation and consumption). A v1 binary would drop the
/// field, so the engine emits it only after a replicated, one-way latch that
/// the leader enables once every member advertises this.
pub const FEATURE_MESSAGE_CORRELATION_ACK_V2: &str = "message-correlation-ack-v2";

/// Durable start-dispatch acknowledgement (#2404): this binary decodes and
/// applies `Command::AcknowledgeStartInstanceDispatch` /
/// `Command::SettleStartInstanceDispatch`, retains a keyed cross-partition
/// start dispatch until its target acknowledges it, and answers every keyed
/// delivery. A previous-release binary can decode none of it, so the engine
/// runs the protocol only after a replicated, one-way latch that the leader
/// enables (through the Raft log) once every member advertises this, and an
/// entry carrying the latch bit or either command never ships to a peer that
/// does not. The protocol's low watermark (#2501: the `low_watermark` of the
/// acknowledgement, settlement and `SettleStartInstanceDispatch`, and the
/// target's `State::start_dispatch_watermarks`) is part of the same feature:
/// both ship unreleased together, so no binary advertises this without it.
pub const FEATURE_START_DISPATCH_ACK: &str = "start-dispatch-ack-v1";

/// The budget-audit input bounds (#2390): this binary refuses a command value
/// nested past the stored depth, refuses a FEEL result or dotted IO target
/// that deep, bounds FEEL source and clock text and charges `sort`/`median`
/// comparisons. A previous release does none of that, so replicas would reach
/// different results for the same command. The Raft leader marks an entry
/// `stored_value_bounds` only while every member advertises this, every
/// replica applies the entry under its mark (an unmarked entry with the
/// previous release's limits), and a marked entry never ships to a peer that
/// does not advertise it.
pub const FEATURE_STORED_VALUE_BOUNDS: &str = "stored-value-bounds-v1";

/// The #2608 DMN evaluation limits: one step and source budget shared by
/// every FEEL expression of a decision evaluation, with the hit-policy
/// priority work charged to it. v0.18.0 advertises
/// [`FEATURE_STORED_VALUE_BOUNDS`] but evaluates decisions without these
/// limits, so the Raft leader marks an entry `stored_value_bounds_v2` only
/// while every member advertises this, every replica applies the entry under
/// its marks, and a v2-marked entry never ships to a peer that does not
/// advertise it.
pub const FEATURE_STORED_VALUE_BOUNDS_V2: &str = "stored-value-bounds-v2";

/// Per-command fan-out bounds (#2578): this binary caps every per-command
/// fan-out (timer catch-up, job activation and expiry, message expiry) and
/// chunks a signal broadcast or an instance cancel through journaled
/// continuations. A previous release runs them unbounded, so replicas would
/// reach different results for the same command. The Raft leader marks an
/// entry `fanout_bounds` only while every member advertises this, every
/// replica applies the entry under its mark (an unmarked entry unbounded),
/// and a marked entry never ships to a peer that does not advertise it.
pub const FEATURE_FANOUT_BOUNDS: &str = "fanout-bounds-v1";
/// Caller attribution (#2700): this binary applies an entry's `caller` by
/// journaling the command's `CallerAttributed` lead record. A previous
/// release ignores the unknown member and journals no such record, so its
/// Raft entry digest chain would diverge from an upgraded replica's. The Raft
/// leader replicates a caller only while every group member advertises this,
/// an attributed entry never ships to a peer that does not advertise it, and
/// it carries a cluster version a previous release refuses on log reload.
pub const FEATURE_CALLER_ATTRIBUTION: &str = "caller-attribution-v1";
/// Ad-hoc tool boundaries (#632): an interrupting boundary on an ad-hoc tool
/// takes over the tool's execution path (the tool leaves the container's
/// active set and the agent is re-driven), leaf tools arm their own
/// boundaries, and a tool's boundaries disarm on completion. A previous
/// release keeps the dead tool in the active set, so replicas would reach
/// different results for the same command. The Raft leader marks an entry
/// `adhoc_tool_boundaries` only while every member advertises this, every
/// replica applies the entry under its mark, a marked entry never ships to a
/// peer that does not advertise it, and it carries `CLUSTER_VERSION` 8, which
/// a previous release refuses on log reload.
pub const FEATURE_ADHOC_TOOL_BOUNDARIES: &str = "adhoc-tool-boundaries-v1";
/// Fan-out emitted-bytes bounds (#2584): this binary sizes each signal
/// broadcast chunk by the journal bytes its recipients emit, so a large
/// payload broadcast to many catches spans several journal frames instead of
/// overflowing one. A previous release chunks by count only, so replicas
/// would journal different chunks for the same command. The Raft leader
/// marks an entry `fanout_byte_bounds` only while every member advertises
/// this, every replica applies the entry under its mark (an unmarked entry
/// unbounded in bytes), a marked entry never ships to a peer that does not
/// advertise it, and it carries `CLUSTER_VERSION` 9, which a previous
/// release refuses on log reload.
pub const FEATURE_FANOUT_BYTE_BOUNDS: &str = "fanout-byte-bounds-v1";
/// Fan-out teardown continuations (#3049, #3558): a byte-bounded
/// `BroadcastSignal` chunk tears an interrupting recipient's oversized
/// call-activity descendants down through chunked-cancel continuations before
/// delivering it, where a previous release tears them down inline in the
/// chunk, so replicas would journal different chunks for the same command.
/// The Raft leader marks an entry `fanout_teardown_continuations` only while
/// every member advertises this, every replica applies the entry under its
/// mark (an unmarked entry tears down inline, as before), a marked entry
/// never ships to a peer that does not advertise it, and it carries
/// `CLUSTER_VERSION` 15 (`nano_server_raft::raft::CLUSTER_VERSION_FANOUT_TEARDOWN_CONTINUATIONS`),
/// which a previous release refuses on log reload.
pub const FEATURE_FANOUT_TEARDOWN_CONTINUATIONS: &str = "fanout-teardown-continuations-v1";
/// Staged scope-teardown announcements (#3698): a same-instance scope
/// teardown journals its containers' `ElementTerminating` announcements
/// within the fan-out byte budget, across commands, where a previous release
/// journals them all in the starting command, so replicas would journal
/// different commands. The Raft leader marks an entry
/// `scope_teardown_stages` only while every member advertises this, every
/// replica applies the entry under its mark (an unmarked entry announces
/// every container at once, as before), a marked entry never ships to a peer
/// that does not advertise it, and it carries `CLUSTER_VERSION` 20
/// (`nano_server_raft::raft::CLUSTER_VERSION_SCOPE_TEARDOWN_STAGES`), which
/// a previous release refuses on log reload. A partition that staged a
/// teardown also requires it of every peer (its snapshot and journal carry
/// announcement-stage records an older reader would misread).
pub const FEATURE_SCOPE_TEARDOWN_STAGES: &str = "scope-teardown-stages-v1";
/// Incremental scope-teardown stage cleanup (#4055): a staged scope
/// teardown clears its spent announcement stages a byte-admitted batch per
/// `ContinueFanout` chunk, before its trigger is delivered, where a previous release clears them all in
/// the command that clears the teardown, so replicas would journal different
/// commands. A replicated partition activates it only through the generic one-way latch
/// ([`FEATURE_CAPABILITY_ACTIVATION_LATCH`], #4237): once every member
/// advertises this, the leader names it in an entry's `activate_capabilities`
/// and every replica journals `CapabilitiesActivated`, which a release that
/// does not know the name refuses (the replay fence). It runs the previous
/// semantics until then; a non-replicated journal always runs the cleanup.
pub const FEATURE_SCOPE_TEARDOWN_STAGE_CLEANUP: &str =
    nanobpmn_engine_core::SCOPE_TEARDOWN_STAGE_CLEANUP_CAPABILITY;
/// Ad-hoc completion wait (#4779): an ad-hoc container that takes no part in
/// compensation waits for a tool activated while its completion was pending,
/// where a previous release completes around it, so replicas would journal
/// different commands. Activated only through the generic one-way latch
/// ([`FEATURE_CAPABILITY_ACTIVATION_LATCH`]), like
/// [`FEATURE_SCOPE_TEARDOWN_STAGE_CLEANUP`]; a non-replicated journal always
/// waits.
pub const FEATURE_ADHOC_COMPLETION_WAIT: &str =
    nanobpmn_engine_core::ADHOC_COMPLETION_WAIT_CAPABILITY;
/// A modification releases the ad-hoc tools it terminates from their container
/// and registers the ones it activates (#4761), where a previous release
/// leaves the container waiting for the former and unaware of the latter, so
/// replicas would journal different events. Activated like
/// [`FEATURE_SCOPE_TEARDOWN_STAGE_CLEANUP`]: only through the generic one-way
/// latch; a non-replicated journal always releases them.
pub const FEATURE_ADHOC_TERMINATED_TOOL_RELEASE: &str =
    nanobpmn_engine_core::ADHOC_TERMINATED_TOOL_RELEASE_CAPABILITY;
/// A compensation throw without an `activityRef` in an event sub-process also
/// compensates the scope around it (#4798), where a previous release
/// compensates only the event sub-process, so replicas would journal different
/// events. Activated like [`FEATURE_SCOPE_TEARDOWN_STAGE_CLEANUP`]: only through
/// the generic one-way latch; a non-replicated journal always does so.
pub const FEATURE_EVENT_SUBPROCESS_ENCLOSING_COMPENSATION: &str =
    nanobpmn_engine_core::EVENT_SUBPROCESS_ENCLOSING_COMPENSATION_CAPABILITY;
/// A BPMN error thrown from a listener job is rejected, and resolving the
/// incident of one a previous release accepted creates the listener's job again
/// (#4839). A previous release accepts the command and journals other events,
/// so replicas would diverge. Activated like
/// [`FEATURE_SCOPE_TEARDOWN_STAGE_CLEANUP`]: only through the generic one-way
/// latch; a non-replicated journal always rejects.
pub const FEATURE_LISTENER_JOB_ERROR_REJECTION: &str =
    nanobpmn_engine_core::LISTENER_JOB_ERROR_REJECTION_CAPABILITY;
/// An ad-hoc container that completes by cancelling its remaining instances
/// runs its `end` listeners (#4853), where a previous release completes at
/// once, so replicas would journal different events. Activated like
/// [`FEATURE_SCOPE_TEARDOWN_STAGE_CLEANUP`]: only through the generic one-way
/// latch; a non-replicated journal always runs them.
pub const FEATURE_ADHOC_CANCELLED_END_LISTENERS: &str =
    nanobpmn_engine_core::ADHOC_CANCELLED_END_LISTENERS_CAPABILITY;
/// Element lifecycle records carry the instant they happened (#4906), where a
/// previous release writes them without it, so replicas would journal different
/// events. Activated like [`FEATURE_SCOPE_TEARDOWN_STAGE_CLEANUP`]: only through
/// the generic one-way latch; a non-replicated journal always records them.
pub const FEATURE_ELEMENT_LIFECYCLE_INSTANTS: &str =
    nanobpmn_engine_core::ELEMENT_LIFECYCLE_INSTANTS_CAPABILITY;
/// Staged signal recipient output (#3611, #4052): a byte-bounded broadcast
/// stages an oversized recipient's output-mapping writes across commands as
/// `SignalOutputStaged` / `SignalOutputCommitted` /
/// `SignalOutputStagingCleared` records, which a previous release cannot
/// decode (it would reject them as `UnknownVariant` and fail closed). The
/// Raft leader marks an entry `signal_output_staging` only while every
/// member advertises this, every replica applies the entry under its mark
/// (an unmarked entry delivers the recipient whole, as before), a marked
/// entry never ships to a peer that does not advertise it, and it carries
/// `CLUSTER_VERSION` 21
/// (`nano_server_raft::raft::CLUSTER_VERSION_SIGNAL_OUTPUT_STAGING`), which a
/// previous release refuses on log reload. A partition that ever staged an
/// output also requires it of every peer (its journal and snapshot carry the
/// records and the staging buffer).
pub const FEATURE_SIGNAL_OUTPUT_STAGING: &str = "signal-output-staging-v1";
/// Ad-hoc script tools (#2906): an ad-hoc container may carry an inline-FEEL
/// script-task tool (a definition shape a previous release cannot decode), and
/// an ad-hoc tool's job result lands in the tool's own scope (Zeebe's
/// `AD_HOC_SUB_PROCESS_INNER_INSTANCE`) where a previous release routed it to
/// the container's flow scope, so replicas would reach different variable
/// state for the same `CompleteJob`. The Raft leader marks an entry
/// `adhoc_script_tools` only while every member advertises this, every
/// replica applies the entry under its mark, an unmarked entry carrying a
/// script tool is refused before it is logged, a marked entry (or a snapshot
/// of a partition that ever deployed a script tool) never ships to a peer
/// that does not advertise it, and a marked entry carries `CLUSTER_VERSION`
/// 11, which a previous release refuses on log reload.
pub const FEATURE_ADHOC_SCRIPT_TOOLS: &str = "adhoc-script-tools-v1";
/// Reused definition on an identical redeployment (#3080): when every
/// process a deployment submits is a duplicate of its latest version, this
/// binary names the first reused definition on the `DeploymentCreated` record
/// (`reused_process_definition_key`). A previous release journals the record
/// without it, so replicas would journal different events for the same
/// command and their entry digest chains would diverge. The Raft leader marks
/// an entry `deployment_reused_definition` only while every member advertises
/// this, every replica applies the entry under its mark, a marked entry never
/// ships to a peer that does not advertise it, and it carries
/// `CLUSTER_VERSION` 13, which a previous release refuses on log reload.
pub const FEATURE_DEPLOYMENT_REUSED_DEFINITION: &str = "deployment-reused-definition-v1";
/// Ad-hoc container output mappings (#4222): an ad-hoc sub-process applies its
/// own `zeebe:output` mappings when it completes (after propagating its
/// `outputCollection`, as Camunda does), where a previous release drops them,
/// so replicas would reach different variable state for the same
/// `CompleteJob`. The Raft leader marks an entry `adhoc_container_outputs`
/// only while every member advertises this, every replica applies the entry
/// under its mark (an unmarked entry completes the container as before), a
/// marked entry never ships to a peer that does not advertise it, and it
/// carries `CLUSTER_VERSION` 22
/// (`nano_server_raft::raft::CLUSTER_VERSION_ADHOC_CONTAINER_OUTPUTS`), which a
/// previous release refuses on log reload.
pub const FEATURE_ADHOC_CONTAINER_OUTPUTS: &str = "adhoc-container-outputs-v1";
/// The generic one-way capability activation latch (#4237): this binary
/// decodes an entry's `activate_capabilities` list, journals the partition's
/// `CapabilitiesActivated` record, and from then on applies every entry under
/// each activated capability whatever a later entry's envelope says, so a
/// member that restarts or is unreachable no longer switches a fully upgraded
/// cluster back to the previous release's behaviour. The Raft leader
/// activates a capability only while every member advertises it AND this, an
/// activating entry never ships to a peer that does not advertise both, and
/// it carries `CLUSTER_VERSION` 23
/// (`nano_server_raft::raft::CLUSTER_VERSION_CAPABILITY_ACTIVATION`), which a
/// previous release refuses on log reload.
pub const FEATURE_CAPABILITY_ACTIVATION_LATCH: &str = "capability-activation-latch-v1";
/// Disk-pressure start admission (#2277): this binary honours an entry's
/// `start_admission_shed` stamp, withholding the engine-internal starts
/// (message starts, timer starts, routed start dispatches) of a command the
/// leader proposed under disk pressure. A previous release ignores the stamp
/// and would start them, so replicas would diverge: the Raft leader stamps an
/// entry only while every member advertises this, and a stamped entry never
/// ships to a peer that does not advertise it.
pub const FEATURE_START_ADMISSION_SHED: &str = "start-admission-shed-v1";

/// Process-instance history deletion (#1948): this binary decodes and applies
/// `Command::DeleteProcessInstanceHistory` / `Event::ProcessInstanceHistoryDeleted`.
/// An older binary cannot decode either, so a gateway proposes the command only
/// while every peer advertises this (ADR 0066 rolling-upgrade gate), and an
/// entry carrying it never ships to a peer that does not.
pub const FEATURE_PROCESS_INSTANCE_HISTORY_DELETION: &str = "process-instance-history-deletion-v1";

/// Decision-instance deletion forwarding (#2478): this binary decodes the
/// intra-cluster `DeleteDecisionInstance` frame, so a gateway whose local
/// replica of the owning partition is not the Raft leader forwards a
/// decision-instance deletion to the leader only while that leader
/// advertises this (ADR 0066); otherwise it answers 503.
pub const FEATURE_DECISION_INSTANCE_DELETION_FORWARD: &str =
    "decision-instance-deletion-forward-v1";

/// Instance-less create forwarding (#3680): this binary decodes the
/// intra-cluster `ForwardInstanceLessCreate` frame, so a gateway that leads
/// no partition (an observer, ADR 0072, or a voter leading nothing) forwards
/// a decision evaluation or conditional start evaluation to a partition
/// leader only while that leader advertises this (ADR 0066); otherwise it
/// answers a retryable 503.
pub const FEATURE_INSTANCE_LESS_CREATE_FORWARD: &str = "instance-less-create-forward-v1";

/// Forwarded evaluation dedupe (#3692): this binary honours the
/// `forwardId` / `recoverOnly` fields of `ForwardInstanceLessCreate`, so a
/// gateway whose forwarded evaluation timed out or lost its link after the
/// send recovers the committed outcome from this leader instead of
/// reporting an unknown outcome. A gateway only sends a recovery to a leader
/// advertising this; an older leader would apply it again.
pub const FEATURE_INSTANCE_LESS_CREATE_DEDUPE: &str = "instance-less-create-dedupe-v1";

/// Fenced by-key decision-evaluation resolution (#3140 review): on a
/// by-key `DeleteDecisionInstance` miss this binary proves its owned
/// partitions are applied through a leader-confirmed Raft position and its
/// read model is projected before answering 404. A gateway discovering the
/// holders of a rowless key asks a peer only while it advertises this; an
/// older peer's unfenced 404 could hide committed history, so it is a 503.
pub const FEATURE_FENCED_DECISION_KEY_RESOLUTION: &str = "fenced-decision-key-resolution-v1";

/// Process-definition suspension forwarding (#2179): this binary decodes the
/// intra-cluster `SetProcessDefinitionSuspension` frame, so a gateway that does
/// not own the deploy partition forwards a definition suspend/resume to the
/// owner only while the owner advertises this (ADR 0066); otherwise it answers
/// 503 naming the owner.
pub const FEATURE_PROCESS_DEFINITION_SUSPENSION_FORWARD: &str =
    "process-definition-suspension-forward-v1";

/// Cluster-wide definition-instance listing (#2205): this binary answers the
/// intra-cluster `ListDefinitionInstances` frame, so a gateway collects the
/// instances a definition suspend/resume with `includeProcessInstances`
/// changes from every node. A gateway fails such a request with 503 while any
/// peer does not advertise this, rather than silently skipping its instances.
pub const FEATURE_DEFINITION_INSTANCE_LISTING: &str = "definition-instance-listing-v1";

/// Resource deletion (#1954): this binary decodes and applies
/// `Command::DeleteResource` / `Event::ResourceDeleted` and answers the
/// intra-cluster `DeleteResource` forward frame. An older binary can decode
/// none of them, so a gateway deletes a resource only while every peer
/// advertises this (ADR 0066 rolling-upgrade gate), and an entry carrying the
/// command never ships to a peer that does not.
pub const FEATURE_RESOURCE_DELETION: &str = "resource-deletion-v1";

/// Staged deployment install units (#2387): this binary decodes and applies
/// an `InstallDeployment` batch whose `stage` is not `Publish` (entry version
/// 3, partition-install frame version 2). An older binary would publish such
/// a batch at once, so the reconciler stages an over-limit unit only while
/// every cluster member advertises this; below that upgrade boundary it
/// keeps the previous (unstaged, `Publish`-only) format, and an entry
/// carrying a staged batch never ships to a peer that does not advertise it.
pub const FEATURE_STAGED_DEPLOYMENT_INSTALL: &str = "staged-deployment-install-v1";
/// The durable deployment-install commit marker (#2423): this binary decodes
/// and applies the marker-published staged stages (`MarkedBegin`,
/// `MarkedContinue`, `MarkedCommit`; entry version 4, partition-install frame
/// version 3) and `Event::DeploymentInstallCommitted`. The reconciler
/// proposes a staged unit in that family only while every member advertises
/// this (else the legacy re-emitting family, bounded by one atomic journal
/// frame), and an entry carrying one never ships to a peer that does not.
pub const FEATURE_DEPLOYMENT_INSTALL_COMMIT_MARKER: &str = "deployment-install-commit-marker-v1";
/// Record fragmentation of staged deployment installs (#2420): this binary
/// decodes and applies an `InstallDeployment` batch carrying an
/// `InstallFragment` (entry version 5, partition-install frame version 4)
/// and `Event::DeploymentInstallFragmentStaged`. The reconciler fragments a
/// near-limit record only while every member advertises this, and an entry
/// carrying a fragment never ships to a peer that does not.
pub const FEATURE_DEPLOYMENT_INSTALL_FRAGMENT: &str = "deployment-install-fragment-v1";
/// The cross-partition start fence of resource deletion (#2279): this binary
/// decodes and applies `Command::FenceResourceDeletion` /
/// `Event::ResourceDeletionFenceChanged` and answers the intra-cluster
/// `ApplyResourceDeletionFence` frame, including the deletion attempt that
/// `Command::BeginResourceDeletion` opens on partition 0 and every fence and
/// release carries (#2447; inside the v0.16.0 upgrade boundary). A gateway deletes a resource only while
/// every peer advertises this too, and an entry carrying the command never
/// ships to a peer that does not.
pub const FEATURE_RESOURCE_DELETION_FENCE: &str = "resource-deletion-fence-v1";

/// The recorded `deleteHistory` cleanup intent of resource deletion (#2280):
/// this binary decodes and applies the `delete_history` flag on
/// `Command::DeleteResource` / `Event::ResourceDeleted`. An older binary
/// silently drops it and emits the legacy event, so its replica digest would
/// diverge from an upgraded one. A gateway records the intent only while every
/// peer advertises this, and an entry carrying it never ships to a peer that
/// does not.
pub const FEATURE_RESOURCE_DELETION_HISTORY_INTENT: &str = "resource-deletion-history-intent-v1";

/// Draining resource deletion (#3209, Camunda 8.10): this binary accepts a
/// deletion of a process definition with running instances, applies the
/// `Event::ResourceDeletionDraining` record and the
/// `Command::FinalizeResourceDeletion` command, and answers a re-delivered
/// copy of a deletion still draining with a refusal. An older binary rejects
/// the deletion instead (409) and decodes neither, so a gateway deletes a
/// resource only while every peer advertises this, and an entry carrying a
/// deletion or finalize never ships to a peer that does not.
pub const FEATURE_RESOURCE_DELETION_DRAIN: &str = "resource-deletion-drain-v1";

/// Deferred `deleteHistory` cleanup of a draining deletion (#3273, #3407):
/// this binary decodes and applies `Event::HistoryCleanupDeferral` and
/// `Command::CompleteDeferredHistoryCleanup`, so a `deleteHistory` deletion
/// of a process definition with running instances drains (Camunda 8.10)
/// and its history batch runs once every partition finalized the drain. An
/// older binary decodes neither, so a gateway drain-stamps a `deleteHistory`
/// deletion only while every peer advertises this (otherwise it keeps the
/// legacy 409 for live instances), and an entry carrying such a deletion or
/// completion never ships to a peer that does not.
pub const FEATURE_RESOURCE_DELETION_DEFERRED_HISTORY: &str =
    "resource-deletion-deferred-history-v1";

/// Cluster-wide history listing for `deleteHistory` (#2281): this binary
/// answers `ListDefinitionInstances { ended: true }` with every ended instance
/// of the definitions across its live read model and terminal archive, failing
/// rather than answering a partial list. A `deleteHistory` resource deletion is
/// rejected with 503 while any peer does not advertise this, so a batch never
/// reports completed while a peer's history remains.
pub const FEATURE_DEFINITION_HISTORY_LISTING: &str = "definition-history-listing-v1";

/// Raft-fenced history listing for `deleteHistory` (#2472): this binary's
/// `ListDefinitionInstances { ended: true }` answer first proves every
/// partition it owns is applied through a leader-confirmed Raft position, so
/// a lagging owner answers 503 instead of an incomplete 200. A
/// `deleteHistory` collection requires this from every peer: a peer that only
/// advertises [`FEATURE_DEFINITION_HISTORY_LISTING`] (an unfenced, older
/// listing) fails the collection closed during a rolling upgrade.
pub const FEATURE_FENCED_DEFINITION_HISTORY_LISTING: &str = "definition-history-listing-v2-fenced";

/// Cluster-wide decision history listing for `deleteHistory` of a decision
/// requirements definition (#2478 review): this binary answers
/// `ListDecisionRequirementsEvaluations` with every evaluation key of the DRD
/// its read model holds (live store and terminal archive), behind the
/// owned-partition Raft fence, failing rather than answering a partial list.
/// Evaluations run on any node, so a DRD `deleteHistory` batch is refused
/// (503) while any peer does not advertise this.
pub const FEATURE_DECISION_REQUIREMENTS_HISTORY_LISTING: &str =
    "decision-requirements-history-listing-v1";

/// REST parity owner reads (#3206 review): this binary answers
/// `GetByKey { kind: ProcessInstanceElementStatistics }` with the per-element
/// statistics of a process instance it owns, and `ListDecisionEvaluations`
/// with every decision evaluation key its read model holds (live store and
/// terminal archive) whose decision instances match a `DecisionInstanceFilter`,
/// behind the owned-partition Raft fence. An older binary decodes neither, so
/// a gateway forwards the statistics read, and collects a filtered
/// `DELETE_DECISION_INSTANCE` batch, only while the peer advertises this;
/// otherwise it fails closed rather than answering empty or partial.
pub const FEATURE_REST_PARITY_READS: &str = "rest-parity-reads-v1";

/// All-owners instance fact collection (#3282): this binary answers
/// `CollectInstanceFacts` with the facts its owned shards hold for a
/// statistics endpoint or a filter-based process-instance batch selection,
/// behind the owned-partition Raft fence. An older binary cannot decode the
/// frame, so a gateway serving such a request in a multi-owner cluster fails
/// closed while any peer does not advertise this, rather than answering from
/// its own shards only.
pub const FEATURE_CLUSTER_INSTANCE_COLLECTION: &str = "cluster-instance-collection-v1";

/// Failure variables on `FailJob` (#2614): this binary decodes and applies
/// the `variables` of `Command::FailJob` and of a forwarded FALCON `FailJob`
/// frame. An older binary ignores the field, so its replica would diverge and
/// a forward to it would acknowledge the failure without the write. A gateway
/// accepts a variables-bearing failure only while every peer advertises this,
/// an entry carrying one never ships to a peer that does not, and a forward
/// carrying one is never sent to a peer that does not.
pub const FEATURE_FAIL_JOB_VARIABLES: &str = "fail-job-variables-v1";

/// Engine-level identity (#2701, ADR 0071): this binary decodes
/// `Command::Identity` and `Event::IdentityChanged`. An older binary cannot
/// deserialize either, so an identity command is refused until every peer
/// advertises this, an entry or install carrying identity never ships to a
/// peer that does not, and once identity is used (initialized) a peer
/// without it can no longer join.
pub const FEATURE_IDENTITY: &str = "identity-v1";

/// The replicated authorization enforcement policy (#2827, ADR 0071 rule 4):
/// this binary decodes `IdentityCommand::SetEnforcementPolicy` and
/// `IdentityRecord::EnforcementPolicySet`. A previous identity-capable
/// release cannot, so the policy command is refused until every peer
/// advertises this, an entry or install carrying the policy never ships to a
/// peer that does not, and such an entry carries a cluster version a
/// previous release refuses on log reload (roll forward only).
///
/// `-v2` (#2828): this binary also ENFORCES the policy per command. v0.21–
/// v0.23 decode the policy but run no per-command check, so enabling
/// enforcement while one of them is a peer would let it apply an
/// unauthorized command its upgraded peers refuse, diverging their journals.
/// Every gate keyed on this constant (the policy command's readiness, the
/// outbound entry/install gate, peer admission once the policy is latched)
/// therefore excludes them.
///
/// `-v3` (#3455): this binary also reads policy-bearing entries stamped
/// `CLUSTER_VERSION_AUTHZ_ENFORCEMENT_POLICY_V2` and snapshots written at
/// snapshot format 11. v0.24.1 advertises `-v2` but refuses both, so the
/// gates exclude it too.
///
/// #3597: this binary also still WRITES the v0.24.1 stamp and snapshot
/// format until the partition's downgrade fence is applied, so it advertises `-v2`
/// ([`FEATURE_AUTHZ_ENFORCEMENT_POLICY_ENFORCE`]) as well: an enforcing
/// v0.24.1 cluster rolls onto it without losing quorum. Policy content
/// requires only `-v2`; `-v3` guards the #3455 stamp, and the one-way fence
/// (the replicated `FenceEnforcementPolicy`, snapshot format 12 and, once a
/// partition is fenced, peer admission) is keyed on
/// [`FEATURE_AUTHZ_ENFORCEMENT_POLICY_FENCE`]. It never advertises
/// `-v1` ([`RETIRED_FEATURE_AUTHZ_ENFORCEMENT_POLICY_DECODE`]): a v0.21–v0.24.0
/// leader requiring it would accept the policy it does not enforce.
pub const FEATURE_AUTHZ_ENFORCEMENT_POLICY: &str = "authz-enforcement-policy-v3";

/// The #3597 enforcement-policy downgrade fence: this binary decodes and
/// applies the replicated `FenceEnforcementPolicy` command and its
/// `EnforcementPolicyFenced` event. The #3455 release advertises `-v3`
/// ([`FEATURE_AUTHZ_ENFORCEMENT_POLICY`]) but decodes neither, so `-v3`
/// alone guards only the stamp and snapshot format: every fence gate (the
/// leader's emission, the entry's replication requirement and peer
/// admission once a partition is fenced) is keyed on this token instead. It
/// implies `-v3` ([`parse_features`]).
pub const FEATURE_AUTHZ_ENFORCEMENT_POLICY_FENCE: &str = "authz-enforcement-policy-fence-v1";

/// The #2828 enforcement-policy token: the peer enforces the policy per
/// command and reads the pre-#3455 policy stamp and snapshot format. What a
/// v0.24.1 peer advertises and its leader's gates require; this build
/// advertises it too (#3597) and requires it of a peer for policy content
/// until the partition is fenced. `-v3` implies it: [`parse_features`] adds
/// it for a peer advertising only `-v3` (a #3455 release).
pub const FEATURE_AUTHZ_ENFORCEMENT_POLICY_ENFORCE: &str = "authz-enforcement-policy-v2";

/// The guarded enforcement-policy command (#4091): this binary decodes and
/// applies `IdentityCommand::SetEnforcementPolicyGuarded`, which checks for a
/// reachable administrator on the state it applies to. An older binary
/// cannot deserialize the variant, so the guarded command is refused until
/// every peer advertises this, and an entry carrying it never ships to a
/// peer that does not.
pub const FEATURE_AUTHZ_ENFORCEMENT_POLICY_GUARD: &str = "authz-enforcement-policy-guard-v1";

/// Caller retention under enforcement (#3519): a leader on this binary never
/// strips a command's caller claims while the enforcement policy is in force
/// on its partition. An older leader may strip them, which makes the engine
/// skip the check, so a gateway leaves engine-checked commands to the engine
/// only once every peer advertises this, and from then on refuses links to a
/// peer that does not.
pub const FEATURE_AUTHZ_CALLER_RETENTION: &str = "authz-caller-retention-v1";

/// The pre-#2828 enforcement-policy token (decode only, no per-command
/// checks): what v0.21–v0.24.0 peers advertise and their leaders' gates
/// require. Neither advertised nor required by this build.
pub const RETIRED_FEATURE_AUTHZ_ENFORCEMENT_POLICY_DECODE: &str = "authz-enforcement-policy-v1";

/// Identity revisions (#2803): this binary decodes and folds partition 0's
/// identity revision on `Event::IdentityChanged`, `Command::Identity`'s
/// `stamp_revisions` and a synced state's revisions. An older
/// identity-capable binary drops them, so its replica (and digest chain)
/// would diverge: identity commands stamp revisions only while every peer
/// advertises this, and an entry or install carrying them never ships to a
/// peer that does not.
pub const FEATURE_IDENTITY_REVISION: &str = "identity-revision-v1";
/// Remote leader-quorum probe (#2863, #2925 review): this binary answers the
/// intra-cluster `ConfirmLeaderQuorum` frame. A follower's `getStatus` counts
/// a partition healthy only when its leader confirms a live majority through
/// this probe; a leader that does not advertise it is never probed, so the
/// follower fails closed (reports that partition as unconfirmed).
pub const FEATURE_LEADER_QUORUM_PROBE: &str = "leader-quorum-probe-v1";
/// Follower read index (#3529): this binary answers the intra-cluster
/// `RaftReadIndex` frame with a leader-confirmed read index while it leads
/// the partition. A router owner that is a Raft follower of its partition
/// (leadership moved by a failover) proves it is caught up through this
/// read index before it lists `deleteHistory` history; a leader that does
/// not advertise it is never asked, so the follower fails closed (503).
pub const FEATURE_RAFT_READ_INDEX: &str = "raft-read-index-v1";
/// Raft pre-vote (#4156): this binary answers the `PreVote` Raft RPC. A peer
/// that does not advertise it cannot decode one, so its answer counts as
/// granted, and the election goes on as it does without pre-vote.
pub const FEATURE_RAFT_PRE_VOTE: &str = "raft-pre-vote-v1";
/// Read-model peer requests (#4603): this binary answers the intra-cluster
/// `ReadModelPeer` frame: a voter's request for a copy of a complete read
/// model, and a client read forwarded to a voter that can answer it. A peer
/// that does not advertise it is never asked.
pub const FEATURE_READ_MODEL_PEER: &str = "read-model-peer-v1";
/// Definitions of consumed messages (#5302): this binary answers a
/// `ReadModelPeer` request for the process definitions that correlations of an
/// instance on its partitions were consumed under. A peer that does not
/// advertise it is never asked, and the rows that need its answer wait.
pub const FEATURE_CORRELATION_DEFINITIONS: &str = "correlation-definitions-v1";
/// Replica lineage report (#4684): this binary answers the intra-cluster
/// `ReplicaLineage` frame with how much of each partition it holds. A
/// leader-durable node asks before it leads; a peer that does not advertise
/// it counts as one that did not answer.
pub const FEATURE_REPLICA_LINEAGE: &str = "replica-lineage-v1";
/// Replica status report (#4888): this binary answers the intra-cluster
/// `ReplicaStatus` frame with the role and health of its own replicas, for the
/// peers' `GET /v2/topology`. A connected peer that does not advertise it is
/// listed there with its health unknown (`unhealthy`).
pub const FEATURE_REPLICA_STATUS: &str = "replica-status-v1";
/// The layout group (#4714, ADR 0076): this binary answers the intra-cluster
/// `LayoutGroup` frame. While a member does not advertise it, a fresh cluster
/// does not form the group; the partitions run as before.
pub const FEATURE_LAYOUT_GROUP: &str = "layout-group-v1";
/// Confirmed leadership hand-off (#3479 review): this binary, as the
/// returning owner, sends the intra-cluster `HandoffReserved` frame once it
/// has durably reserved the hand-off promotion epoch, and, as the incumbent,
/// transfers the vote only after receiving it. An incumbent declines a
/// hand-off to a requester that does not advertise this (safety over
/// availability: the vote is never moved on an unconfirmed reservation).
pub const FEATURE_HANDOFF_RESERVATION: &str = "handoff-reservation-v1";
/// Durable operator hand-back (#4673): this binary, as a returning voter with
/// a data directory, takes a promoted observer's vote onto a durable log in
/// every replication mode, and resumes it after a restart. The hand-back is
/// refused to a disk-backed voter that does not advertise this: it would
/// discard its log at its next restart.
pub const FEATURE_DURABLE_HAND_BACK: &str = "durable-hand-back-v1";
/// Sliced deployment installs (#3166): this binary reassembles the
/// intra-cluster `InstallDeploymentSlice` frames of an `InstallDeployment`
/// too large for one cluster WebSocket frame (the identity whole-state
/// sync). An oversized install is sliced only to a peer advertising this;
/// to any other it fails closed (the sender retries), never truncated.
pub const FEATURE_INSTALL_DEPLOYMENT_TRANSFER: &str = "install-deployment-transfer-v1";

/// Receive tasks (#2751): this binary decodes `ElementKind::ReceiveTask` in a
/// deployed process definition (deploy commands, `ProcessDeployed` install
/// records, snapshots). A previous release cannot deserialize the variant,
/// so a receive-task deployment is refused until every peer advertises this,
/// an entry or install carrying one never ships to a peer that does not,
/// such an entry carries `CLUSTER_VERSION` 9 (refused by a previous release
/// on log reload), and once a partition has applied or staged one a peer
/// without it can no longer join.
pub const FEATURE_RECEIVE_TASK: &str =
    nanobpmn_engine_core::model_capability::RECEIVE_TASK_CAPABILITY;

/// Camunda job priority (#4663): this binary resolves a job without a
/// declared priority to 0 (a previous release: 50), refuses an out-of-range
/// one instead of clamping it, and applies a priority update of an existing
/// job. Each decision is journalled in the job's record, so members that
/// decide differently would diverge. A partition therefore switches only when
/// it activates this capability through the generic one-way latch
/// ([`FEATURE_CAPABILITY_ACTIVATION_LATCH`]); an entry needs no mark of its
/// own, because a previous release refuses the activating entry (an unknown
/// name fails its decode closed). It is also the model-shape capability of an
/// ad-hoc tool that declares a priority.
pub const FEATURE_JOB_PRIORITY: &str =
    nanobpmn_engine_core::model_capability::JOB_PRIORITY_CAPABILITY;

/// Compensation inside an ad-hoc sub-process (#633): this binary decodes a
/// compensation-throw ad-hoc tool and replays the execution paths of a
/// container that takes part in compensation. Deploy admission, replication
/// and join gating follow from the model-capability registry (#2750).
pub const FEATURE_ADHOC_COMPENSATION: &str =
    nanobpmn_engine_core::model_capability::ADHOC_COMPENSATION_CAPABILITY;

/// Event sub-processes directly inside an ad-hoc sub-process (#4717): this
/// binary arms them with the container and keeps it open while one runs.
/// Gated through the model-capability registry like the features above.
pub const FEATURE_ADHOC_EVENT_SUBPROCESS: &str =
    nanobpmn_engine_core::model_capability::ADHOC_EVENT_SUBPROCESS_CAPABILITY;

/// Embedded sub-process tools of a nested ad-hoc container (#4729): this binary
/// resolves such a tool's flow scope to the nested container. Gated like
/// [`FEATURE_ADHOC_COMPENSATION`].
pub const FEATURE_NESTED_ADHOC_SUBPROCESS: &str =
    nanobpmn_engine_core::model_capability::NESTED_ADHOC_SUBPROCESS_CAPABILITY;

/// `end` execution listeners on a nested ad-hoc container (#4862): this binary
/// runs them before the container's result reaches its parent. Gated like
/// [`FEATURE_ADHOC_COMPENSATION`].
pub const FEATURE_NESTED_ADHOC_END_LISTENERS: &str =
    nanobpmn_engine_core::model_capability::NESTED_ADHOC_END_LISTENERS_CAPABILITY;

/// Paged collection frames (#3374): this binary answers a
/// `ListDefinitionInstances`, `ListDecisionRequirementsEvaluations` or
/// `ListDecisionEvaluations` frame carrying a `page` request with one
/// byte-bounded [`crate::collection_page::CollectionPage`], so an owner's
/// answer never exceeds the peer WebSocket message limit. An older binary
/// ignores `page` and answers the whole key array in one message, so a
/// gateway pages only peers advertising this.
pub const FEATURE_PAGED_COLLECTION: &str = "paged-collection-v1";

/// Cluster-wide usage metrics (#3278): this binary answers the intra-cluster
/// `QueryUsageMetrics` frame with the usage-ledger totals of the partitions it
/// owns. An older binary decodes no such frame, so a gateway serves
/// `getUsageMetrics` only while every peer advertises this; otherwise it fails
/// closed (500 — the Camunda `getUsageMetrics` contract defines no 503) rather
/// than reporting a partial count. It also gates journalling
/// `UserTaskAssigned::assigned_at`: a replicated entry stamps it only while
/// every member advertises this, so a mixed-version group keeps byte-identical
/// event digests (the assignment's usage is then reported incomplete).
pub const FEATURE_USAGE_METRICS: &str = nanobpmn_engine_core::USAGE_METRICS_CAPABILITY;

/// Paged instance-fact collection (#3411): this binary answers a
/// `CollectInstanceFacts` frame carrying a `page` request with one
/// byte-bounded [`crate::collection_page::FactPage`]. A binary advertising
/// only [`FEATURE_PAGED_COLLECTION`] predates it and answers the whole fact
/// array, so a gateway pages only peers advertising this.
pub const FEATURE_PAGED_INSTANCE_FACTS: &str = "paged-instance-facts-v1";

/// Synchronous message-correlation authorization (#3454): this binary
/// decodes `CorrelateMessage::synchronous_correlation` and the
/// `PublishMessage` frame's `synchronousCorrelation`, and authorizes such a
/// correlation against the process of what it matches
/// (`UPDATE_PROCESS_INSTANCE` / `CREATE_PROCESS_INSTANCE`) instead of
/// `MESSAGE:CREATE`. An older binary ignores the flag and would authorize the
/// same entry as a publication, diverging under an enforcing policy, so an
/// entry or frame carrying it never ships to a peer that does not advertise
/// this, and the gateway sets it only while every peer does.
pub const FEATURE_MESSAGE_CORRELATION_AUTHZ: &str = "message-correlation-authz-v1";

/// Canonical message-subscription process id (#3595): this binary records
/// `OpenMessageSubscription::process_id` on the canonical subscription and
/// authorizes a synchronous correlation matching it against that process. An
/// older binary drops the field, so its replica of the message partition
/// would fail closed to a wildcard grant where an upgraded one accepts a
/// process-scoped grant and diverge: the routing host carries the id only
/// while every peer advertises this, and an entry carrying it never ships to
/// a peer that does not.
pub const FEATURE_SUBSCRIPTION_PROCESS_ID: &str = "subscription-process-id-v1";

/// Replicated subscription-process-id envelope bit (#3927): this binary
/// decodes `ReplicatedCommand::subscription_process_id` and arms the engine's
/// routed-opening emission from it, never from local knowledge. A leader sets
/// the bit only while every member advertises this, so a binary that would
/// drop the field on decode (and re-encode its log without it) never receives
/// it, and every replica keeps the committed entry byte-identical.
pub const FEATURE_SUBSCRIPTION_PROCESS_ID_ENVELOPE: &str = "subscription-process-id-envelope-v1";

/// Fenced survivor instance reads (#4706 review): asked for a process instance
/// of a partition it does not own, this binary answers only from state it
/// proved current (its fenced replica engine, or proven promoted history). An
/// older promoted observer answers from its projection as it stands, which may
/// lag a committed resume, so a peer that does not advertise this is never
/// asked in the owner's place. Forwards to the owner itself do not need it.
pub const FEATURE_FENCED_INSTANCE_READ: &str = "fenced-instance-read-v1";

/// Release of an undelivered job activation (#4902): this binary answers the
/// intra-cluster `ReleaseJobActivation` frame. An older binary decodes no such
/// frame, so it is never sent to one: the job then waits for its lock timeout.
pub const FEATURE_JOB_ACTIVATION_RELEASE: &str = "job-activation-release-v1";

/// Shutdown of a gateway with forwarded `awaitCompletion` creates (#5138): this
/// binary answers them at once on the intra-cluster `EndCompletionWaits` frame.
/// An older binary decodes no such frame, so it is never sent to one: the
/// gateway then answers without the instance key.
pub const FEATURE_END_COMPLETION_WAITS: &str = "end-completion-waits-v1";

/// Every replicated-command feature this binary supports — the single source
/// of truth for what the handshake advertises.
pub const LOCAL_CLUSTER_FEATURES: &[&str] = &[
    FEATURE_REPLICATED_LENIENT_COMPLETION,
    FEATURE_CLUSTER_VARIABLES,
    FEATURE_GLOBAL_LISTENERS,
    FEATURE_CONFIG_DISTRIBUTION,
    FEATURE_EXPORTING_CONTROL,
    FEATURE_EXPORTING_REVISION,
    FEATURE_EXPORTING_SOFT_PAUSE,
    FEATURE_EXPORTING_REPLICA_STATUS,
    FEATURE_HISTORY_EXCHANGE,
    FEATURE_REPLICA_DIGEST,
    FEATURE_REPLICA_DIGEST_CUTOVER,
    FEATURE_TERMINAL_DEADLINES,
    FEATURE_CLUSTER_PUBLICATION_GATE,
    FEATURE_MESSAGE_BUFFERING,
    FEATURE_PEER_PUBLISH_BUFFERING,
    FEATURE_CANCEL_SUSPENDED_INSTANCE,
    FEATURE_MESSAGE_CORRELATION_ACK,
    FEATURE_MESSAGE_CORRELATION_ACK_V2,
    FEATURE_PROCESS_INSTANCE_HISTORY_DELETION,
    FEATURE_DECISION_INSTANCE_DELETION_FORWARD,
    FEATURE_FENCED_DECISION_KEY_RESOLUTION,
    FEATURE_EVENT_GATEWAY_RUNTIME,
    FEATURE_BOUNDARY_CANCELING_LISTENERS,
    FEATURE_PROCESS_DEFINITION_SUSPENSION_FORWARD,
    FEATURE_DEFINITION_INSTANCE_LISTING,
    FEATURE_RESOURCE_DELETION,
    FEATURE_STAGED_DEPLOYMENT_INSTALL,
    FEATURE_DEPLOYMENT_INSTALL_COMMIT_MARKER,
    FEATURE_DEPLOYMENT_INSTALL_FRAGMENT,
    FEATURE_RESOURCE_DELETION_FENCE,
    FEATURE_RESOURCE_DELETION_HISTORY_INTENT,
    FEATURE_RESOURCE_DELETION_DRAIN,
    FEATURE_RESOURCE_DELETION_DEFERRED_HISTORY,
    FEATURE_DEFINITION_HISTORY_LISTING,
    FEATURE_FENCED_DEFINITION_HISTORY_LISTING,
    FEATURE_DECISION_REQUIREMENTS_HISTORY_LISTING,
    FEATURE_REST_PARITY_READS,
    FEATURE_CLUSTER_INSTANCE_COLLECTION,
    FEATURE_START_DISPATCH_ACK,
    FEATURE_STORED_VALUE_BOUNDS,
    FEATURE_STORED_VALUE_BOUNDS_V2,
    FEATURE_FAIL_JOB_VARIABLES,
    FEATURE_FANOUT_BOUNDS,
    FEATURE_START_ADMISSION_SHED,
    FEATURE_IDENTITY,
    FEATURE_CALLER_ATTRIBUTION,
    FEATURE_AUTHZ_ENFORCEMENT_POLICY_ENFORCE,
    FEATURE_AUTHZ_ENFORCEMENT_POLICY,
    FEATURE_AUTHZ_ENFORCEMENT_POLICY_FENCE,
    FEATURE_AUTHZ_ENFORCEMENT_POLICY_GUARD,
    FEATURE_AUTHZ_CALLER_RETENTION,
    FEATURE_IDENTITY_REVISION,
    FEATURE_ADHOC_TOOL_BOUNDARIES,
    FEATURE_LEADER_QUORUM_PROBE,
    FEATURE_INSTALL_DEPLOYMENT_TRANSFER,
    FEATURE_ADHOC_SCRIPT_TOOLS,
    FEATURE_RECEIVE_TASK,
    FEATURE_FANOUT_BYTE_BOUNDS,
    FEATURE_DEPLOYMENT_REUSED_DEFINITION,
    FEATURE_ADHOC_CONTAINER_OUTPUTS,
    FEATURE_JOB_PRIORITY,
    FEATURE_CAPABILITY_ACTIVATION_LATCH,
    FEATURE_PAGED_COLLECTION,
    FEATURE_PAGED_INSTANCE_FACTS,
    FEATURE_INSTANCE_LESS_CREATE_FORWARD,
    FEATURE_FANOUT_TEARDOWN_CONTINUATIONS,
    FEATURE_SCOPE_TEARDOWN_STAGES,
    FEATURE_SCOPE_TEARDOWN_STAGE_CLEANUP,
    FEATURE_ADHOC_COMPLETION_WAIT,
    FEATURE_ADHOC_TERMINATED_TOOL_RELEASE,
    FEATURE_EVENT_SUBPROCESS_ENCLOSING_COMPENSATION,
    FEATURE_LISTENER_JOB_ERROR_REJECTION,
    FEATURE_ADHOC_CANCELLED_END_LISTENERS,
    FEATURE_ELEMENT_LIFECYCLE_INSTANTS,
    FEATURE_SIGNAL_OUTPUT_STAGING,
    FEATURE_RAFT_READ_INDEX,
    FEATURE_RAFT_PRE_VOTE,
    FEATURE_READ_MODEL_PEER,
    FEATURE_CORRELATION_DEFINITIONS,
    FEATURE_LAYOUT_GROUP,
    FEATURE_USAGE_METRICS,
    FEATURE_INSTANCE_LESS_CREATE_DEDUPE,
    FEATURE_HANDOFF_RESERVATION,
    FEATURE_DURABLE_HAND_BACK,
    FEATURE_MESSAGE_CORRELATION_AUTHZ,
    FEATURE_SUBSCRIPTION_PROCESS_ID,
    FEATURE_SUBSCRIPTION_PROCESS_ID_ENVELOPE,
    FEATURE_REPLICA_LINEAGE,
    FEATURE_REPLICA_STATUS,
    FEATURE_FENCED_INSTANCE_READ,
    FEATURE_JOB_ACTIVATION_RELEASE,
    FEATURE_END_COMPLETION_WAITS,
    FEATURE_ADHOC_COMPENSATION,
    FEATURE_ADHOC_EVENT_SUBPROCESS,
    FEATURE_NESTED_ADHOC_END_LISTENERS,
    FEATURE_NESTED_ADHOC_SUBPROCESS,
];

/// The [`CLUSTER_FEATURES_HEADER`] value this binary advertises.
pub fn local_features_header() -> String {
    features_header_without(&[])
}

/// [`local_features_header`] minus `withheld`: how a previous release that
/// lacks exactly those capabilities (but has every older one) answers the
/// handshake. Mixed-version tests use it to model a realistic old member
/// rather than a featureless pre-#1661 binary.
pub fn features_header_without(withheld: &[&str]) -> String {
    LOCAL_CLUSTER_FEATURES
        .iter()
        .filter(|f| !withheld.contains(f))
        .copied()
        .collect::<Vec<_>>()
        .join(",")
}

/// The [`CLUSTER_VERSION_HEADER`] value this binary advertises: the release
/// this binary was built from (`NANOBPM_VERSION`, stamped by
/// `nano-version-stamp` from the pushed tag in CI, `git describe` locally).
pub fn local_version_header() -> String {
    advertised_version().to_string()
}

fn advertised_version() -> &'static str {
    advertised_version_override().unwrap_or(env!("NANOBPM_VERSION"))
}

#[cfg(feature = "test-hooks")]
fn advertised_version_override() -> Option<&'static str> {
    ADVERTISED_VERSION_OVERRIDE
        .get()
        .and_then(|f| *f.lock().unwrap_or_else(|e| e.into_inner()))
}

#[cfg(not(feature = "test-hooks"))]
fn advertised_version_override() -> Option<&'static str> {
    None
}

/// Test hook (`test-hooks` feature only): the version this binary advertises
/// on the join handshake, replacing `NANOBPM_VERSION`. The gateway binary's
/// mixed-version join tests (#1702) set this to model a member running a
/// different release. Process-global; tests that set it must not run in
/// parallel with each other.
///
/// Accepts ANY version: tests derive versions from the upgrade-boundary
/// ledger, which grows with every release, so a fixed list of accepted
/// strings broke the v0.12.0 release PR.
#[cfg(feature = "test-hooks")]
pub fn set_advertised_version_override(version: Option<&'static str>) {
    let cell = ADVERTISED_VERSION_OVERRIDE.get_or_init(Default::default);
    *cell.lock().unwrap_or_else(|e| e.into_inner()) = version;
}

#[cfg(feature = "test-hooks")]
type VersionOverride = std::sync::Mutex<Option<&'static str>>;

#[cfg(feature = "test-hooks")]
static ADVERTISED_VERSION_OVERRIDE: std::sync::OnceLock<VersionOverride> =
    std::sync::OnceLock::new();

/// A determinism **upgrade boundary** (#1702): the release `version` is the
/// first carrying the ratified divergences `entries`, so no rolling upgrade
/// crosses it — every member must run a version on the SAME side of it.
/// Derived at build time from the previous-release divergence allowlist (see
/// `build.rs`); never hand-maintained.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UpgradeBoundary {
    /// The boundary release (`MAJOR.MINOR.PATCH`, no leading `v`): versions
    /// below it and at/above it must not share cluster membership.
    pub version: &'static str,
    /// The allowlist entries that make this release a boundary (operator
    /// context for the rejection message / release notes).
    pub entries: &'static [&'static str],
}

include!(concat!(env!("OUT_DIR"), "/upgrade_boundaries.rs"));

/// `vMAJOR.MINOR.PATCH` (leading `v` optional) as a comparable triple. A
/// version that is not a plain release tag (a local `git describe` build such
/// as `0.0.27-12-gdeadbee`, or `dev`) parses as `None` and never refuses a
/// join: only stamped release binaries enforce boundaries.
pub fn parse_release_triple(tag: &str) -> Option<(u64, u64, u64)> {
    let core = tag.trim().trim_start_matches('v');
    let mut parts = core.split('.').map(str::parse::<u64>);
    match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some(Ok(a)), Some(Ok(b)), Some(Ok(c)), None) => Some((a, b, c)),
        _ => None,
    }
}

/// The boundary `local_version` and `peer_version` straddle, if any: the
/// first declared boundary at or above the HIGHER of the two versions that
/// the LOWER sits below. `None` when either version is not a release tag.
fn straddled_boundary(local_version: &str, peer_version: &str) -> Option<&'static UpgradeBoundary> {
    let local = parse_release_triple(local_version)?;
    let peer = parse_release_triple(peer_version)?;
    if local == peer {
        return None;
    }
    let (low, high) = if local < peer {
        (local, peer)
    } else {
        (peer, local)
    };
    UPGRADE_BOUNDARIES.iter().find(|b| {
        parse_release_triple(b.version).is_some_and(|boundary| low < boundary && boundary <= high)
    })
}

/// Features a token implies (#3597): a peer advertising the left one
/// supports the right one too, even when an older binary did not advertise
/// it (the #3455 release advertises only `-v3`). Applied in order, so a
/// chain (fence ⇒ `-v3` ⇒ `-v2`) closes transitively.
const IMPLIED_FEATURES: &[(&str, &str)] = &[
    (
        FEATURE_AUTHZ_ENFORCEMENT_POLICY_FENCE,
        FEATURE_AUTHZ_ENFORCEMENT_POLICY,
    ),
    (
        FEATURE_AUTHZ_ENFORCEMENT_POLICY,
        FEATURE_AUTHZ_ENFORCEMENT_POLICY_ENFORCE,
    ),
];

/// Parses a [`CLUSTER_FEATURES_HEADER`] value into its feature tokens, plus
/// every token they imply ([`IMPLIED_FEATURES`]). An absent header (a
/// pre-#1661 binary) supports nothing.
pub fn parse_features(header: Option<&str>) -> Vec<String> {
    let mut features: Vec<String> = header
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|f| !f.is_empty())
        .map(str::to_string)
        .collect();
    for (token, implied) in IMPLIED_FEATURES {
        if features.iter().any(|f| f == token) && !features.iter().any(|f| f == implied) {
            features.push((*implied).to_string());
        }
    }
    features
}

/// Why a cluster join was refused.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JoinRejection {
    /// The peer runs with a different `NANOBPMN_PARTITIONS`.
    PartitionMismatch { local: u64, remote: u64 },
    /// The peer's partition header is not a positive integer.
    MalformedPartitions(String),
    /// The peer runs with a different `NANOBPMN_OBSERVERS` set (ADR 0072).
    /// Both lists are canonical (ascending node ids, `""` for none).
    ObserverMismatch { local: String, remote: String },
    /// The peer's observers header is not a comma-separated list of node ids.
    MalformedObservers(String),
    /// The cluster's replicated state already depends on a feature the peer's
    /// binary does not advertise (an incompatible, older binary).
    MissingFeature(&'static str),
    /// The two versions straddle a determinism **upgrade boundary** (#1702):
    /// the boundary release carries a ratified `upgrade-boundary` divergence,
    /// and Raft members re-execute committed commands (ADR 0066, "Rolling
    /// upgrade", option C), so mixed-version members would journal different
    /// events for the same command. No rolling upgrade across it — quiesce
    /// and upgrade all nodes together.
    UpgradeBoundary {
        /// This node's release version.
        local_version: String,
        /// The peer's release version (`unknown` when it sent no version
        /// header — a pre-#1702 binary, see [`check_join`]).
        peer_version: String,
        /// The boundary release the two versions straddle.
        boundary: &'static str,
    },
}

impl std::fmt::Display for JoinRejection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            JoinRejection::PartitionMismatch { local, remote } => write!(
                f,
                "cluster partition count mismatch: this node runs NANOBPMN_PARTITIONS={local}, \
                 the peer runs {remote}; every member must use the same value"
            ),
            JoinRejection::MalformedPartitions(raw) => {
                write!(f, "malformed {CLUSTER_PARTITIONS_HEADER} header {raw:?}")
            }
            JoinRejection::ObserverMismatch { local, remote } => write!(
                f,
                "cluster observer set mismatch: this node runs NANOBPMN_OBSERVERS={local:?}, \
                 the peer runs {remote:?}; every member must use the same value"
            ),
            JoinRejection::MalformedObservers(raw) => {
                write!(f, "malformed {CLUSTER_OBSERVERS_HEADER} header {raw:?}")
            }
            JoinRejection::MissingFeature(feature) => write!(
                f,
                "incompatible peer binary: the cluster's replicated state requires feature \
                 {feature:?}, which the peer does not advertise (upgrade the peer)"
            ),
            JoinRejection::UpgradeBoundary {
                local_version,
                peer_version,
                boundary,
            } => write!(
                f,
                "no rolling upgrade across determinism boundary v{boundary}: this node runs \
                 v{local_version}, the peer runs v{peer_version}; release v{boundary} carries a \
                 ratified determinism divergence (see the release notes), so a mixed-version \
                 cluster would disagree — quiesce the cluster and upgrade all nodes together"
            ),
        }
    }
}

impl std::error::Error for JoinRejection {}

/// Decides whether a peer presenting `partitions` / `features` / `version`
/// headers may join a node running `local_partitions` and `local_version`
/// whose replicated state requires `required_features`. A missing partition
/// header (pre-#1661 binary) is not itself a rejection; every required
/// feature must be advertised.
///
/// Upgrade boundary (#1702): when both versions are release tags and straddle
/// a declared [`UPGRADE_BOUNDARIES`] entry the join is refused. A MISSING
/// peer version (a pre-#1702 binary, which sends no version header) fails
/// CLOSED whenever the local version is a release tag and any boundary is
/// declared: nothing about the local release proves the versionless peer sits
/// on the same side of every boundary (a v0.0.27 peer is versionless whether
/// it dials v0.0.28 or v0.0.29), so compatibility cannot be established.
pub fn check_join(
    local_partitions: u64,
    partitions: Option<&str>,
    features: Option<&str>,
    required_features: &[&'static str],
    local_version: &str,
    peer_version: Option<&str>,
) -> Result<(), JoinRejection> {
    if let Some(raw) = partitions {
        let remote = raw
            .trim()
            .parse::<u64>()
            .ok()
            .filter(|n| *n >= 1)
            .ok_or_else(|| JoinRejection::MalformedPartitions(raw.to_string()))?;
        if remote != local_partitions {
            return Err(JoinRejection::PartitionMismatch {
                local: local_partitions,
                remote,
            });
        }
    }
    let advertised = parse_features(features);
    for required in required_features {
        if !advertised.iter().any(|f| f == required) {
            return Err(JoinRejection::MissingFeature(required));
        }
    }
    let boundary = match peer_version {
        Some(peer) => straddled_boundary(local_version, peer),
        // Fail closed: a versionless peer may sit below any declared
        // boundary. Report the newest boundary at/above the local release,
        // else the newest one overall.
        None => parse_release_triple(local_version).and_then(|local| {
            UPGRADE_BOUNDARIES
                .iter()
                .find(|b| parse_release_triple(b.version).is_some_and(|boundary| local <= boundary))
                .or_else(|| UPGRADE_BOUNDARIES.last())
        }),
    };
    if let Some(boundary) = boundary {
        return Err(JoinRejection::UpgradeBoundary {
            local_version: local_version.to_string(),
            peer_version: peer_version.unwrap_or("unknown").to_string(),
            boundary: boundary.version,
        });
    }
    Ok(())
}

/// Canonical form of an observers header: ascending, de-duplicated ids.
fn canonical_observers(raw: &str) -> Option<Vec<u32>> {
    let mut ids = Vec::new();
    for tok in raw.split(',').map(str::trim).filter(|t| !t.is_empty()) {
        ids.push(tok.parse::<u32>().ok()?);
    }
    ids.sort_unstable();
    ids.dedup();
    Some(ids)
}

/// Decides whether a peer presenting the observers header `remote` may join a
/// node whose canonical observer list is `local` (ADR 0072). A missing header
/// is a peer without observer support (pre-#3577) or one configured with none:
/// it is read as the empty set, so it joins an observer-less cluster (rolling
/// upgrade) and is refused by one that has observers — such a peer would place
/// partitions on the observers.
pub fn check_observers(local: &str, remote: Option<&str>) -> Result<(), JoinRejection> {
    let local_ids = canonical_observers(local).unwrap_or_default();
    let raw = remote.unwrap_or_default();
    let remote_ids = canonical_observers(raw)
        .ok_or_else(|| JoinRejection::MalformedObservers(raw.to_string()))?;
    if local_ids != remote_ids {
        let show = |ids: &[u32]| ids.iter().map(u32::to_string).collect::<Vec<_>>().join(",");
        return Err(JoinRejection::ObserverMismatch {
            local: show(&local_ids),
            remote: show(&remote_ids),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn observer_sets_must_agree() {
        assert_eq!(check_observers("", None), Ok(()));
        assert_eq!(check_observers("", Some("")), Ok(()));
        assert_eq!(check_observers("1,3", Some("3, 1")), Ok(()));
        assert_eq!(
            check_observers("3", None),
            Err(JoinRejection::ObserverMismatch {
                local: "3".into(),
                remote: String::new()
            }),
            "a peer without the header would place partitions on the observer"
        );
        assert!(matches!(
            check_observers("", Some("2")),
            Err(JoinRejection::ObserverMismatch { .. })
        ));
        assert_eq!(
            check_observers("", Some("x")),
            Err(JoinRejection::MalformedObservers("x".into()))
        );
        let msg = check_observers("1", Some("2")).unwrap_err().to_string();
        assert!(msg.contains("NANOBPMN_OBSERVERS"), "{msg}");
    }

    /// #2750: every model-shape capability the engine can require is
    /// advertised, so a deployment this binary admits never waits on itself.
    #[test]
    fn every_model_capability_is_advertised() {
        for cap in nanobpmn_engine_core::model_capability::MODEL_CAPABILITIES {
            assert!(
                LOCAL_CLUSTER_FEATURES.contains(cap),
                "{cap} is not advertised"
            );
        }
    }

    /// #2828 review: enforcing the policy is a distinct capability from
    /// decoding it. Released binaries advertise only the `-v1` token and run
    /// no per-command check, so the token every enforcement gate requires
    /// must differ from it; this binary still advertises `-v1` so an older
    /// leader that requires it admits this one during a rolling upgrade.
    #[test]
    fn enforcement_gate_excludes_decode_only_releases() {
        assert_ne!(
            FEATURE_AUTHZ_ENFORCEMENT_POLICY, RETIRED_FEATURE_AUTHZ_ENFORCEMENT_POLICY_DECODE,
            "a pre-#2828 peer would pass the enforcement gate"
        );
        assert_eq!(
            RETIRED_FEATURE_AUTHZ_ENFORCEMENT_POLICY_DECODE,
            "authz-enforcement-policy-v1"
        );
        assert!(LOCAL_CLUSTER_FEATURES.contains(&FEATURE_AUTHZ_ENFORCEMENT_POLICY));
    }

    /// #3455: v0.24.1 advertises `-v2` but cannot read the policy stamp and
    /// snapshot format 12, so the transition gates require `-v3`. #3597:
    /// this binary advertises `-v2` again (it writes the v0.24.1 stamp and
    /// format until the transition), so an enforcing v0.24.1 cluster admits
    /// it mid-roll; it never advertises `-v1`, which a non-enforcing leader
    /// would take as leave to accept the policy.
    #[test]
    fn enforcement_tokens_advertise_the_rolling_transition() {
        assert_eq!(
            FEATURE_AUTHZ_ENFORCEMENT_POLICY_ENFORCE,
            "authz-enforcement-policy-v2"
        );
        assert_ne!(
            FEATURE_AUTHZ_ENFORCEMENT_POLICY,
            FEATURE_AUTHZ_ENFORCEMENT_POLICY_ENFORCE
        );
        let advertised = parse_features(Some(&local_features_header()));
        for token in [
            FEATURE_AUTHZ_ENFORCEMENT_POLICY,
            FEATURE_AUTHZ_ENFORCEMENT_POLICY_ENFORCE,
        ] {
            assert!(LOCAL_CLUSTER_FEATURES.contains(&token), "{token}");
            assert!(advertised.iter().any(|f| f == token), "{token}");
        }
        assert!(!LOCAL_CLUSTER_FEATURES.contains(&RETIRED_FEATURE_AUTHZ_ENFORCEMENT_POLICY_DECODE));
    }

    /// #3597: `-v3` implies `-v2`, so a #3455 peer (which advertises only
    /// `-v3`) passes a `-v2` gate; `-v2` alone (v0.24.1) does not pass a
    /// `-v3` gate.
    #[test]
    fn the_v3_policy_token_implies_v2() {
        let v3_only = parse_features(Some("a,authz-enforcement-policy-v3"));
        assert!(
            v3_only
                .iter()
                .any(|f| f == FEATURE_AUTHZ_ENFORCEMENT_POLICY_ENFORCE)
        );
        let v2_only = parse_features(Some("authz-enforcement-policy-v2"));
        assert!(
            !v2_only
                .iter()
                .any(|f| f == FEATURE_AUTHZ_ENFORCEMENT_POLICY)
        );
        assert_eq!(
            parse_features(Some(
                "authz-enforcement-policy-v3,authz-enforcement-policy-v2"
            ))
            .len(),
            2
        );
    }

    /// #3597 review: the fence token is distinct from `-v3` (a #3455 peer
    /// advertises `-v3` but cannot decode the fence) and implies the whole
    /// chain, so a fence-capable peer passes every older policy gate.
    #[test]
    fn the_fence_token_is_distinct_and_implies_v3_and_v2() {
        assert_ne!(
            FEATURE_AUTHZ_ENFORCEMENT_POLICY_FENCE,
            FEATURE_AUTHZ_ENFORCEMENT_POLICY
        );
        assert!(LOCAL_CLUSTER_FEATURES.contains(&FEATURE_AUTHZ_ENFORCEMENT_POLICY_FENCE));
        let fence_only = parse_features(Some(FEATURE_AUTHZ_ENFORCEMENT_POLICY_FENCE));
        for token in [
            FEATURE_AUTHZ_ENFORCEMENT_POLICY,
            FEATURE_AUTHZ_ENFORCEMENT_POLICY_ENFORCE,
        ] {
            assert!(fence_only.iter().any(|f| f == token), "{token}");
        }
        let v3_only = parse_features(Some(FEATURE_AUTHZ_ENFORCEMENT_POLICY));
        assert!(
            !v3_only
                .iter()
                .any(|f| f == FEATURE_AUTHZ_ENFORCEMENT_POLICY_FENCE),
            "a #3455 peer must not pass a fence gate"
        );
    }

    /// #2471: a withholding header is the local one minus exactly the named
    /// features, so a modelled previous release keeps every older capability.
    #[test]
    fn features_header_without_drops_only_the_withheld_features() {
        assert_eq!(features_header_without(&[]), local_features_header());
        let header = features_header_without(&[FEATURE_STAGED_DEPLOYMENT_INSTALL]);
        let advertised = parse_features(Some(&header));
        assert!(
            !advertised
                .iter()
                .any(|a| a == FEATURE_STAGED_DEPLOYMENT_INSTALL)
        );
        for f in LOCAL_CLUSTER_FEATURES {
            if *f != FEATURE_STAGED_DEPLOYMENT_INSTALL {
                assert!(advertised.iter().any(|a| a == f), "{f} is still advertised");
            }
        }
    }

    #[test]
    fn matching_partitions_and_features_join() {
        let features = local_features_header();
        assert_eq!(
            check_join(
                4,
                Some("4"),
                Some(&features),
                &[FEATURE_REPLICATED_LENIENT_COMPLETION],
                "0.0.29",
                Some("0.0.29")
            ),
            Ok(())
        );
    }

    #[test]
    fn a_partition_count_mismatch_is_refused() {
        assert_eq!(
            check_join(
                4,
                Some("8"),
                Some(&local_features_header()),
                &[],
                "0.0.29",
                Some("0.0.29")
            ),
            Err(JoinRejection::PartitionMismatch {
                local: 4,
                remote: 8
            })
        );
        assert!(matches!(
            check_join(4, Some("zero"), None, &[], "0.0.29", Some("0.0.29")),
            Err(JoinRejection::MalformedPartitions(_))
        ));
        assert!(matches!(
            check_join(4, Some("0"), None, &[], "0.0.29", Some("0.0.29")),
            Err(JoinRejection::MalformedPartitions(_))
        ));
    }

    #[test]
    fn a_legacy_peer_joins_until_a_feature_is_required() {
        // A pre-#1661 binary sends no headers at all: admitted during a
        // rolling upgrade ...
        // (Version-compatible: the version rule is exercised separately.)
        assert_eq!(
            check_join(4, None, None, &[], "0.0.29", Some("0.0.29")),
            Ok(())
        );
        // ... but refused once the cluster's replicated state depends on a
        // command variant it cannot decode.
        assert_eq!(
            check_join(
                4,
                None,
                None,
                &[FEATURE_REPLICATED_LENIENT_COMPLETION],
                "0.0.29",
                Some("0.0.29")
            ),
            Err(JoinRejection::MissingFeature(
                FEATURE_REPLICATED_LENIENT_COMPLETION
            ))
        );
    }

    #[test]
    fn features_parse_tolerantly() {
        assert_eq!(parse_features(None), Vec::<String>::new());
        assert_eq!(parse_features(Some(" a, ,b ")), vec!["a", "b"]);
        assert_eq!(
            parse_features(Some(&local_features_header())),
            LOCAL_CLUSTER_FEATURES
                .iter()
                .map(|f| f.to_string())
                .collect::<Vec<_>>()
        );
    }

    // ---- #1702: determinism upgrade-boundary enforcement -----------------

    /// The checked-in allowlist declares `upgrade-boundary` entries introduced
    /// in `v0.0.28` (#1244 fork/join order, #1402 `GatewayRouteSelected`), so
    /// the derived boundary list names that release (the build fails if the
    /// append-only `upgrade-boundaries.json` ledger misses one of them).
    #[test]
    fn the_upgrade_boundaries_derive_from_the_allowlist() {
        assert!(
            !UPGRADE_BOUNDARIES.is_empty(),
            "the checked-in allowlist has upgrade-boundary entries; the derived table must not be empty"
        );
        let v0028 = UPGRADE_BOUNDARIES
            .iter()
            .find(|b| b.version == "0.0.28")
            .expect("the allowlist's v0.0.28 upgrade-boundary entries derive a boundary");
        assert!(
            v0028.entries.iter().any(|e| e.contains("#1244")),
            "the v0.0.28 boundary names its #1244 divergence entries: {v0028:?}"
        );
        assert!(
            v0028.entries.iter().any(|e| e.contains("#1402")),
            "the v0.0.28 boundary names its #1402 observational variant: {v0028:?}"
        );
        // Sorted ascending, so the FIRST boundary at/above a version is the
        // decisive one.
        let mut sorted = UPGRADE_BOUNDARIES.to_vec();
        sorted.sort_by(|a, b| {
            parse_release_triple(a.version)
                .zip(parse_release_triple(b.version))
                .map(|(a, b)| a.cmp(&b))
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        assert_eq!(sorted, UPGRADE_BOUNDARIES.to_vec());
    }

    /// #1702: a mixed-version join ACROSS a declared boundary is refused with
    /// a typed, operator-actionable error naming both versions and the
    /// boundary; a join within the same boundary region still succeeds.
    #[test]
    fn a_mixed_version_join_across_an_upgrade_boundary_is_refused() {
        let features = local_features_header();
        // New member (0.0.28, carries the #1244/#1402 behaviour) dials an
        // old member (0.0.27): refused, naming both versions and v0.0.28.
        let Err(rejection) =
            check_join(4, Some("4"), Some(&features), &[], "0.0.28", Some("0.0.27"))
        else {
            panic!("a join across the v0.0.28 boundary must be refused");
        };
        let JoinRejection::UpgradeBoundary {
            local_version,
            peer_version,
            boundary,
        } = &rejection
        else {
            panic!("the rejection is the typed upgrade-boundary error, got {rejection:?}");
        };
        assert_eq!(*boundary, "0.0.28");
        assert_eq!(
            (local_version.as_str(), peer_version.as_str()),
            ("0.0.28", "0.0.27")
        );
        // Operator-actionable: the message names both versions, the boundary,
        // and what to do (quiesce and upgrade all nodes).
        let msg = rejection.to_string();
        for needle in ["0.0.28", "0.0.27", "quiesce", "upgrade"] {
            assert!(msg.contains(needle), "the error names {needle:?}: {msg}");
        }
        // The symmetric direction (old dials new) is refused identically.
        assert!(matches!(
            check_join(4, Some("4"), Some(&features), &[], "0.0.27", Some("0.0.28")),
            Err(JoinRejection::UpgradeBoundary { boundary, .. }) if boundary == "0.0.28"
        ));
        // A join WITHIN the same boundary region still succeeds.
        assert_eq!(
            check_join(4, Some("4"), Some(&features), &[], "0.0.28", Some("0.0.28")),
            Ok(())
        );
        // Past the NEWEST declared boundary, two adjacent releases share a
        // region. Derived from the ledger (not a hard-coded pair) so a later
        // boundary — e.g. one declared at v0.0.29 — cannot stale this check.
        let newest = UPGRADE_BOUNDARIES
            .last()
            .and_then(|b| parse_release_triple(b.version))
            .expect("the ledger declares at least the v0.0.28 boundary");
        let past = format!("{}.{}.{}", newest.0, newest.1, newest.2 + 1);
        let past_next = format!("{}.{}.{}", newest.0, newest.1, newest.2 + 2);
        assert_eq!(
            check_join(4, Some("4"), Some(&features), &[], &past_next, Some(&past)),
            Ok(())
        );
        assert_eq!(
            check_join(4, Some("4"), Some(&features), &[], "0.0.26", Some("0.0.27")),
            Ok(())
        );
    }

    /// A pre-#1702 peer sends no version header, so its side of every
    /// boundary is unknown: a release-tagged node refuses it whether it is AT
    /// the boundary release or PAST it (a v0.0.27 peer is just as versionless
    /// when it dials v0.0.29). Only a non-release (dev) local build admits it.
    #[test]
    fn a_versionless_peer_is_refused_by_every_release() {
        let features = local_features_header();
        for local in ["0.0.27", "0.0.28", "0.0.29", "1.0.0"] {
            assert!(
                matches!(
                    check_join(4, Some("4"), Some(&features), &[], local, None),
                    Err(JoinRejection::UpgradeBoundary { ref peer_version, .. })
                        if peer_version == "unknown"
                ),
                "local {local} must refuse a versionless peer"
            );
        }
        assert_eq!(
            check_join(4, Some("4"), Some(&features), &[], "dev", None),
            Ok(())
        );
    }

    /// #1702 review: a boundary restricts joins across it FOREVER, not only
    /// between adjacent releases — v0.0.27 and v0.0.29 both advertise and
    /// still straddle v0.0.28.
    #[test]
    fn a_join_across_a_non_adjacent_boundary_is_refused() {
        let features = local_features_header();
        for (local, peer) in [
            ("0.0.29", "0.0.27"),
            ("0.0.27", "0.0.29"),
            ("1.2.3", "0.0.1"),
        ] {
            assert!(
                matches!(
                    check_join(4, Some("4"), Some(&features), &[], local, Some(peer)),
                    Err(JoinRejection::UpgradeBoundary { boundary, .. }) if boundary == "0.0.28"
                ),
                "{local} vs {peer}"
            );
        }
    }

    /// A version that is not a release tag (a local `git describe` build,
    /// e.g. `0.0.27-12-gdeadbee`) never refuses: dev builds are not
    /// deployable release members, and refusing them would break every local
    /// multi-node run.
    #[test]
    fn unparsable_versions_never_refuse() {
        let features = local_features_header();
        for (local, peer) in [
            ("0.0.27-12-gdeadbee", "0.0.28"),
            ("0.0.28", "0.0.27-12-gdeadbee"),
            ("dev", "0.0.28"),
        ] {
            assert_eq!(
                check_join(4, Some("4"), Some(&features), &[], local, Some(peer)),
                Ok(()),
                "{local} vs {peer}"
            );
        }
    }
}

#[cfg(test)]
mod peer_publish_buffering_tests {
    use super::*;

    /// #1943 review: buffered peer publication needs its own capability —
    /// `message-buffering-v1` was already advertised by binaries whose
    /// `PublishMessage` handler ignores the TTL / messageId frame fields.
    #[test]
    fn peer_publish_buffering_is_distinct_and_advertised() {
        assert_ne!(FEATURE_PEER_PUBLISH_BUFFERING, FEATURE_MESSAGE_BUFFERING);
        assert!(LOCAL_CLUSTER_FEATURES.contains(&FEATURE_PEER_PUBLISH_BUFFERING));
    }
}

#[cfg(test)]
mod advertised_features_tests {
    use super::*;

    /// #2925 review: a `FEATURE_*` capability declared but missing from
    /// [`LOCAL_CLUSTER_FEATURES`] is never advertised, so same-version peers
    /// treat each other as lacking it (`leader-quorum-probe-v1` made every
    /// follower's `/v2/status` 503). Guard the class: every `pub const
    /// FEATURE_*` declared in this module must be advertised.
    #[test]
    fn every_declared_feature_is_advertised() {
        let src = include_str!("cluster_join.rs");
        let mut declared = 0usize;
        let list_start = src
            .find("\npub const LOCAL_CLUSTER_FEATURES")
            .expect("LOCAL_CLUSTER_FEATURES declaration");
        let list = &src[list_start..];
        let list = &list[..list.find("];").expect("LOCAL_CLUSTER_FEATURES end")];
        let advertised: Vec<&str> = list
            .lines()
            .skip(1)
            .map(|l| l.trim().trim_end_matches(','))
            .collect();
        // Scan whole declarations (up to the terminating `;`), not lines:
        // rustfmt wraps a long one so its value sits on the next line.
        let mut rest = src;
        // Anchor at a line start so this test's own string literal is skipped.
        while let Some(at) = rest.find("\npub const FEATURE_") {
            let decl_start = &rest[at..];
            let end = decl_start
                .find(';')
                .expect("FEATURE_ declaration without `;`");
            let decl = &decl_start[..end];
            rest = &decl_start[end..];
            // Match by const name, not literal: a value may be derived from
            // another crate's const (e.g. FEATURE_RECEIVE_TASK).
            let name = decl["\npub const ".len()..]
                .split(':')
                .next()
                .unwrap_or_default()
                .trim();
            declared += 1;
            assert!(
                advertised.contains(&name),
                "feature {name} is declared but not in LOCAL_CLUSTER_FEATURES"
            );
        }
        assert!(declared > 0, "no FEATURE_ consts found; scanner is broken");
        assert!(LOCAL_CLUSTER_FEATURES.contains(&FEATURE_LEADER_QUORUM_PROBE));
    }
}
