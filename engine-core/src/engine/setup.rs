//! Engine construction, runtime feature flags, replay, and key minting.
//!
//! Extracted verbatim from `engine/mod.rs` (issue #1206, epic #1201 slice 5):
//! a private `impl Engine` block. Pure movement of whole methods; no logic
//! change.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use super::{Engine, MAX_CALL_ACTIVITY_DEPTH};
use crate::command::Command;
use crate::event::{DistributionTarget, Event};
use crate::state::{self, Key, State};

impl Engine {
    /// Creates an empty engine for the single-partition (id `0`) namespace.
    pub fn new() -> Self {
        Self::with_partition(0)
    }

    /// Creates an empty engine with an unbounded per-command fan-out
    /// (#2578), for in-process drivers that apply commands directly and run
    /// no tick loop to drain `ContinueFanout` continuations (the wasm
    /// `TestEngine`, simulators and replay harnesses). With the
    /// default bounded cap such a driver would silently stop a fan-out after
    /// its first chunk.
    pub fn new_unbounded_fanout() -> Self {
        let mut engine = Self::new();
        engine.unbound_fanout();
        engine
    }

    /// Lifts every fan-out bound (recipient cap AND emitted-bytes budget,
    /// #2578/#2584) on an existing engine — the single place a tickless
    /// driver unbounds fan-out, e.g. after [`Self::replay`] restored the
    /// bounded defaults. Adding a new fan-out bound here keeps every such
    /// driver in step (#2584 review).
    pub fn unbound_fanout(&mut self) {
        self.set_fanout_cap(usize::MAX);
        self.set_fanout_byte_budget(super::fanout::UNBOUNDED_FANOUT_BYTE_BUDGET);
    }

    /// The fan-out bounds the next command runs under: `(recipient cap,
    /// emitted-bytes budget)` (#2578/#2584). Lets drivers assert they are
    /// configured as intended.
    pub fn fanout_bounds(&self) -> (usize, u64) {
        (self.fanout_cap, self.fanout_byte_budget)
    }

    /// Creates an empty engine that mints keys in partition `partition_id`'s
    /// namespace. Every key it produces carries `partition_id` in its high bits
    /// (see [`crate::compose_key`]), so keys are globally unique across a set of
    /// partitions and route back to their owner via [`crate::partition_of`].
    ///
    /// Panics if `partition_id` exceeds [`crate::MAX_PARTITION_ID`].
    pub fn with_partition(partition_id: u64) -> Self {
        assert!(
            partition_id <= state::MAX_PARTITION_ID,
            "partition id {partition_id} exceeds MAX_PARTITION_ID {}",
            state::MAX_PARTITION_ID
        );
        Self {
            state: State::new(),
            spill_index: Default::default(),
            partition_id,
            next_local: 0,
            num_partitions: 1,
            now: 0,
            feel_env: crate::feel::EvalEnv::default(),
            start_dispatch_rr: 0,
            legacy_lenient_completion: false,
            terminal_deadline_stamps: BTreeMap::new(),
            stranded_watch: Default::default(),
            operation_reference: None,
            #[cfg(test)]
            user_task_scan_count: std::cell::Cell::new(0),
            #[cfg(test)]
            scope_scan_count: std::cell::Cell::new(0),
            #[cfg(test)]
            resource_scan_count: std::cell::Cell::new(0),
            #[cfg(test)]
            entries_examined: std::cell::Cell::new(0),
            #[cfg(test)]
            inject_backlog_scan: std::cell::Cell::new(false),
            #[cfg(test)]
            cascade_scan_count: std::cell::Cell::new(0),
            #[cfg(test)]
            buffer_scan_count: std::cell::Cell::new(0),
            track_dirty_vars: false,
            track_ended_vars: false,
            ended_vars: Vec::new(),
            retire_cursor: 0,
            dirty_vars: BTreeSet::new(),
            forgotten_vars: BTreeSet::new(),
            torn_down_scopes: BTreeSet::new(),
            esp_start_payloads: BTreeMap::new(),
            boundary_payloads: BTreeMap::new(),
            preapplied_signal_outputs: std::collections::BTreeSet::new(),
            committed_signal_outputs: BTreeMap::new(),
            signal_output_plan_cache: std::collections::BTreeMap::new(),
            #[cfg(test)]
            signal_output_plan_builds: std::cell::Cell::new(0),
            gateway_trigger_payloads: BTreeMap::new(),
            pending_timer_fires: VecDeque::new(),
            pending_signal_delivery: None,
            announced_terminating: BTreeSet::new(),
            conditional_index: None,
            timer_holds: BTreeSet::new(),
            buffer_scan_from: 0,
            pending_lock_releases: Vec::new(),
            deferred_drain_memo: (0, 0),
            deferred_drain_drops: 0,
            buffer_requeue: VecDeque::new(),
            pending_correlation_ack: None,
            remote_buffered_delivery: true,
            remote_backlog_scan_pending: false,
            defer_gate_follow_ons: false,
            inline_drain_finalize: true,
            remote_buffered_delivery_envelope: false,
            event_gateway_runtime_envelope: true,
            boundary_canceling_listeners_envelope: true,
            activations_this_run: BTreeMap::new(),
            budget_roots: BTreeMap::new(),
            message_start_budget_root: None,
            budget_scope: super::step_budget::BudgetScope::CallTree,
            input_bounds: crate::model::InputBounds::SharedEvalBudget,
            fanout_cap: super::fanout_budget::MAX_FANOUT_PER_COMMAND,
            fanout_cap_ceiling: usize::MAX,
            fanout_byte_budget_ceiling: u64::MAX,
            fanout_byte_budget: super::fanout::MAX_FANOUT_EMITTED_BYTES_PER_COMMAND,
            fanout_teardown_continuations: false,
            scope_teardown_stages: true,
            scope_teardown_stage_cleanup: true,
            adhoc_completion_waits: true,
            adhoc_terminated_tool_release: true,
            event_subprocess_enclosing_compensation: true,
            listener_job_error_rejection: true,
            adhoc_cancelled_end_listeners: true,
            element_lifecycle_instants: true,
            signal_output_staging: true,
            adhoc_tool_boundaries: true,
            adhoc_script_tools: true,
            deployment_reused_definition: true,
            adhoc_container_outputs: true,
            adhoc_container_outputs_envelope: false,
            capability_activation_envelope: Vec::new(),
            legacy_config_distribution: false,
            usage_assigned_at: true,
            camunda_job_priority: true,
            activation_budget: super::step_budget::MAX_ACTIVATIONS_PER_COMMAND,
            message_correlation_ack_v2_envelope: false,
            subscription_process_id_envelope: false,
            enforcement_policy_fence_inline: false,
            start_dispatch_ack_envelope: false,
            start_admission_shed: false,
            buffer_candidates: BTreeMap::new(),
            sweep_from: 0,
            drain_watch: Default::default(),
            scope_plans: Default::default(),
            #[cfg(test)]
            scope_plans_disabled: false,
            raft_applied: None,
        }
    }

    /// The process instance owning variable scope `scope_key` (the instance
    /// itself, or the instance holding that active element instance) — the
    /// same resolution `SetVariables` applies, exposed so a storage host can
    /// prepare the owner's call-activity chain before apply (#2104).
    pub fn variable_scope_owner(&self, scope_key: Key) -> Option<Key> {
        self.resolve_scope(scope_key)
    }

    /// The resource whose live instances this command's decision actually
    /// reads at this log position (#2447 review), or `None` when it reads
    /// none. Refines [`Command::live_instance_gate`]: a tombstoned or
    /// draining copy or finalize never reads it, and an inadmissible
    /// deciding `DeleteResource` is rejected before reading it, so the storage layer
    /// must not page in a cold witness for it, or an unreadable witness row
    /// would reject (and, under Raft apply, halt the replica on) a command
    /// that never looks at it.
    pub fn consulted_live_instance_gate(&self, command: &Command) -> Option<Key> {
        let resource_key = command.live_instance_gate()?;
        let tombstoned = self.state.deleted_resources.contains_key(&resource_key);
        let draining = self
            .state
            .draining_resource_deletions
            .contains_key(&resource_key);
        match command {
            // A finalize reads the count only while the deletion drains here
            // (#3209).
            Command::FinalizeResourceDeletion { .. } => {
                super::resource_deletion::finalize_consults_live(tombstoned, draining)
                    .then_some(resource_key)
            }
            // A copy reads it only on an untombstoned, not-yet-draining
            // partition (#3209).
            Command::DeleteResource {
                distributed: Some(_),
                ..
            } => (!tombstoned && !draining).then_some(resource_key),
            // An inadmissible or already-draining deciding entry is rejected
            // before the live count is read, so it consults no witness
            // either (#2447 review, #3209).
            Command::DeleteResource { attempt, .. } => {
                let held = self.state.deletion_fence_held_attempt(resource_key);
                let released = self.state.deletion_fence_released_attempt(resource_key);
                (tombstoned
                    || (!draining
                        && super::resource_deletion::decide_admitted(held, released, *attempt)))
                .then_some(resource_key)
            }
            // An unstamped (legacy) fence reads the count only when
            // `fence_step` could reject on it: a tombstoned, stale or
            // already-released attempt is a no-op whatever is live (#3209
            // review).
            Command::FenceResourceDeletion { attempt, drain, .. } => {
                let held = self.state.deletion_fence_held_attempt(resource_key);
                let released = self.state.deletion_fence_released_attempt(resource_key);
                super::resource_deletion::fence_consults_live(
                    tombstoned, held, released, *attempt, *drain,
                )
                .then_some(resource_key)
            }
            // An unstamped begin: an unknown or draining key is rejected
            // before the count is read; otherwise as for a fence of the
            // attempt it would mint.
            Command::BeginResourceDeletion { drain, .. } => {
                if !tombstoned
                    && (draining || self.state.deployed_resource_kind(resource_key).is_none())
                {
                    return None;
                }
                let held = self.state.deletion_fence_held_attempt(resource_key);
                let released = self.state.deletion_fence_released_attempt(resource_key);
                let attempt = super::resource_deletion::next_attempt(held, released);
                super::resource_deletion::fence_consults_live(
                    tombstoned, held, released, attempt, *drain,
                )
                .then_some(resource_key)
            }
            _ => Some(resource_key),
        }
    }

    /// Turns the inline finalize of a draining deletion on or off (#3209; see
    /// the field docs). A host that spills instances out of memory turns it
    /// off and proposes [`Command::FinalizeResourceDeletion`] instead.
    pub fn set_inline_drain_finalize(&mut self, enabled: bool) {
        self.inline_drain_finalize = enabled;
    }

    /// The draining deletions on this partition (#3209), for a host that
    /// proposes [`Command::FinalizeResourceDeletion`] for each.
    pub fn draining_resource_deletions(&self) -> Vec<Key> {
        self.state
            .draining_resource_deletions
            .keys()
            .copied()
            .collect()
    }

    /// Read-only access to the full engine state (useful for queries and tests).
    pub fn state(&self) -> &State {
        &self.state
    }

    /// The clock reading of the command currently being processed (the units the
    /// host supplies — Unix epoch ms on the server). The engine never reads a
    /// wall clock itself; this is the logical `now` the last `apply_command_at`
    /// set, used by hosts that need to compare a persisted deadline (e.g. a
    /// job's `retryBackOff`, #933) against the engine's clock.
    pub fn now(&self) -> u64 {
        self.now
    }

    /// Mutable access to the full engine state, for tests that need to simulate
    /// host-side effects the engine cannot perform on itself (e.g. aging a
    /// bounded-ledger entry out from under a live job).
    #[cfg(test)]
    pub(crate) fn state_mut(&mut self) -> &mut State {
        // Arbitrary direct mutation: the spill index cannot attribute it.
        self.spill_index.invalidate();
        self.drain_watch.forget_counts();
        self.forget_scope_plans();
        &mut self.state
    }

    /// Sets the cluster-wide partition count used to place message
    /// subscriptions (see [`crate::subscription_partition`]). Defaults to `1`
    /// (single-partition, every subscription local). A clustered host calls
    /// this with `NANOBPMN_PARTITIONS` right after construction/replay so the
    /// engine routes catch-event subscriptions to the partition owning their
    /// correlation key. Must be identical on every node and stable for the life
    /// of the cluster.
    pub fn set_num_partitions(&mut self, num_partitions: u64) {
        self.num_partitions = num_partitions.max(1);
    }

    /// Enables or disables ack-paced delivery of buffered messages to remote
    /// instances (#1949; see the field docs). A replicated host MUST set this
    /// from the replicated command envelope before every apply, never from
    /// local knowledge, so all replicas agree.
    ///
    /// One-way latch (#1949): once enabled — or once this partition has ever
    /// sent an ack-paced delivery — a later `false` (e.g. a peer transiently
    /// unreachable, so the cluster-wide capability probe fails) is ignored.
    /// Turning delivery back off mid-flight would strand deferred deliveries
    /// (the resume handshake would be skipped) and stop remote buffered
    /// delivery cluster-wide during an ordinary tolerated outage.
    ///
    /// The latch lives in durable state, set only by applying
    /// [`Event::RemoteBufferedDeliveryActivated`]: the first command that
    /// applies successfully under an enabling envelope records it, so BOTH a
    /// snapshot and journal replay restore the latch (a replica recovered
    /// from either agrees with one that applied the envelope live). On the
    /// first enabling envelope before the latch is recorded, every open remote
    /// subscription is offered its backlog on the next apply, so one that opened while the
    /// gate was closed does not wait for a new publication.
    pub fn set_remote_buffered_delivery(&mut self, enabled: bool) {
        self.remote_buffered_delivery_envelope = enabled;
        self.remote_buffered_delivery = enabled || self.remote_buffered_delivery_active();
        // The scan edge is derived from DURABLE state only (Copilot
        // r4700605219): an enabling envelope before the latch is journaled.
        // Never from the in-memory gate flag, whose default differs between a
        // live engine and one restored from a pre-activation snapshot.
        if enabled && !self.state.remote_buffered_delivery_latched {
            self.remote_backlog_scan_pending = true;
        }
    }

    /// Records the one-way activation latch (#1949) in the event log the
    /// first time a command applies under an enabling envelope.
    pub(super) fn emit_remote_buffered_delivery_activation(&mut self, log: &mut Vec<Event>) {
        if self.remote_buffered_delivery_envelope && !self.state.remote_buffered_delivery_latched {
            let partition = self.partition_id;
            self.emit(log, Event::RemoteBufferedDeliveryActivated { partition });
        }
    }

    /// Lowers the per-instance activation budget (#2301) so tests can drive a
    /// wait-free cycle into it quickly. Test-only (also exposed to downstream
    /// tests by the `test-hooks` feature, #2370): production always uses
    /// [`super::step_budget::MAX_ACTIVATIONS_PER_COMMAND`].
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn set_activation_budget_for_test(&mut self, budget: u32) {
        self.activation_budget = budget;
    }

    /// Sets the activation-budget semantics the NEXT commands are applied
    /// under (#2370; see [`super::BudgetScope`]). The Raft apply loop sets it
    /// from each replicated entry's stamp before applying it, so an entry a
    /// pre-#2370 leader wrote replays with per-instance budgets everywhere.
    pub fn set_budget_scope(&mut self, scope: super::BudgetScope) {
        self.budget_scope = scope;
    }

    /// Sets the per-command fan-out bound the NEXT commands are applied under
    /// (#2578; see [`super::MAX_FANOUT_PER_COMMAND`]). The Raft apply loop sets
    /// it from each replicated entry's stamp, so an entry a pre-#2578 leader
    /// wrote replays unbounded (`usize::MAX`) everywhere; tests lower it to
    /// exercise chunking at small scale.
    pub fn set_fanout_cap(&mut self, cap: usize) {
        // A zero cap would make collectors disagree with the kernel's
        // "zero means one" rule (#2578 review): normalise it once here.
        // The test ceiling lowers only a bounded cap: an unmarked entry
        // (`usize::MAX`, the previous release's behaviour) stays unbounded,
        // so a mixed-version test observes the real legacy semantics.
        self.fanout_cap = if cap == usize::MAX {
            cap
        } else {
            cap.max(1).min(self.fanout_cap_ceiling)
        };
    }

    /// Sets the emitted-bytes budget the NEXT commands' fan-out chunks are
    /// sized under (#2584; see
    /// [`super::MAX_FANOUT_EMITTED_BYTES_PER_COMMAND`]). The Raft apply loop
    /// sets it from each replicated entry's stamp, so an entry a pre-#2584
    /// leader wrote replays unbounded (`u64::MAX`) everywhere; tests lower it
    /// to exercise byte-bounded chunking at small scale.
    pub fn set_fanout_byte_budget(&mut self, budget: u64) {
        // The legacy marker keeps its meaning; only a bounded budget is
        // lowered by the test ceiling.
        self.fanout_byte_budget = if budget == super::fanout::LEGACY_FANOUT_BYTE_BUDGET {
            budget
        } else {
            budget.min(self.fanout_byte_budget_ceiling)
        };
    }

    /// Test-only: lowers every bounded fan-out byte budget this engine is
    /// later given (including the Raft apply loop's per-entry budget; the
    /// legacy unbounded marker stays), so a replicated test can split a
    /// teardown with a small model (#3558). Production never sets it.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn set_fanout_byte_budget_ceiling_for_test(&mut self, ceiling: u64) {
        self.fanout_byte_budget_ceiling = ceiling;
        self.set_fanout_byte_budget(self.fanout_byte_budget);
    }

    /// Enables (#3049) splitting an interrupting signal recipient's
    /// call-activity descendant teardown that alone exceeds the fan-out byte
    /// budget into chunked-cancel continuations, so no single command has to
    /// carry it — and (#3645) draining a released message-start lock's dead
    /// deferred-start prefix through `DeferredStartDrain` continuations, a
    /// budgeted slice per command. Off by default: it changes what a `BroadcastSignal` chunk
    /// emits, so a replicated host may enable it only for entries every
    /// replica applies the same way.
    pub fn set_fanout_teardown_continuations(&mut self, enabled: bool) {
        self.fanout_teardown_continuations = enabled;
    }

    /// Sets whether a same-instance scope teardown stages its containers'
    /// announcements within the byte budget (#3698). On by default; a
    /// replicated host sets it per command from the entry's mark, decided
    /// once by the leader, so every replica emits alike. Off, the starting
    /// command journals every container's `ElementTerminating` at once and
    /// call registrations re-record the teardown, as the previous release.
    pub fn set_scope_teardown_stages(&mut self, enabled: bool) {
        self.scope_teardown_stages = enabled;
    }

    /// Sets whether a scope teardown clears its spent announcement stages
    /// incrementally (#4055) without the partition having activated
    /// [`super::SCOPE_TEARDOWN_STAGE_CLEANUP_CAPABILITY`]. On by default: a
    /// host no other binary replicates has nobody to agree with, and its
    /// journal holds only records the previous release replays. A replicated
    /// host turns it off, so every replica switches on the activation latch.
    pub fn set_scope_teardown_stage_cleanup(&mut self, enabled: bool) {
        self.scope_teardown_stage_cleanup = enabled;
    }

    /// Sets whether every ad-hoc container waits for its running tools
    /// (#4779) without the partition having activated
    /// [`super::ADHOC_COMPLETION_WAIT_CAPABILITY`]. On by default; a
    /// replicated host turns it off, so every replica switches on the
    /// activation latch.
    pub fn set_adhoc_completion_waits(&mut self, enabled: bool) {
        self.adhoc_completion_waits = enabled;
    }

    /// Sets whether a modification releases the ad-hoc tools it terminates
    /// (#4761) without the partition having activated
    /// [`super::ADHOC_TERMINATED_TOOL_RELEASE_CAPABILITY`]. On by default; a
    /// replicated host turns it off, so every replica switches on the
    /// activation latch.
    pub fn set_adhoc_terminated_tool_release(&mut self, enabled: bool) {
        self.adhoc_terminated_tool_release = enabled;
    }

    /// Sets whether a compensation throw without an `activityRef` in an event
    /// sub-process also compensates the enclosing scope (#4798) without the
    /// partition having activated
    /// [`super::EVENT_SUBPROCESS_ENCLOSING_COMPENSATION_CAPABILITY`]. On by
    /// default; a replicated host turns it off, so every replica switches on
    /// the activation latch.
    pub fn set_event_subprocess_enclosing_compensation(&mut self, enabled: bool) {
        self.event_subprocess_enclosing_compensation = enabled;
    }

    /// Sets whether a BPMN error thrown from a listener job is rejected
    /// (#4839) without the partition having activated
    /// [`super::LISTENER_JOB_ERROR_REJECTION_CAPABILITY`]. On by default; a
    /// replicated host turns it off, so every replica switches on the
    /// activation latch.
    pub fn set_listener_job_error_rejection(&mut self, enabled: bool) {
        self.listener_job_error_rejection = enabled;
    }

    /// Sets whether an ad-hoc container that cancels its remaining instances
    /// runs its `end` listeners (#4853) without the partition having activated
    /// [`super::ADHOC_CANCELLED_END_LISTENERS_CAPABILITY`]. On by default; a
    /// replicated host turns it off, so every replica switches on the
    /// activation latch.
    pub fn set_adhoc_cancelled_end_listeners(&mut self, enabled: bool) {
        self.adhoc_cancelled_end_listeners = enabled;
    }

    /// Sets whether element lifecycle records carry their instant (#4906)
    /// without the partition having activated
    /// [`super::ELEMENT_LIFECYCLE_INSTANTS_CAPABILITY`]. On by default; a
    /// replicated host turns it off, so every replica switches on the
    /// activation latch.
    pub fn set_element_lifecycle_instants(&mut self, enabled: bool) {
        self.element_lifecycle_instants = enabled;
    }

    /// Sets whether a byte-bounded broadcast may stage an oversized signal
    /// recipient's output across commands (#3611, #4052). On by default; a
    /// replicated host sets it per command from the entry's mark, decided
    /// once by the leader (`true` only while every member advertises
    /// `signal-output-staging-v1`), so every replica emits alike. Off, and
    /// unless the partition already staged an output
    /// ([`Self::signal_output_staging_required`]), the recipient is
    /// delivered whole in one command, as the previous release.
    pub fn set_signal_output_staging(&mut self, enabled: bool) {
        self.signal_output_staging = enabled;
    }

    /// Whether the next command may stage signal recipient output (see
    /// [`Self::set_signal_output_staging`]).
    pub fn signal_output_staging(&self) -> bool {
        self.signal_output_staging
    }

    /// Whether this partition's retained log/snapshot depends on
    /// `signal-output-staging-v1` (#4052): a `SignalOutputStaged` was ever
    /// journaled here, which a pre-#3611 peer cannot decode. One-way.
    pub fn signal_output_staging_required(&self) -> bool {
        self.state.signal_output_staging_required()
    }

    /// Whether the next command stages scope-teardown announcements (see
    /// [`Self::set_scope_teardown_stages`]).
    pub fn scope_teardown_stages(&self) -> bool {
        self.scope_teardown_stages
    }

    /// Whether this partition's retained log/snapshot depends on
    /// `scope-teardown-stages-v1` (#3698): a scope teardown was recorded
    /// under the staged semantics here, so pending continuations may hold
    /// announcement stages a pre-#3698 peer would misread. One-way.
    pub fn scope_teardown_stages_required(&self) -> bool {
        self.state.scope_teardown_staged
    }

    /// Whether the next command runs the #3049 fan-out teardown
    /// continuations (see [`Self::set_fanout_teardown_continuations`]).
    pub fn fanout_teardown_continuations(&self) -> bool {
        self.fanout_teardown_continuations
    }

    /// Test-only: lowers every bounded fan-out cap this engine is later given
    /// (including the Raft apply loop's per-entry cap; an unbounded cap
    /// stays unbounded), so a replicated test
    /// can chunk with a handful of records (#2578). Production never sets it.
    #[cfg(any(test, feature = "test-hooks"))]
    #[doc(hidden)]
    pub fn set_fanout_cap_ceiling_for_test(&mut self, ceiling: usize) {
        self.fanout_cap_ceiling = ceiling.max(1);
        self.fanout_cap = self.fanout_cap.min(self.fanout_cap_ceiling);
    }

    /// Sets the input bounds the NEXT commands are applied under (#2390; see
    /// [`crate::model::InputBounds`]). The Raft apply loop sets it from each
    /// replicated entry before applying it, so an entry written before every
    /// member supported the bounds replays with the legacy limits everywhere.
    pub fn set_input_bounds(&mut self, bounds: crate::model::InputBounds) {
        self.input_bounds = bounds;
    }

    /// The input bounds commands are currently applied under (#2390).
    pub fn input_bounds(&self) -> crate::model::InputBounds {
        self.input_bounds
    }

    /// The activation-budget semantics commands are currently applied under.
    pub fn budget_scope(&self) -> super::BudgetScope {
        self.budget_scope
    }

    /// Sets whether the NEXT commands run the #632 ad-hoc tool-boundary
    /// semantics (`CLUSTER_VERSION` 8). The Raft apply loop sets it from each
    /// replicated entry's mark, so an entry written before every member
    /// supports the semantics applies exactly as the previous release did on
    /// every replica. Defaults to `true` (the current semantics).
    pub fn set_adhoc_tool_boundaries(&mut self, enabled: bool) {
        self.adhoc_tool_boundaries = enabled;
    }

    /// Whether commands currently run the #632 ad-hoc tool-boundary semantics
    /// (see [`Self::set_adhoc_tool_boundaries`]).
    pub fn adhoc_tool_boundaries(&self) -> bool {
        self.adhoc_tool_boundaries
    }

    /// Sets whether the NEXT commands run the #2906 ad-hoc script-tool
    /// semantics (`CLUSTER_VERSION` 9): script-task tool deployments are
    /// accepted and an ad-hoc tool's job result lands in the tool's own
    /// scope. The Raft apply loop sets it from each replicated entry's mark,
    /// so an entry written before every member supports the semantics applies
    /// exactly as the previous release did on every replica. Defaults to
    /// `true` (the current semantics).
    pub fn set_adhoc_script_tools(&mut self, enabled: bool) {
        self.adhoc_script_tools = enabled;
    }

    /// Whether commands currently run the #2906 ad-hoc script-tool semantics
    /// (see [`Self::set_adhoc_script_tools`]).
    pub fn adhoc_script_tools(&self) -> bool {
        self.adhoc_script_tools
    }

    /// Sets whether the NEXT commands name the reused definition on an
    /// all-duplicate deployment's `DeploymentCreated` (#3080,
    /// `CLUSTER_VERSION` 13). The Raft apply loop sets it from each
    /// replicated entry's mark, so an entry written before every member
    /// supports it journals exactly as the previous release did on every
    /// replica. Defaults to `true` (the current semantics).
    pub fn set_deployment_reused_definition(&mut self, enabled: bool) {
        self.deployment_reused_definition = enabled;
    }

    /// Whether commands currently name the reused definition (see
    /// [`Self::set_deployment_reused_definition`]).
    pub fn deployment_reused_definition(&self) -> bool {
        self.deployment_reused_definition
    }

    /// Sets whether the NEXT commands apply an ad-hoc sub-process's own
    /// `zeebe:output` mappings when it completes (#4222, `CLUSTER_VERSION`
    /// 22). The Raft apply loop sets it from each replicated entry's mark, so
    /// an entry written before every member supports it journals exactly as
    /// the previous release did on every replica. Defaults to `true` (the
    /// current semantics).
    ///
    /// A local (non-replicated) setting: it never records the partition's
    /// activation latch. The Raft apply loop uses
    /// [`Self::set_adhoc_container_outputs_envelope`] instead.
    pub fn set_adhoc_container_outputs(&mut self, enabled: bool) {
        self.adhoc_container_outputs = enabled;
        self.adhoc_container_outputs_envelope = false;
    }

    /// Sets, for the NEXT applied command, the replicated envelope's
    /// `adhoc_container_outputs` mark (#4222, `CLUSTER_VERSION` 22): `true`
    /// only once the leader confirmed that EVERY member applies ad-hoc
    /// container output mappings. One-way latch, committed through the Raft
    /// log: the first command applied under a marked envelope records
    /// [`Event::AdhocContainerOutputsActivated`], and from then on every
    /// completing ad-hoc sub-process applies its mappings even when a later
    /// entry is unmarked (the leader saw a member restart or go unreachable,
    /// or a new leader has not yet learnt its peers' capabilities). Before
    /// the latch an unmarked entry completes the container exactly as the
    /// previous release did, so a mixed-version cluster agrees.
    pub fn set_adhoc_container_outputs_envelope(&mut self, marked: bool) {
        self.adhoc_container_outputs = marked;
        self.adhoc_container_outputs_envelope = marked;
    }

    /// Whether commands currently apply ad-hoc container output mappings:
    /// the per-command setting ([`Self::set_adhoc_container_outputs`],
    /// [`Self::set_adhoc_container_outputs_envelope`]) or the partition's
    /// durable activation latch (#4222).
    pub fn adhoc_container_outputs(&self) -> bool {
        self.adhoc_container_outputs || self.state.adhoc_container_outputs_latched
    }

    /// Whether this partition recorded the one-way
    /// `adhoc-container-outputs-v1` activation latch (#4222): its log and
    /// snapshots then depend on the capability, so every peer must have it.
    pub fn adhoc_container_outputs_latched(&self) -> bool {
        self.state.adhoc_container_outputs_latched
    }

    /// Records the one-time `adhoc-container-outputs-v1` activation latch
    /// (#4222) on the first command applied under a marked envelope.
    pub(super) fn emit_adhoc_container_outputs_activation(&mut self, log: &mut Vec<Event>) {
        if self.adhoc_container_outputs_envelope && !self.state.adhoc_container_outputs_latched {
            let partition = self.partition_id;
            self.emit(log, Event::AdhocContainerOutputsActivated { partition });
        }
    }

    /// Sets, for the NEXT applied command, the capabilities its replicated
    /// envelope activates (#4237, `CLUSTER_VERSION` 23): non-empty only once
    /// the leader confirmed that EVERY member advertises each of them and
    /// the generic activation latch. The first command applied under it
    /// records [`Event::CapabilitiesActivated`] for the names not yet
    /// activated; from then on [`Self::capability_activated`] answers `true`
    /// for them whatever a later envelope says. The engine treats the names
    /// as opaque: the host validates them.
    pub fn set_capability_activation_envelope(&mut self, features: Vec<String>) {
        self.capability_activation_envelope = features;
    }

    /// Whether this partition durably activated `feature` through the
    /// generic one-way latch (#4237).
    pub fn capability_activated(&self, feature: &str) -> bool {
        self.state.activated_capabilities.contains(feature)
    }

    /// Every capability this partition durably activated (#4237): its log
    /// and snapshots then depend on them, so every peer must have them.
    pub fn activated_capabilities(&self) -> &crate::shared_map::SharedSet<String> {
        &self.state.activated_capabilities
    }

    /// Records the generic activation latch (#4237) for the envelope's
    /// capabilities that are not yet activated, once, on the first command
    /// applied under it. Sorted and deduplicated, so every replica journals
    /// the same record.
    pub(super) fn emit_capability_activation(&mut self, log: &mut Vec<Event>) {
        let mut features: Vec<String> = Vec::new();
        for feature in &self.capability_activation_envelope {
            if !self.state.activated_capabilities.contains(feature) && !features.contains(feature) {
                features.push(feature.clone());
            }
        }
        self.capability_activation_envelope.clear();
        if features.is_empty() {
            return;
        }
        features.sort();
        let partition = self.partition_id;
        self.emit(
            log,
            Event::CapabilitiesActivated {
                partition,
                features,
                activated_at: Some(self.now),
            },
        );
    }

    /// Sets whether the NEXT cluster-variable / global-task-listener
    /// commands run the ordered configuration-distribution semantics (#3606,
    /// #3733): an authoritative write is stamped with a revision and records
    /// a pending distribution, and a distributed copy is applied only when
    /// newer. `false` runs the previous release's semantics bit-for-bit
    /// (revision `0`, no pending distribution, last-writer-wins copies), so
    /// an entry an older leader wrote — or a retained legacy entry replayed
    /// from the Raft log — journals identically on every replica. The Raft
    /// apply loop sets it from each replicated entry's mark. Defaults to
    /// `true` (the current semantics).
    pub fn set_config_distribution(&mut self, enabled: bool) {
        self.legacy_config_distribution = !enabled;
    }

    /// Whether configuration commands currently run the ordered
    /// distribution semantics (see [`Self::set_config_distribution`]).
    pub fn config_distribution(&self) -> bool {
        !self.legacy_config_distribution
    }

    /// Sets whether the NEXT commands stamp `UserTaskAssigned::assigned_at`
    /// (#3278). The Raft apply loop sets it from each replicated entry's
    /// `usage_assigned_at` mark, which the leader sets only once every member
    /// advertises the capability, so a mixed-version group journals the
    /// legacy (timestamp-free) assignment bytes on every replica. Defaults to
    /// `true`.
    pub fn set_usage_assigned_at(&mut self, enabled: bool) {
        self.usage_assigned_at = enabled;
    }

    /// Allows Camunda job-priority resolution (#4663) without the partition's
    /// `job-priority-v1` activation latch. The Raft apply loop passes `false`,
    /// so replicas on different releases mint the same jobs until every member
    /// supports it; the latch then turns it on for good.
    pub fn set_camunda_job_priority(&mut self, enabled: bool) {
        self.camunda_job_priority = enabled;
    }

    /// The `assigned_at` a `UserTaskAssigned` emitted now carries (#3278):
    /// the command's clock reading, or `0` ("unknown", the legacy encoding)
    /// while [`Self::set_usage_assigned_at`] is off. A gated stamp is never
    /// `0`: at engine clock 0 it reads `1`, so it cannot collide with the
    /// legacy "untimed" sentinel. 1 ms stays in the same usage bucket as 0.
    pub(crate) fn assignment_instant(&self) -> u64 {
        if self.usage_assigned_at {
            self.now.max(1)
        } else {
            0
        }
    }

    /// Whether this partition's retained log/snapshot depends on
    /// `adhoc-script-tools-v1` (#2906): a script-task ad-hoc tool definition
    /// was ever deployed or staged here, so a snapshot carries a tool kind a
    /// pre-#2906 peer cannot decode. One-way.
    pub fn adhoc_script_tools_required(&self) -> bool {
        self.state.adhoc_script_tools_latched
    }

    /// Whether this partition's retained log/snapshot depends on
    /// `fanout-teardown-continuations-v1` (#3558): a forced teardown
    /// continuation was ever recorded here, so a snapshot carries a
    /// `forced` flag a pre-#3049 peer would silently drop. One-way.
    pub fn fanout_teardown_continuations_required(&self) -> bool {
        self.state.fanout_teardown_latched
    }

    /// Sets the replicated envelope's `event-gateway-runtime-v1` bit (#2004).
    /// A replicated host MUST set this from the replicated command envelope
    /// before every apply (decided once by the proposing leader: `true` only
    /// while every member advertises the capability), never from local
    /// knowledge, so all replicas agree. It only ENABLES recording the
    /// one-way latch ([`Event::EventGatewayRuntimeActivated`]); once latched,
    /// a later `false` is ignored — the durable latch decides the runtime.
    pub fn set_event_gateway_runtime(&mut self, enabled: bool) {
        self.event_gateway_runtime_envelope = enabled;
    }

    /// Sets the replicated envelope's `boundary-canceling-listeners-v1` bit
    /// (#3464). A replicated host MUST set this from the replicated command
    /// envelope before every apply (decided once by the proposing leader:
    /// `true` only while every member advertises the capability), never from
    /// local knowledge, so all replicas agree. It only ENABLES recording the
    /// one-way latch ([`Event::BoundaryCancelingListenersActivated`]); once
    /// latched, a later `false` is ignored.
    pub fn set_boundary_canceling_listeners(&mut self, enabled: bool) {
        self.boundary_canceling_listeners_envelope = enabled;
    }

    /// Whether the `boundary-canceling-listeners-v1` latch (#3464) is
    /// recorded on this partition: interrupting timer boundaries run the
    /// `canceling` listeners of the resting user tasks they interrupt, and
    /// the retained log/snapshot depends on the capability. One-way.
    pub fn boundary_canceling_listeners_required(&self) -> bool {
        self.state.boundary_canceling_listeners_latched
    }

    /// Whether the `event-gateway-runtime-v1` latch (#2004) is recorded on
    /// this partition: event-based gateways run the gateway-owned trigger
    /// path, and the retained log/snapshot depends on the capability.
    pub fn event_gateway_runtime_latched(&self) -> bool {
        self.state.event_gateway_runtime_latched
    }

    /// Decides which event-based gateway runtime an activation uses (#2004)
    /// and, on the first new-runtime activation, returns the latch record to
    /// journal ahead of it. Latched → new path. Not latched → the new path
    /// (latching now) only when the envelope enables the capability AND no
    /// legacy race state is left on the partition and no other legacy gateway
    /// is still in flight (it would arm a race on completion), so a latched
    /// log never holds legacy race state (which a latched load refuses). Otherwise the
    /// legacy #1676 race path, exactly as before the capability existed.
    pub(super) fn event_gateway_runtime_decision(&self, activating: Key) -> (bool, Option<Event>) {
        if self.state.event_gateway_runtime_latched {
            return (true, None);
        }
        if self.event_gateway_runtime_envelope
            && self.state.legacy_event_gateway_race_instances().is_empty()
            && !self.state.legacy_event_gateway_in_flight(activating)
        {
            let partition = self.partition_id;
            return (
                true,
                Some(Event::EventGatewayRuntimeActivated { partition }),
            );
        }
        (false, None)
    }

    /// Whether this partition's retained log/snapshot depends on
    /// `message-correlation-ack-v1` (#1949): the activation latch is recorded
    /// (later disabled envelopes are ignored, so a legacy peer would diverge)
    /// or an ack-paced delivery was ever sent. One-way.
    pub fn message_correlation_ack_required(&self) -> bool {
        self.remote_buffered_delivery_active()
    }

    /// The effective gate: the envelope's setting OR the durable decision,
    /// re-derived at every use so capability usage recorded by an apply
    /// mid-envelope (e.g. this partition answering a paced delivery, Copilot
    /// r4702895398) opens the gate at once, not only at the next envelope.
    pub(super) fn remote_buffered_delivery_gate(&self) -> bool {
        self.remote_buffered_delivery || self.remote_buffered_delivery_active()
    }

    /// The durable gate decision: latched on, or ack-paced delivery used.
    pub(super) fn remote_buffered_delivery_active(&self) -> bool {
        self.state.remote_buffered_delivery_latched || self.message_correlation_ack_ever_used()
    }

    /// Whether this partition has EVER sent an ack-paced remote buffered
    /// delivery (#1949). One-way and snapshotted, so the retained
    /// log/snapshot depends on `message-correlation-ack-v1` once `true`.
    pub fn message_correlation_ack_ever_used(&self) -> bool {
        self.state.message_correlation_ack_used
    }

    /// Sets the replicated envelope's `message-correlation-ack-v2` bit
    /// (#2037): `true` only once EVERY cluster member advertises v2. A
    /// replicated host MUST set it from the replicated command envelope
    /// before every apply, never from local knowledge.
    ///
    /// One-way latch, exactly like v1 (#1949): the first command that applies
    /// under an enabling envelope records
    /// [`Event::MessageCorrelationAckV2Activated`], and from then on the ack
    /// output carries the resolved (post-migration) consumption element. A
    /// later `false` is ignored. Before the latch the legacy v1 ack output is
    /// emitted unchanged, so mixed-version clusters, replay of pre-v2
    /// journals and the wasm `TestEngine` keep working.
    pub fn set_message_correlation_ack_v2(&mut self, enabled: bool) {
        self.message_correlation_ack_v2_envelope = enabled;
    }

    /// Sets whether routed openings may carry the subscribing process id
    /// (#3927). A replicated host MUST set it from the replicated command
    /// envelope before every apply (the leader's `subscription_process_id`
    /// bit, which it writes only once every member advertises
    /// `subscription-process-id-envelope-v1`), never from local knowledge, so
    /// every replica journals the same [`Event::MessageSubscriptionOpening`]
    /// bytes.
    ///
    /// One-way: the first id-bearing subscription applied records the durable
    /// latch itself (its `process_id`), and from then on every routed opening
    /// carries the subscribing process id; a later `false` is ignored. Before
    /// that a disabled opening omits it (the message partition then fails
    /// closed to a wildcard grant), exactly as a pre-#3595 replica journals it.
    pub fn set_subscription_process_id(&mut self, enabled: bool) {
        self.subscription_process_id_envelope = enabled;
    }

    /// Whether this engine fences the enforcement policy inline (#3597):
    /// records [`Event::EnforcementPolicyFenced`] at the end of any command
    /// once the partition depends on the policy. Only a host whose every
    /// replica is this binary may set it (a single node): a Raft group
    /// fences through a replicated [`crate::Command::FenceEnforcementPolicy`]
    /// instead, once every voter reads the #3455 format. Not replicated
    /// state; defaults to `false`.
    pub fn set_enforcement_policy_fence_inline(&mut self, enabled: bool) {
        self.enforcement_policy_fence_inline = enabled;
    }

    /// Records the one-time enforcement-policy downgrade fence (#3597) when
    /// the partition depends on the policy and is not fenced yet.
    pub(super) fn emit_enforcement_policy_fence(&mut self, log: &mut Vec<Event>) {
        if !self.state.enforcement_policy_fenced && self.state.enforcement_policy_required() {
            let partition = self.partition_id;
            self.emit(log, Event::EnforcementPolicyFenced { partition });
        }
    }

    /// Records the one-time v2 activation latch (#2037).
    pub(super) fn emit_message_correlation_ack_v2_activation(&mut self, log: &mut Vec<Event>) {
        if self.message_correlation_ack_v2_envelope
            && !self.state.message_correlation_ack_v2_latched
        {
            let partition = self.partition_id;
            self.emit(log, Event::MessageCorrelationAckV2Activated { partition });
        }
    }

    /// Sets the replicated envelope's `start-dispatch-ack-v1` bit (#2404):
    /// `true` only once EVERY cluster member advertises
    /// the start-dispatch acknowledgement protocol. A replicated host MUST set
    /// it from the replicated command envelope before every apply, never from
    /// local knowledge.
    ///
    /// One-way latch (the rolling-upgrade boundary, committed through the
    /// Raft log): the first command that applies under an enabling envelope
    /// records [`Event::StartDispatchAckActivated`]. Only from then on does a
    /// sender retain its keyed start dispatches until acknowledged and a
    /// target answer each delivery with
    /// [`Event::StartInstanceDispatchDelivered`]. Before the latch the
    /// previous release's events are emitted unchanged, so a mixed-version
    /// cluster journals identical events for the same command. A later
    /// `false` is ignored.
    pub fn set_start_dispatch_ack(&mut self, enabled: bool) {
        self.start_dispatch_ack_envelope = enabled;
    }

    /// Sets the start-admission stamp (#2277) the NEXT applied command runs
    /// under: `true` withholds engine-internal starts (message starts are
    /// dropped, timer starts stay armed, routed start dispatches are refused
    /// retryably) while the command still advances existing instances.
    ///
    /// The decision belongs to the proposer, BEFORE the Raft log: a
    /// replicating host stamps it on the entry envelope and every replica
    /// sets it from there, so all replicas withhold the same starts. A host
    /// must re-arm it before every apply so no command inherits another's.
    pub fn set_start_admission_shed(&mut self, shed: bool) {
        self.start_admission_shed = shed;
    }

    /// Records the one-time `start-dispatch-ack-v1` latch (#2404) when the
    /// current envelope enables it, and returns whether the acknowledgement
    /// protocol is in effect. Called at every decision point that depends on
    /// the protocol (so the very command that first runs under an enabling
    /// envelope already uses it) and once per drained command.
    pub(super) fn start_dispatch_ack_active(&mut self, log: &mut Vec<Event>) -> bool {
        let step = super::start_dispatch::latch_step(
            self.start_dispatch_ack_envelope,
            self.state.start_dispatch_ack_latched,
        );
        self.record_start_dispatch_latch(log, step.record_activation);
        step.active
    }

    /// Journals the `start-dispatch-ack-v1` activation when a
    /// [`super::start_dispatch`] kernel decided it is due.
    pub(super) fn record_start_dispatch_latch(&mut self, log: &mut Vec<Event>, record: bool) {
        if record {
            let partition = self.partition_id;
            self.emit(log, Event::StartDispatchAckActivated { partition });
        }
    }

    /// Whether this partition's retained log/snapshot depends on
    /// `start-dispatch-ack-v1` (#2404): the latch is recorded. One-way.
    pub fn start_dispatch_ack_required(&self) -> bool {
        self.state.start_dispatch_ack_latched
    }

    /// Whether this partition's retained log/snapshot depends on
    /// `fanout-bounds-v1` (#2660): a chunked fan-out continuation was ever
    /// recorded, so a snapshot may carry `pending_fanouts` a pre-#2578 peer
    /// would drop. One-way (sticky after the continuation clears).
    pub fn fanout_continuations_required(&self) -> bool {
        self.state.fanout_continuations_latched
    }

    /// Whether this partition's retained log/snapshot depends on
    /// `authz-enforcement-policy-v1` (#2827): the enforcement policy was
    /// ever applied or staged here, so a snapshot carries it and a
    /// pre-#2827 peer would drop it. One-way.
    pub fn enforcement_policy_required(&self) -> bool {
        self.state.enforcement_policy_required()
    }

    /// `authz-enforcement-policy-v3` (#3597): the enforcement-policy
    /// downgrade fence was recorded here, so a snapshot is written at format
    /// 12 and the journal holds a record only a #3455 peer reads. One-way.
    pub fn enforcement_policy_fenced(&self) -> bool {
        self.state.enforcement_policy_fenced
    }

    /// `identity-revision-v1` (#2803): identity revisions were ever applied
    /// or staged here, so a snapshot carries them and a pre-#2803 peer
    /// would drop them. One-way.
    pub fn identity_revision_required(&self) -> bool {
        self.state.identity_revision_required()
    }

    /// Whether this partition's retained log/snapshot depends on
    /// `receive-task-v1` (#2751): a process definition holding a receive task
    /// was ever applied or staged here, so the log and snapshot carry an
    /// element kind a pre-#2751 peer cannot decode. One-way.
    pub fn receive_task_required(&self) -> bool {
        self.state.receive_task_required()
    }

    /// Whether this partition's retained log/snapshot depends on
    /// `exporting-control-v1` (#3429): an exporting-phase change was ever
    /// applied here, so a peer without the feature would install a paused
    /// snapshot and ignore its phase. One-way (kept after a resume).
    pub fn exporting_control_required(&self) -> bool {
        self.state.exporting_control_required()
    }

    /// Whether this partition's retained log/snapshot depends on
    /// `exporting-revision-v1` (#3427): a revisioned phase request was
    /// applied. One-way (the revision never decreases).
    pub fn exporting_revision_required(&self) -> bool {
        self.state.exporting_revision_required()
    }

    /// Whether this partition's retained log/snapshot depends on
    /// `exporting-soft-pause-v1` (#3430): a soft pause was ever applied, so
    /// an older peer would install a soft-paused snapshot without its hold
    /// and phase-restore guarantees. One-way (kept after a resume).
    pub fn exporting_soft_pause_required(&self) -> bool {
        self.state.exporting_soft_pause_required()
    }

    /// Whether this partition's retained log/snapshot depends on
    /// `subscription-process-id-v1` (#3927): the latch is recorded, or a held
    /// subscription carries a process id. One-way (kept after the
    /// subscription closes), so a snapshot-only recovery still requires it.
    pub fn subscription_process_id_required(&self) -> bool {
        self.state.subscription_process_id_required()
    }

    /// Whether this partition's retained log/snapshot depends on
    /// `message-correlation-ack-v2` (#2037): the v2 latch is recorded. One-way.
    pub fn message_correlation_ack_v2_required(&self) -> bool {
        self.state.message_correlation_ack_v2_latched
    }

    /// Whether lenient completion is in effect: the replicated
    /// [`State::lenient_completion`] (set by [`crate::Command::SetLenientCompletion`])
    /// OR the pre-cutover legacy host flag (see
    /// [`Self::set_legacy_lenient_completion`]).
    pub fn lenient_completion(&self) -> bool {
        self.state.lenient_completion || self.legacy_lenient_completion
    }

    /// The partition's replicated exporting phase (#3276).
    pub fn exporting_phase(&self) -> crate::ExportingPhase {
        self.state.exporting_phase
    }

    /// The revision of the last applied exporting-phase change (#3427).
    pub fn exporting_revision(&self) -> u64 {
        self.state.exporting_revision
    }

    /// Whether the REPLICATED lenient-completion flag has been committed (#1661).
    /// One-way: once `true` it stays `true` for the partition's life.
    pub fn replicated_lenient_completion(&self) -> bool {
        self.state.lenient_completion
    }

    /// Sets the pre-cutover legacy lenient-completion host flag (#1661, ADR 0066
    /// "Rolling upgrade"): set identically on every node from the activation
    /// policy at startup, exactly as before #1661, so a mixed-version cluster
    /// keeps today's behaviour until the replicated flag is committed.
    pub fn set_legacy_lenient_completion(&mut self, lenient: bool) {
        self.legacy_lenient_completion = lenient;
    }

    /// The replicated cluster-variable state (#1657) every FEEL evaluation
    /// reads: engine state, changed only by the cluster-variable commands, so
    /// it is the value at the log position being applied.
    pub fn cluster_variables(&self) -> &crate::cluster_vars::ClusterVariableState {
        &self.state.cluster_variables
    }

    /// Whether this partition has EVER applied a cluster-variable create
    /// (#1657). One-way: the id cursor is never reset, so this stays `true`
    /// after every variable is deleted and across snapshot recovery — the
    /// retained log/snapshot still depends on `cluster-variables-v1`.
    pub fn cluster_variables_ever_used(&self) -> bool {
        !self.state.cluster_variables.is_unused()
    }

    /// The replicated global user-task listeners (#3277).
    pub fn global_task_listeners(&self) -> &crate::global_listeners::GlobalTaskListenerState {
        &self.state.global_task_listeners
    }

    /// Whether this partition has EVER applied a global task-listener create
    /// (#3277). Sticky across delete and snapshot recovery, so the retained
    /// log/snapshot keeps requiring `global-task-listeners-v1`.
    pub fn global_task_listeners_ever_used(&self) -> bool {
        !self.state.global_task_listeners.is_unused()
    }

    /// Whether this partition has EVER applied a revisioned configuration
    /// write or copy (#3606). One-way: the revision counters never decrease,
    /// so this stays `true` across delete, acknowledgement and snapshot
    /// recovery — the retained log/snapshot keeps requiring
    /// `config-distribution-v1` from a peer.
    pub fn config_distribution_ever_used(&self) -> bool {
        self.state.config_distribution_required()
    }

    /// Partition 0's pending distributions (#3606), each as the copy to fan
    /// out to every other partition and the acknowledgement to commit back
    /// on partition 0 once they all hold it. The copy is built from the
    /// record's CURRENT state and revision (a tombstone becomes a delete
    /// copy), so redelivering it is idempotent and a resumed distribution
    /// never sends an older value than the one partition 0 holds. Empty on
    /// every partition but 0 (only authoritative writes record pending
    /// distributions).
    pub fn pending_distributions(&self) -> Vec<PendingDistribution> {
        self.pending_distributions_page(usize::MAX)
    }

    /// At most `limit` of [`Self::pending_distributions`], in the same
    /// canonical order (cluster variables first, then listeners). The
    /// distributor runs this inside the partition-0 actor, so it reads a
    /// bounded page: a backlog that piled up behind an unavailable recipient
    /// is never copied whole in one synchronous actor turn (PR #3702
    /// review). Records stop being collected — and their payloads cloned —
    /// once the page is full.
    pub fn pending_distributions_page(&self, limit: usize) -> Vec<PendingDistribution> {
        let mut out = Vec::new();
        if limit == 0 {
            return out;
        }
        let vars = &self.state.cluster_variables;
        let scoped = vars.pending.global.keys().map(|name| (None, name)).chain(
            vars.pending.tenants.iter().flat_map(|(tenant, names)| {
                names.keys().map(move |name| (Some(tenant.as_str()), name))
            }),
        );
        for (tenant, name) in scoped {
            if out.len() >= limit {
                return out;
            }
            let revision = vars.revisions.get(tenant, name);
            let tenant_id = tenant.map(str::to_string);
            let copy = match vars.get(tenant, name) {
                Some(v) => Command::CreateClusterVariable {
                    tenant_id: tenant_id.clone(),
                    name: name.clone(),
                    value: v.value.clone(),
                    kind: v.kind,
                    metadata: v.metadata.clone(),
                    distributed: true,
                    revision,
                },
                None => Command::DeleteClusterVariable {
                    tenant_id: tenant_id.clone(),
                    name: name.clone(),
                    distributed: true,
                    revision,
                },
            };
            out.push(PendingDistribution {
                target: DistributionTarget::ClusterVariable {
                    tenant_id,
                    name: name.clone(),
                },
                revision,
                copy,
            });
        }
        let listeners = &self.state.global_task_listeners;
        for id in listeners.pending.keys() {
            if out.len() >= limit {
                return out;
            }
            let revision = listeners.revision_of(id);
            let copy = match listeners.get(id) {
                Some(l) => Command::CreateGlobalTaskListener {
                    listener: l.clone(),
                    distributed: true,
                    revision,
                },
                None => Command::DeleteGlobalTaskListener {
                    id: id.clone(),
                    distributed: true,
                    revision,
                },
            };
            out.push(PendingDistribution {
                target: DistributionTarget::GlobalTaskListener { id: id.clone() },
                revision,
                copy,
            });
        }
        out
    }

    /// Whether this partition holds a staged, not-yet-committed deployment
    /// install unit (#2387). Its snapshot then carries the staging buffer,
    /// which a pre-staging binary would silently drop (and so could never
    /// apply the pending `Commit` identically), so the retained state depends
    /// on `staged-deployment-install-v1`. The peer-side requirement this
    /// feeds is sticky once recorded.
    pub fn deployment_install_staging_pending(&self) -> bool {
        !self.state.staged_deployment_install.is_empty()
            || self.state.staged_deployment_install_unit != 0
    }

    /// Whether this partition has EVER staged a deployment install unit
    /// (#2387). One-way and snapshot-persisted: it stays `true` after the
    /// unit commits and across restarts, so a recovered leader keeps the
    /// `staged-deployment-install-v1` requirement (and keeps staging
    /// oversized installs) even while a peer is unreachable.
    pub fn deployment_install_staging_ever_used(&self) -> bool {
        self.state.staged_deployment_install_ever_used || self.deployment_install_staging_pending()
    }

    /// Whether this partition has EVER staged a marker-published install
    /// unit (#2423). A snapshot holding such a unit restores with marker
    /// semantics only on a `deployment-install-commit-marker-v1` peer, and a
    /// retained Raft snapshot can still hold it mid-stage after the live
    /// engine committed it, so the host requirement is one-way and
    /// snapshot-persisted rather than tied to the live buffer.
    pub fn deployment_install_commit_marker_ever_used(&self) -> bool {
        self.state.staged_deployment_install_marker_ever_used
    }

    /// Whether this partition has EVER staged a record fragment of an install
    /// unit (#2420): a snapshot holding a half-staged record restores it only
    /// on a `deployment-install-fragment-v1` peer, so the host requirement is
    /// one-way and snapshot-persisted.
    pub fn deployment_install_fragment_ever_used(&self) -> bool {
        self.state.staged_deployment_install_fragment_ever_used
    }

    /// The model-shape capabilities (#2750) this partition's retained state
    /// (and so every snapshot it ships) needs a peer to advertise; see
    /// [`crate::state::State::latched_model_capabilities`] (a superset of
    /// the full retained-state scan, without its per-call cost).
    pub fn model_capabilities_required(&self) -> Vec<&'static str> {
        self.state.latched_model_capabilities()
    }

    /// Whether this partition's retained state may hold identity records
    /// (#2701): identity was initialized here, or an `IdentityChanged`
    /// record was EVER staged (whole or as a fragment), even if its unit has
    /// not committed yet. One-way and snapshot-persisted, so a node
    /// restarted mid-install keeps the `identity-v1` peer requirement and
    /// never ships such a snapshot to an identity-less peer.
    pub fn identity_ever_used(&self) -> bool {
        self.state.staged_identity_ever_used || !self.state.identity.is_unused()
    }

    /// Whether this partition has EVER applied a resource deletion (#1954).
    /// One-way: tombstones are never dropped and survive snapshot recovery,
    /// and a deployment seed then carries `ResourceDeleted` records, so the
    /// retained state still depends on `resource-deletion-v1`.
    pub fn resource_deletion_ever_used(&self) -> bool {
        !self.state.deleted_resources.is_empty()
    }

    /// Whether this partition has EVER applied a cross-partition deletion
    /// fence record (#2279). One-way (the latch is never cleared, even after
    /// the fence is lifted or completed) and survives snapshot recovery, so
    /// the server re-derives the `resource-deletion-fence-v1` peer
    /// requirement after a restart while its log may still carry the record.
    pub fn resource_deletion_fence_ever_used(&self) -> bool {
        self.state.resource_deletion_fence_used
    }

    /// The refusal of a new instance of `key` held back by its deletion: a
    /// definition still draining (#3209) is refused for good (409, its
    /// deletion is decided), one fenced by an undecided attempt (#2279)
    /// retryably.
    pub(crate) fn creation_refusal(&self, key: Key) -> super::EngineError {
        if self.state.draining_resource_deletions.contains_key(&key) {
            super::EngineError::ResourceDeletionDraining { resource_key: key }
        } else {
            super::EngineError::ResourceDeletionInProgress { resource_key: key }
        }
    }

    /// Whether this partition has EVER drained a resource deletion (#3209).
    /// One-way (latched by `ResourceDeletionDraining`) and survives snapshot
    /// recovery, so the server re-derives the `resource-deletion-drain-v1`
    /// peer requirement after a restart.
    pub fn resource_deletion_drain_ever_used(&self) -> bool {
        self.state.resource_deletion_drain_used
    }

    /// Whether this partition has EVER deferred a `deleteHistory` cleanup
    /// until a drain finalizes (#3273). One-way and survives snapshot
    /// recovery, so the server re-derives the
    /// `resource-deletion-deferred-history-v1` peer requirement after a
    /// restart.
    pub fn resource_deletion_deferred_history_ever_used(&self) -> bool {
        self.state.resource_deletion_deferred_history_used
    }

    /// Whether this partition has EVER recorded a `deleteHistory` cleanup
    /// intent on a resource deletion (#2280). One-way (the intent set is
    /// sticky) and survives snapshot recovery, so the server re-derives the
    /// `resource-deletion-history-intent-v1` peer requirement after a restart.
    pub fn resource_deletion_history_intent_ever_used(&self) -> bool {
        !self.state.history_cleanup_intents.is_empty()
    }

    /// Whether this partition has EVER buffered a message (#1874). One-way:
    /// the buffer sequence cursor is never reset (an expired message leaves
    /// its slot behind) and survives snapshot recovery, so the retained
    /// log/snapshot depends on `message-buffering-v1` once this is `true`.
    pub fn message_buffering_ever_used(&self) -> bool {
        self.state.next_buffered_seq > 0
    }

    /// The cluster-wide partition count this engine is configured with.
    pub fn num_partitions(&self) -> u64 {
        self.num_partitions
    }

    /// The partition that owns the message subscription for `correlation_key`.
    /// Always this engine's own partition when single-partition.
    pub fn subscription_partition(&self, correlation_key: &str) -> u64 {
        state::subscription_partition(correlation_key, self.num_partitions)
    }

    /// Rebuilds an engine by replaying a recorded event log.
    ///
    /// State is reconstructed through the applier ([`state::apply`]) — the same
    /// path used at runtime — and the key generator is advanced past every key
    /// the log assigned, so commands applied after recovery never mint a key
    /// that collides with a replayed one. The clock resets to `0`; timestamps
    /// are carried on the events themselves, so history (e.g. incident
    /// `created_at`) is preserved, and the next command sets the clock again.
    ///
    /// This is the durability primitive: a host persists the events returned by
    /// [`Engine::apply_command_at`] and, on restart, feeds them back here.
    pub fn replay<I>(events: I) -> Self
    where
        I: IntoIterator<Item = Event>,
    {
        Self::replay_partition(0, events)
    }

    /// Like [`Engine::replay`] but reconstructs partition `partition_id`. The key
    /// generator is advanced past every replayed key **that belongs to this
    /// partition** (`partition_of(key) == partition_id`); keys minted by other
    /// partitions (e.g. a deployment replicated in from partition 0) are applied
    /// to state but never advance this partition's local counter, so it keeps
    /// minting in its own namespace without colliding.
    pub fn replay_partition<I>(partition_id: u64, events: I) -> Self
    where
        I: IntoIterator<Item = Event>,
    {
        assert!(
            partition_id <= state::MAX_PARTITION_ID,
            "partition id {partition_id} exceeds MAX_PARTITION_ID {}",
            state::MAX_PARTITION_ID
        );
        let mut acc = Replay::new(partition_id);
        for event in events {
            acc.push(&event);
        }
        acc.into_engine()
    }

    /// Builds the engine a replay produced (see [`Replay`]).
    fn from_replay(
        partition_id: u64,
        state: State,
        next_local: u64,
        raft_applied: Option<(u64, String)>,
        start_dispatch_rr: u64,
    ) -> Self {
        Self {
            state,
            spill_index: Default::default(),
            partition_id,
            next_local,
            num_partitions: 1,
            now: 0,
            feel_env: crate::feel::EvalEnv::default(),
            start_dispatch_rr,
            legacy_lenient_completion: false,
            terminal_deadline_stamps: BTreeMap::new(),
            stranded_watch: Default::default(),
            operation_reference: None,
            #[cfg(test)]
            user_task_scan_count: std::cell::Cell::new(0),
            #[cfg(test)]
            scope_scan_count: std::cell::Cell::new(0),
            #[cfg(test)]
            resource_scan_count: std::cell::Cell::new(0),
            #[cfg(test)]
            entries_examined: std::cell::Cell::new(0),
            #[cfg(test)]
            inject_backlog_scan: std::cell::Cell::new(false),
            #[cfg(test)]
            cascade_scan_count: std::cell::Cell::new(0),
            #[cfg(test)]
            buffer_scan_count: std::cell::Cell::new(0),
            track_dirty_vars: false,
            track_ended_vars: false,
            ended_vars: Vec::new(),
            retire_cursor: 0,
            dirty_vars: BTreeSet::new(),
            forgotten_vars: BTreeSet::new(),
            torn_down_scopes: BTreeSet::new(),
            esp_start_payloads: BTreeMap::new(),
            boundary_payloads: BTreeMap::new(),
            preapplied_signal_outputs: std::collections::BTreeSet::new(),
            committed_signal_outputs: BTreeMap::new(),
            signal_output_plan_cache: std::collections::BTreeMap::new(),
            #[cfg(test)]
            signal_output_plan_builds: std::cell::Cell::new(0),
            gateway_trigger_payloads: BTreeMap::new(),
            pending_timer_fires: VecDeque::new(),
            pending_signal_delivery: None,
            announced_terminating: BTreeSet::new(),
            conditional_index: None,
            timer_holds: BTreeSet::new(),
            buffer_scan_from: 0,
            pending_lock_releases: Vec::new(),
            deferred_drain_memo: (0, 0),
            deferred_drain_drops: 0,
            buffer_requeue: VecDeque::new(),
            pending_correlation_ack: None,
            remote_buffered_delivery: true,
            remote_backlog_scan_pending: false,
            defer_gate_follow_ons: false,
            inline_drain_finalize: true,
            remote_buffered_delivery_envelope: false,
            event_gateway_runtime_envelope: true,
            boundary_canceling_listeners_envelope: true,
            activations_this_run: BTreeMap::new(),
            budget_roots: BTreeMap::new(),
            message_start_budget_root: None,
            budget_scope: super::step_budget::BudgetScope::CallTree,
            input_bounds: crate::model::InputBounds::SharedEvalBudget,
            fanout_cap: super::fanout_budget::MAX_FANOUT_PER_COMMAND,
            fanout_cap_ceiling: usize::MAX,
            fanout_byte_budget_ceiling: u64::MAX,
            fanout_byte_budget: super::fanout::MAX_FANOUT_EMITTED_BYTES_PER_COMMAND,
            fanout_teardown_continuations: false,
            scope_teardown_stages: true,
            scope_teardown_stage_cleanup: true,
            adhoc_completion_waits: true,
            adhoc_terminated_tool_release: true,
            event_subprocess_enclosing_compensation: true,
            listener_job_error_rejection: true,
            adhoc_cancelled_end_listeners: true,
            element_lifecycle_instants: true,
            signal_output_staging: true,
            adhoc_tool_boundaries: true,
            adhoc_script_tools: true,
            deployment_reused_definition: true,
            adhoc_container_outputs: true,
            adhoc_container_outputs_envelope: false,
            capability_activation_envelope: Vec::new(),
            legacy_config_distribution: false,
            usage_assigned_at: true,
            camunda_job_priority: true,
            activation_budget: super::step_budget::MAX_ACTIVATIONS_PER_COMMAND,
            message_correlation_ack_v2_envelope: false,
            subscription_process_id_envelope: false,
            enforcement_policy_fence_inline: false,
            start_dispatch_ack_envelope: false,
            start_admission_shed: false,
            buffer_candidates: BTreeMap::new(),
            sweep_from: 0,
            drain_watch: Default::default(),
            scope_plans: Default::default(),
            #[cfg(test)]
            scope_plans_disabled: false,
            raft_applied,
        }
    }

    /// The last Raft applied-entry record (#1405) this engine journaled or
    /// recovered by replay: `(raft log index, opaque replication state)`.
    pub fn raft_applied(&self) -> Option<&(u64, String)> {
        self.raft_applied.as_ref()
    }

    /// The round-robin start-dispatch cursor (see the field). Journaled in each
    /// [`Event::RaftEntryApplied`] record so a seeded replica resumes it (#1405).
    pub fn start_dispatch_rr(&self) -> u64 {
        self.start_dispatch_rr
    }

    /// The commands applied from here on belong to one Raft entry, which
    /// [`set_raft_applied`](Self::set_raft_applied) completes.
    pub fn begin_raft_entry(&mut self) {
        self.state.ended_elements.begin_entry();
    }

    /// Records that the Raft entry at `index` was applied, mirroring the
    /// [`Event::RaftEntryApplied`] record the journal writes in the entry's
    /// atomic frame, so the in-memory value tracks the durable one without a
    /// replay.
    /// `at_ms` is the instant the record carries, `0` for none.
    pub fn set_raft_applied(&mut self, index: u64, raft_state: String, at_ms: u64) {
        let entry = state::RaftEntryId::new(index, &raft_state);
        self.raft_applied = Some((index, raft_state));
        self.state.raft_entry_applied(entry, at_ms);
    }

    /// Drops the ended element instances (#4957) of the Raft entries up to
    /// `index`: the read model holds them.
    pub fn ended_elements_projected_through(&mut self, index: u64) {
        self.state.ended_elements.projected_through(index);
    }

    /// The read model holds the ended element instances of `entry` and of every
    /// entry applied before it: drops them, unless `keep`. Ignored for an entry
    /// of another log.
    pub fn ended_elements_projected_entry(&mut self, entry: state::RaftEntryId, keep: bool) {
        self.state.ended_elements.projected_entry(entry, keep);
    }

    /// The read model holds every ended element instance, but in memory only:
    /// keeps them, awaiting nothing.
    pub fn ended_elements_backfilled(&mut self) {
        self.state.ended_elements.all_projected();
    }

    /// Drops every ended element instance: the read model holds them all.
    pub fn ended_elements_projected(&mut self) {
        self.state.ended_elements.clear();
    }

    pub(super) fn mint_key(&mut self) -> Key {
        self.next_local += 1;
        debug_assert!(
            self.next_local <= state::LOCAL_MASK,
            "partition {} exhausted its 51-bit local key space",
            self.partition_id
        );
        state::compose_key(self.partition_id, self.next_local)
    }

    /// The key [`mint_key`](Self::mint_key) will issue next, WITHOUT advancing
    /// the allocator. Pure read. Used by the orphan-quarantine leader to stamp
    /// its proposal's loss-episode id (#1587): two stamped copies of one
    /// detection episode agree, and a delayed duplicate of a resolved episode
    /// is a no-op. The episode is the leader's allocator position AT STAMP
    /// TIME — unrelated key-minting work can advance the allocator before the
    /// proposal commits, so the apply gate treats a mismatch as a SUPERSEDED
    /// stamp (re-stamp + re-propose via [`Event::OrphanStampSuperseded`]),
    /// never as authority to drop a still-pending report (#1587 review).
    pub(super) fn peek_next_key(&self) -> Key {
        state::compose_key(self.partition_id, self.next_local.saturating_add(1))
    }

    /// The root (top-level ancestor) process instance key for `instance_key`:
    /// walks up the call-activity parent chain, returning `instance_key` itself
    /// for a top-level instance. Bounded against a pathological cycle.
    pub(super) fn root_process_instance_key(&self, instance_key: Key) -> Key {
        let mut current = instance_key;
        // A legal parent chain is bounded by the same call-activity nesting
        // limit that guards deployment, so reuse it (plus one to reach the root
        // from the deepest legal instance) rather than a separate magic number.
        for _ in 0..=MAX_CALL_ACTIVITY_DEPTH {
            match self
                .state
                .instances
                .get(&current)
                .and_then(|i| i.parent_process_instance_key)
            {
                Some(parent) => current = parent,
                None => break,
            }
        }
        current
    }
}

/// One pending cross-partition distribution (#3606), from
/// [`Engine::pending_distributions`].
#[derive(Clone, Debug, PartialEq)]
pub struct PendingDistribution {
    /// The record being distributed.
    pub target: DistributionTarget,
    /// The revision the copy carries; acknowledge with it.
    pub revision: u64,
    /// The distributed copy to apply on every other partition.
    pub copy: Command,
}

impl PendingDistribution {
    /// The command that clears this distribution on partition 0 once every
    /// other partition holds the copy.
    pub fn acknowledgement(&self) -> Command {
        Command::AcknowledgeDistribution {
            target: self.target.clone(),
            revision: self.revision,
        }
    }
}

/// An incremental [`Engine::replay`]: applies events one at a time, so a
/// caller can inspect the rebuilt engine after any prefix without
/// re-applying the prefix. [`Engine::replay_partition`] is this accumulator
/// run over the whole log, so the two cannot drift.
#[derive(Clone, Debug)]
pub struct Replay {
    partition_id: u64,
    state: State,
    next_local: u64,
    raft_applied: Option<(u64, String)>,
    start_dispatch_rr: u64,
}

impl Replay {
    /// An empty replay of partition `partition_id`.
    pub fn new(partition_id: u64) -> Self {
        assert!(
            partition_id <= state::MAX_PARTITION_ID,
            "partition id {partition_id} exceeds MAX_PARTITION_ID {}",
            state::MAX_PARTITION_ID
        );
        Self {
            partition_id,
            state: State::new(),
            next_local: 0,
            raft_applied: None,
            start_dispatch_rr: 0,
        }
    }

    /// Applies one recorded event.
    pub fn push(&mut self, event: &Event) {
        // A Raft applied-entry record (#1405) carries no keys: it only reseeds
        // `raft_applied` and dates what the entry ended.
        if let Event::RaftEntryApplied {
            index,
            raft_state,
            start_dispatch_rr,
            at_ms,
        } = event
        {
            self.raft_applied = Some((*index, raft_state.clone()));
            self.state
                .raft_entry_applied(state::RaftEntryId::new(*index, raft_state), *at_ms);
            self.start_dispatch_rr = *start_dispatch_rr;
            return;
        }
        event.advance_allocator(self.partition_id, &mut self.next_local);
        state::apply(&mut self.state, event);
    }

    /// The engine the events pushed so far rebuild (clones the state).
    pub fn engine(&self) -> Engine {
        self.clone().into_engine()
    }

    /// The engine the events pushed so far rebuild.
    pub fn into_engine(self) -> Engine {
        Engine::from_replay(
            self.partition_id,
            self.state,
            self.next_local,
            self.raft_applied,
            self.start_dispatch_rr,
        )
    }
}
