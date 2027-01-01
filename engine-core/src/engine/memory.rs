//! `impl Engine` methods: memory concern (extracted from the monolithic engine module).

use std::ops::Bound;

use super::*;
use crate::shared_map::SharedMap;

/// [`Engine::retire_below`] examines at most `max_remove * RETIRE_BELOW_SCAN_FACTOR`
/// resident instances per call (never fewer than [`RETIRE_BELOW_MIN_SCAN`]), so a
/// live backlog below the owner's mark costs bounded work per tick (#1908).
pub(super) const RETIRE_BELOW_SCAN_FACTOR: usize = 4;
pub(super) const RETIRE_BELOW_MIN_SCAN: usize = 64;

/// The variable upserts produced by [`Engine::drain_dirty_vars`]: each dirty,
/// resident (non-spilled) instance's key paired with a cheap `Arc` clone of its
/// current variable map, for the host to serialize into the durable var store.
pub type VarUpserts = Vec<(Key, Arc<BTreeMap<String, Value>>)>;

impl Engine {
    /// Captures a complete, compact snapshot of this engine: the materialized
    /// [`State`] (already pruned of terminal instances) plus the scalar
    /// generator/clock metadata needed to resume minting keys and placing
    /// subscriptions without collision. Unlike an event log, its size tracks the
    /// *live* working set rather than growing with every command ever applied —
    /// the basis for bounded Raft state-machine snapshots.
    #[cfg(feature = "serde")]
    pub fn snapshot(&self) -> EngineSnapshot {
        EngineSnapshot {
            state: self.state.clone(),
            partition_id: self.partition_id,
            next_local: self.next_local,
            num_partitions: self.num_partitions,
            now: self.now,
            start_dispatch_rr: self.start_dispatch_rr,
            raft_applied: self.raft_applied.clone(),
        }
    }

    /// Rebuilds an engine from an [`Engine::snapshot`] — the state-based
    /// counterpart to [`Engine::replay_partition`], restoring the exact
    /// materialized state and generator position in one step (no replay).
    #[cfg(feature = "serde")]
    pub fn from_snapshot(mut snapshot: EngineSnapshot) -> Self {
        assert!(
            snapshot.partition_id <= state::MAX_PARTITION_ID,
            "partition id {} exceeds MAX_PARTITION_ID {}",
            snapshot.partition_id,
            state::MAX_PARTITION_ID
        );
        // #1608 review: a pre-#1608 snapshot's loss tombstones default
        // `terminal: false`; derive the flag from the snapshot's own
        // lifecycle records before any terminal shell can be evicted.
        snapshot
            .state
            .normalize_legacy_tombstones(&std::collections::BTreeSet::new());
        // #2660 review: a v5/v6 snapshot written by #2647 can carry pending
        // fan-outs without the sticky latch field (it defaults to false).
        // Pending fan-outs prove a continuation existed, so latch the fence
        // here, before any continuation can clear and drop the evidence.
        if !snapshot.state.pending_fanouts.is_empty() {
            snapshot.state.fanout_continuations_latched = true;
        }
        // #4052 review: a snapshot written by #3611 before the sticky latch
        // existed can hold staged signal outputs without it; latch it from
        // that evidence before a commit or clear can erase it.
        if !snapshot.state.staged_signal_outputs.is_empty() {
            snapshot.state.signal_output_staging_latched = true;
        }
        // #3927 review: a snapshot written before the sticky latch existed
        // can hold id-bearing subscriptions without it; latch it from that
        // evidence before evicting the last one can erase it.
        if snapshot
            .state
            .message_subscriptions
            .values()
            .any(|s| s.process_id.is_some())
        {
            snapshot.state.subscription_process_id_latched = true;
        }
        // #3558 review: likewise a v10 snapshot can carry a pending
        // teardown-capable continuation (forced `CancelInstance`,
        // `DeferredStartDrain`) without `fanout_teardown_latched`; latch
        // it from the evidence before a clear can erase it.
        if snapshot
            .state
            .pending_fanouts
            .values()
            .any(|c| c.requires_teardown_capability())
        {
            snapshot.state.fanout_teardown_latched = true;
        }
        for deployed in snapshot
            .state
            .processes
            .values_mut()
            .chain(snapshot.state.process_versions.values_mut())
        {
            deployed.definition.normalize_legacy_agent_tasks();
        }
        // A legacy (pre-#1429) snapshot carries a token parked ACTIVATING on an
        // activation-time incident with no `activating` set to name it; rebuild
        // the owed markers from those incidents so resolving one still emits the
        // element's `ElementActivated` at its listener-chain drain. Iterate the
        // incident map once, grouping each owed element-instance key under its
        // owning instance, so restore stays O(instances + incidents) rather than
        // rescanning every incident per instance.
        let mut owed: BTreeMap<Key, Vec<Key>> = BTreeMap::new();
        for incident in snapshot.state.incidents.values() {
            if let Some(element_key) = incident.owed_activation() {
                owed.entry(incident.instance_key)
                    .or_default()
                    .push(element_key);
            }
        }
        for (instance_key, element_keys) in owed {
            if let Some(instance) = snapshot.state.instances.get_mut(&instance_key) {
                instance.activating.extend(element_keys);
            }
        }
        // A legacy (pre-#1580) snapshot keyed join bookkeeping by element id
        // alone; key it by its flow-scope instance.
        for instance in snapshot.state.instances.values_mut() {
            instance.resolve_legacy_join_scopes();
        }
        // The deferred-job index (#933) is serde-skipped (in-memory only), so a
        // restored snapshot carries it empty. Rebuild it from `jobs`: any
        // `Created` job still holding a `retry_backoff_until` is deferred. The
        // persisted `activatable_jobs` was written with such jobs EXCLUDED, so
        // without this rebuild a deferred job restored from a snapshot would sit
        // in NEITHER index — never activated even after its backoff elapsed.
        let deferred: Vec<(u64, Key)> = snapshot
            .state
            .jobs
            .values()
            .filter(|job| {
                job.state == crate::state::JobState::Created && job.retry_backoff_until.is_some()
            })
            .map(|job| (job.retry_backoff_until.unwrap_or(0), job.key))
            .collect();
        snapshot.state.deferred_job_deadlines =
            deferred.iter().map(|&(until, key)| (key, until)).collect();
        snapshot.state.deferred_jobs = deferred.into_iter().collect();
        // The records of a snapshot belong to the entries it covers (#4957).
        if let Some((index, raft_state)) = &snapshot.raft_applied {
            snapshot
                .state
                .ended_elements
                .applied(crate::state::RaftEntryId::new(*index, raft_state));
        }
        // The parent -> children index (#1827) is serde-skipped too.
        snapshot.state.rebuild_children_index();
        // And the retained-release parent index (#2118).
        snapshot.state.rebuild_pending_call_release_index();
        // So is the buffered messageId index (#1874).
        snapshot.state.rebuild_buffered_message_id_index();
        // And the deferred-start expiry index (#2204).
        snapshot.state.rebuild_message_expiry_indexes();
        // And the armed-timer due index (#3215).
        snapshot.state.rebuild_armed_timer_index();
        // And the scope-teardown announcement index (#3699).
        snapshot.state.rebuild_scope_teardown_announced();
        // And the element-instance resource index (#3349).
        snapshot.state.rebuild_element_resource_index();
        Self {
            state: snapshot.state,
            spill_index: Default::default(),
            partition_id: snapshot.partition_id,
            next_local: snapshot.next_local,
            num_partitions: snapshot.num_partitions.max(1),
            now: snapshot.now,
            feel_env: crate::feel::EvalEnv::default(),
            start_dispatch_rr: snapshot.start_dispatch_rr,
            legacy_lenient_completion: false,
            terminal_deadline_stamps: std::collections::BTreeMap::new(),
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
            dirty_vars: std::collections::BTreeSet::new(),
            forgotten_vars: std::collections::BTreeSet::new(),
            torn_down_scopes: std::collections::BTreeSet::new(),
            esp_start_payloads: std::collections::BTreeMap::new(),
            boundary_payloads: std::collections::BTreeMap::new(),
            preapplied_signal_outputs: std::collections::BTreeSet::new(),
            committed_signal_outputs: std::collections::BTreeMap::new(),
            signal_output_plan_cache: std::collections::BTreeMap::new(),
            #[cfg(test)]
            signal_output_plan_builds: std::cell::Cell::new(0),
            gateway_trigger_payloads: std::collections::BTreeMap::new(),
            pending_timer_fires: std::collections::VecDeque::new(),
            pending_signal_delivery: None,
            announced_terminating: std::collections::BTreeSet::new(),
            conditional_index: None,
            timer_holds: std::collections::BTreeSet::new(),
            buffer_scan_from: 0,
            pending_lock_releases: Vec::new(),
            deferred_drain_memo: (0, 0),
            deferred_drain_drops: 0,
            buffer_requeue: std::collections::VecDeque::new(),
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
            buffer_candidates: std::collections::BTreeMap::new(),
            sweep_from: 0,
            drain_watch: Default::default(),
            scope_plans: Default::default(),
            #[cfg(test)]
            scope_plans_disabled: false,
            raft_applied: snapshot.raft_applied,
        }
    }

    // --- Lean (control-only) snapshot support: authoritative durable var store ---
    //
    // When lean-snapshot mode is enabled the periodic snapshot carries only
    // control state (no variable payloads); variables live in a host-owned
    // authoritative durable store, written incrementally at each checkpoint from
    // the dirty set below. See `server/src/varstore.rs` for the store and the
    // consistency contract with recovery.

    /// Enables/disables dirty-variable tracking (host-side bookkeeping for lean
    /// snapshots). When first enabled on a live engine, call
    /// [`mark_all_dirty`](Engine::mark_all_dirty) so the next checkpoint fully
    /// populates the durable store from a full-variable snapshot deployment.
    pub fn set_track_dirty_vars(&mut self, on: bool) {
        self.track_dirty_vars = on;
    }

    /// Whether dirty-variable tracking is on.
    pub fn tracks_dirty_vars(&self) -> bool {
        self.track_dirty_vars
    }

    /// Enables/disables recording of instance ends with their final root
    /// variables (#4716). Turning it off drops what was recorded.
    pub fn set_track_ended_vars(&mut self, on: bool) {
        self.track_ended_vars = on;
        self.ended_vars.clear();
    }

    /// Drains the instance ends recorded since the last call, in order.
    pub fn take_ended_vars(&mut self) -> Vec<super::EndedInstance> {
        std::mem::take(&mut self.ended_vars)
    }

    /// Marks every live instance's variables dirty, so the next
    /// [`drain_dirty_vars`](Engine::drain_dirty_vars) writes the whole live
    /// working set to the durable store. Used on the first checkpoint after
    /// enabling lean mode on a pre-existing (full-snapshot) deployment, and after
    /// a recovery that rebuilt state from a full snapshot rather than the store.
    pub fn mark_all_dirty(&mut self) {
        self.dirty_vars = self.state.instances.keys().copied().collect();
        self.forgotten_vars.clear();
    }

    /// Drains the accumulated variable delta since the last checkpoint: the
    /// current variable maps of instances whose variables changed (upserts) and
    /// the keys of instances that reached a terminal state (forgets). Clears both
    /// sets. Spilled instances are **skipped** in the upserts — their authoritative
    /// payload is written through to the store at spill time, and their in-state
    /// map is an empty placeholder — so draining must not overwrite the store with
    /// that placeholder. Variable maps are returned as cheap `Arc` clones (a
    /// refcount bump, not a deep copy); the deep read happens off the engine
    /// thread when the host serializes them into the store.
    pub fn drain_dirty_vars(&mut self) -> (VarUpserts, Vec<Key>) {
        let mut upserts = Vec::with_capacity(self.dirty_vars.len());
        for key in std::mem::take(&mut self.dirty_vars) {
            if let Some(instance) = self.state.instances.get(&key) {
                if instance.variables_spilled {
                    continue;
                }
                upserts.push((key, Arc::clone(&instance.variables)));
            }
        }
        let forgets: Vec<Key> = std::mem::take(&mut self.forgotten_vars)
            .into_iter()
            .collect();
        (upserts, forgets)
    }

    /// Marks a drained delta dirty again after the host failed to store it, so
    /// the next [`drain_dirty_vars`](Engine::drain_dirty_vars) returns it with the
    /// then-current maps.
    pub fn requeue_dirty_vars(&mut self, upserts: impl IntoIterator<Item = Key>, forgets: &[Key]) {
        self.dirty_vars.extend(upserts);
        self.forgotten_vars.extend(forgets);
    }

    /// A control-only clone of this engine's state for a lean snapshot: identical
    /// to [`snapshot`](Engine::snapshot) but with every instance's variables
    /// replaced by an empty placeholder, so the serialized snapshot carries no
    /// variable payloads. The omitted variables are restored on recovery from the
    /// authoritative durable store (see [`install_variables`](Engine::install_variables)).
    /// The `Arc::clone` of the variables in the underlying `state.clone()` is a
    /// cheap refcount bump; emptying them in the clone drops that reference so the
    /// serializer never walks the payloads.
    #[cfg(feature = "serde")]
    pub fn snapshot_control_only(&self) -> EngineSnapshot {
        let mut state = self.state.clone();
        state.instances.update_where(
            |_, instance| !instance.variables.is_empty(),
            |_, instance| instance.variables = Arc::new(BTreeMap::new()),
        );
        EngineSnapshot {
            state,
            partition_id: self.partition_id,
            next_local: self.next_local,
            num_partitions: self.num_partitions,
            now: self.now,
            start_dispatch_rr: self.start_dispatch_rr,
            raft_applied: self.raft_applied.clone(),
        }
    }

    /// Installs variables restored from the authoritative durable store onto a
    /// recovered instance (control state came from a lean snapshot + journal
    /// tail). Clears the spilled flag: after recovery the payload is resident.
    /// A no-op if the instance is not present (already terminal/evicted).
    pub fn install_variables(&mut self, key: Key, variables: BTreeMap<String, Value>) {
        self.spill_index.touch(key);
        if let Some(instance) = self.state.instances.get_mut(&key) {
            instance.variables = Arc::new(variables);
            instance.variables_spilled = false;
        }
    }

    /// Backfills the replicated loss-episode settlement map from retained
    /// history the snapshot covers (#1608 review) — see
    /// [`State::backfill_settled_orphan_episodes`]. Call after
    /// [`Engine::from_snapshot`] and BEFORE [`Engine::apply_replayed_events`].
    pub fn backfill_settled_orphan_episodes<'a, I>(&mut self, history: I)
    where
        I: IntoIterator<Item = &'a Event>,
    {
        self.state.backfill_settled_orphan_episodes(history);
    }

    /// one rebuilt via [`Engine::from_snapshot`]). Each event is applied through
    /// the same applier as runtime/replay, and this partition's local key
    /// generator is advanced past every replayed key it owns — identical to the
    /// per-event bookkeeping in [`Engine::replay_partition`]. This is the
    /// snapshot-plus-journal-tail recovery primitive: load a periodic snapshot,
    /// then catch up on only the events the snapshot did not yet cover.
    pub fn apply_replayed_events<I>(&mut self, events: I)
    where
        I: IntoIterator<Item = Event>,
    {
        self.forget_scope_plans();
        for event in events {
            // A Raft applied-entry record (#1405) carries no keys: it only
            // reseeds `raft_applied` and dates what the entry ended.
            if let Event::RaftEntryApplied {
                index,
                raft_state,
                start_dispatch_rr,
                at_ms,
            } = event
            {
                let entry = crate::state::RaftEntryId::new(index, &raft_state);
                self.raft_applied = Some((index, raft_state));
                self.state.raft_entry_applied(entry, at_ms);
                self.start_dispatch_rr = start_dispatch_rr;
                continue;
            }
            event.advance_allocator(self.partition_id, &mut self.next_local);
            self.stranded_before_apply(&event);
            state::apply(&mut self.state, &event);
            self.drain_watch.forget_counts();
            self.spill_index
                .note_event(&event, self.state.instances.len());
            self.stranded_after_apply(&event);
        }
    }

    /// Evicts a *completed* process instance and every entity it owns (jobs,
    /// timers, message subscriptions, incidents) from hot state, returning
    /// `true` if it was evicted. Process-level message-start subscriptions and
    /// timer-start events, and deployed definitions, are retained (they are not
    /// instance-scoped). No-op for an unknown or still-active instance.
    ///
    /// The engine keeps completed instances by default (so `is_completed`,
    /// `instance`, and the audit trail keep working). A host that has durably
    /// projected the instance's history into a separate read model can call
    /// this to keep hot state bounded to only in-flight work — the engine then
    /// never needs a completed instance again, because no command can target
    /// one (its jobs are settled, its timers fired, its subscriptions closed).
    pub fn evict_instance(&mut self, key: Key) -> bool {
        if !self.is_terminal_instance(key, &|_| false) {
            return false;
        }
        self.remove_instance_set(&BTreeSet::from([key]), &|_| false);
        true
    }

    /// Evicts a batch of completed instances in a single pass. Each instance's
    /// jobs are dropped via the `jobs_by_instance` reverse index, so the cost is
    /// `O(evicted jobs)` rather than `O(total jobs)` — this is the steady-state
    /// exporter path where completions stream in continuously, and a backlog of
    /// in-flight instances must not make every eviction scan the whole job map.
    /// Timers, subscriptions and incidents are not reverse-indexed (they stay
    /// small or empty for job-only processes), so they are pruned with a `retain`
    /// pass. Non-terminal or unknown keys are ignored. Returns the number of
    /// instances evicted. Does **not** shrink the maps — capacity is reused by
    /// the next instances, which is exactly what is wanted under sustained load.
    pub fn evict_instances(&mut self, keys: &[Key]) -> usize {
        self.evict_instances_with(keys, &|_| false)
    }

    /// Evicts a terminal `key` WITHOUT the #2145 release pin — exactly what a
    /// previous-release binary's [`Engine::evict_instance`] did. Exists only so
    /// test fixtures can reproduce the hot cache an older binary left behind
    /// (a completed child evicted while its parent was still parked);
    /// production code must use `evict_instance`.
    #[doc(hidden)]
    pub fn evict_instance_unpinned(&mut self, key: Key) -> bool {
        let terminal = matches!(
            self.state.instances.get(&key).map(|i| i.state),
            Some(ProcessInstanceState::Completed | ProcessInstanceState::Terminated)
        );
        if !terminal {
            return false;
        }
        self.remove_instance_set(&BTreeSet::from([key]), &|_| false);
        true
    }

    /// [`Engine::evict_instances`] for a host with a cold tier: `parent_is_cold`
    /// answers whether an instance key is cold-spilled (not resident), so a
    /// completed child whose parent is cold is retained (#2145, see
    /// [`Engine::is_terminal_instance`]).
    pub fn evict_instances_with(
        &mut self,
        keys: &[Key],
        parent_is_cold: &dyn Fn(Key) -> bool,
    ) -> usize {
        let terminal: BTreeSet<Key> = keys
            .iter()
            .copied()
            .filter(|&k| self.is_terminal_instance(k, parent_is_cold))
            .collect();
        self.remove_instance_set(&terminal, parent_is_cold).len()
    }

    /// Follower-side reaping driven by the partition leader's out-of-band
    /// retirement digest (RF>1): drops the named instances that are TERMINAL in
    /// this replica's own applied state, returning the keys it removed (so the
    /// host can forget their spilled rows). Live, unknown and not-yet-created
    /// keys are ignored.
    ///
    /// The digest is NOT part of the replicated log, so it reaches a follower
    /// at an arbitrary point relative to its apply — typically while it still
    /// lags the leader. The leader names an instance it has already completed;
    /// a lagging follower has not yet applied that completion, so the instance
    /// is still live here, and reaping it would make this replica reject the
    /// completion (`JobNotFound`) the leader applied: a replica divergence that
    /// fail-stops the follower (#1908). So the digest is a pure garbage
    /// collector of state no command can address any more — it never changes
    /// what a later log entry does. An instance still live here is reaped by
    /// a later retirement mark once its terminating entry applied (#4517).
    pub fn retire_instances(&mut self, keys: &[Key]) -> Vec<Key> {
        self.retire_instances_with(keys, &|_| false)
    }

    /// [`Engine::retire_instances`] honouring the host's cold tier (see
    /// [`Engine::evict_instances_with`]).
    pub fn retire_instances_with(
        &mut self,
        keys: &[Key],
        parent_is_cold: &dyn Fn(Key) -> bool,
    ) -> Vec<Key> {
        let terminal: BTreeSet<Key> = keys
            .iter()
            .copied()
            .filter(|&k| self.is_terminal_instance(k, parent_is_cold))
            .collect();
        self.remove_instance_set(&terminal, parent_is_cold)
            .into_iter()
            .collect()
    }

    /// Bounded, leaf-first [`Engine::retire_instances_with`] (#4517): removes at
    /// most `max_remove` terminal instances from the trees rooted at `keys`,
    /// only ones with no resident child, so a wide ended call-activity tree
    /// drains across calls (like [`Engine::retire_below_with`]) instead of
    /// being purged whole for one selected parent. Returns the removed keys and
    /// the terminal `keys` still resident, which a later call retires once
    /// their descendants are gone.
    pub fn retire_instances_leaf_first_with(
        &mut self,
        keys: &[Key],
        max_remove: usize,
        parent_is_cold: &dyn Fn(Key) -> bool,
    ) -> (Vec<Key>, Vec<Key>) {
        // The floor admits one full root-to-leaf descent of the deepest call
        // chain the engine creates, so even `max_remove == 1` always reaches a
        // leaf and makes progress instead of restarting at the same root.
        let visit_budget = max_remove
            .saturating_mul(RETIRE_BELOW_SCAN_FACTOR)
            .max(RETIRE_BELOW_MIN_SCAN)
            .max(super::call_activity::MAX_CALL_ACTIVITY_DEPTH.saturating_add(2));
        let mut victims: BTreeSet<Key> = BTreeSet::new();
        let mut visited = 0usize;
        // Lazy depth-first frames: (instance, last child visited). Children are
        // read one at a time through a range cursor, so a wide tree costs one
        // visit per child actually examined, never a copy of its child set.
        let mut stack: Vec<(Key, Option<Key>)> = Vec::new();
        'roots: for &root in keys {
            if victims.len() >= max_remove || visited >= visit_budget {
                break;
            }
            if !self.is_terminal_instance(root, parent_is_cold) {
                continue;
            }
            stack.clear();
            stack.push((root, None));
            visited = visited.saturating_add(1);
            while let Some(&(k, cursor)) = stack.last() {
                if victims.len() >= max_remove || visited >= visit_budget {
                    break 'roots;
                }
                let children = self.state.children_by_parent.get(&k);
                let next = children.and_then(|c| match cursor {
                    None => c.iter().next().copied(),
                    Some(last) => c
                        .range((Bound::Excluded(last), Bound::Unbounded))
                        .next()
                        .copied(),
                });
                match next {
                    Some(child) => {
                        if let Some(top) = stack.last_mut() {
                            top.1 = Some(child);
                        }
                        visited = visited.saturating_add(1);
                        if self.is_terminal_instance(child, parent_is_cold) {
                            stack.push((child, None));
                        }
                    }
                    None => {
                        stack.pop();
                        if cursor.is_none() {
                            victims.insert(k);
                        }
                    }
                }
            }
        }
        let removed: Vec<Key> = self
            .remove_instance_set(&victims, parent_is_cold)
            .into_iter()
            .collect();
        let deferred = keys
            .iter()
            .copied()
            .filter(|&k| self.is_terminal_instance(k, parent_is_cold))
            .collect();
        (removed, deferred)
    }

    /// Whether `key` is a resident instance that is terminal (completed or
    /// terminated) in this engine's own applied state — the only instances an
    /// out-of-band reap may remove (#1908).
    ///
    /// A completed call-activity child whose parent is still parked on its
    /// call activity is NOT reapable (#2145): it is the only record of the
    /// lost release the stranded-completion safety net replays, so evicting it
    /// would make the repair depend on when this replica's cache was evicted.
    /// The same holds when the parent is not resident but COLD (a legacy,
    /// pre-#2087-pin spill): the engine cannot see the cold parent's tokens,
    /// so `parent_is_cold` (the host's cold-tier lookup) conservatively keeps
    /// the child until the parent is rehydrated and the resident rule decides.
    fn is_terminal_instance(&self, key: Key, parent_is_cold: &dyn Fn(Key) -> bool) -> bool {
        let Some(instance) = self.state.instances.get(&key) else {
            return false;
        };
        let cold_parent = instance.state == ProcessInstanceState::Completed
            && instance.parent_element_instance_key.is_some()
            && instance
                .parent_process_instance_key
                .is_some_and(|p| !self.state.instances.contains_key(&p) && parent_is_cold(p));
        matches!(
            instance.state,
            ProcessInstanceState::Completed | ProcessInstanceState::Terminated
        ) && !self.child_awaits_release(key)
            && !cold_parent
    }

    /// Every resident instance an out-of-band reap may remove (see
    /// [`Engine::retire_instances_with`]).
    pub fn reapable_instances_with<'a>(
        &'a self,
        parent_is_cold: &'a dyn Fn(Key) -> bool,
    ) -> impl Iterator<Item = Key> + 'a {
        self.state
            .instances
            .keys()
            .copied()
            .filter(move |&k| self.is_terminal_instance(k, parent_is_cold))
    }

    /// The retirement low-water mark this partition's **owner** broadcasts to its
    /// follower replicas (consumed by [`Engine::retire_below`]): the smallest
    /// still-`Active` RESIDENT instance key here. It is a hint only: it ignores
    /// cold-spilled (dormant, live) instances and is not ordered with the log, so
    /// a follower reaps only instances below it that are terminal in its OWN
    /// applied state (#1908). When no instance is active,
    /// it is the next key this partition would mint, so a quiescent owner tells its
    /// followers to drop their entire replica backlog. Filtering to `Active`
    /// (rather than the min resident key) is what lets the mark keep advancing even
    /// while the owner still holds terminal shells, so it never pins a follower's
    /// backlog. Cheap: an owner keeps only its in-flight working set active.
    pub fn retirement_low_water(&self) -> Key {
        self.state
            .instances
            .values()
            .filter(|i| matches!(i.state, ProcessInstanceState::Active))
            .map(|i| i.key)
            .min()
            .unwrap_or_else(|| {
                state::compose_key(self.partition_id, self.next_local.saturating_add(1))
            })
    }

    /// Loss-tolerant reconciliation counterpart to the per-key retirement digest:
    /// on a **follower replica**, drops every resident instance below `low_water`
    /// (the owner's [`Engine::retirement_low_water`]) that is TERMINAL in this
    /// replica's own applied state. Bounded by `max_remove` reaped instances per
    /// call so a large backlog drains across ticks without stalling the actor.
    /// Returns the reaped keys (so the host can forget any spilled rows).
    /// Idempotent, and re-sent every tick by the owner.
    ///
    /// The mark is out-of-band (never in the log), so it can be ahead of this
    /// replica's apply — and the owner computes it over RESIDENT instances
    /// only, so it can pass a live cold-spilled backlog instance. Either way
    /// an instance below the mark may still be live HERE; reaping it would
    /// change what a later log entry does on this replica alone (#1908), so
    /// live instances are never touched, exactly like
    /// [`Engine::retire_instances`].
    ///
    /// Reaping is leaf-first: an instance with resident call-activity
    /// children is kept until they are gone, so each call removes at most
    /// `max_remove` instances even across a large ended subtree.
    pub fn retire_below(&mut self, low_water: Key, max_remove: usize) -> Vec<Key> {
        self.retire_below_with(low_water, max_remove, &|_| false)
    }

    /// [`Engine::retire_below`] honouring the host's cold tier (see
    /// [`Engine::evict_instances_with`]).
    pub fn retire_below_with(
        &mut self,
        low_water: Key,
        max_remove: usize,
        parent_is_cold: &dyn Fn(Key) -> bool,
    ) -> Vec<Key> {
        let scan_budget = max_remove
            .saturating_mul(RETIRE_BELOW_SCAN_FACTOR)
            .max(RETIRE_BELOW_MIN_SCAN);
        self.retire_below_scan(low_water, max_remove, scan_budget, parent_is_cold)
    }

    /// [`Engine::retire_below`] with an explicit bound on the number of
    /// resident instances EXAMINED per call (not just reaped): a large live
    /// backlog below the mark must not be rescanned in full every tick on the
    /// single-writer actor. The scan resumes from a cursor and wraps to the
    /// start once it reaches `low_water`, so a terminal instance behind a long
    /// live prefix is still reached within a bounded number of calls.
    #[cfg(test)]
    pub(crate) fn retire_below_bounded(
        &mut self,
        low_water: Key,
        max_remove: usize,
        scan_budget: usize,
    ) -> Vec<Key> {
        self.retire_below_scan(low_water, max_remove, scan_budget, &|_| false)
    }

    fn retire_below_scan(
        &mut self,
        low_water: Key,
        max_remove: usize,
        scan_budget: usize,
        parent_is_cold: &dyn Fn(Key) -> bool,
    ) -> Vec<Key> {
        if self.state.instances.is_empty() || max_remove == 0 || scan_budget == 0 {
            return Vec::new();
        }
        let start = if self.retire_cursor < low_water {
            self.retire_cursor
        } else {
            0
        };
        let mut victims: BTreeSet<Key> = BTreeSet::new();
        let mut next_cursor = 0; // wrap by default: the window reached `low_water`
        for (examined, (&k, _)) in self.state.instances.range(start..low_water).enumerate() {
            if examined == scan_budget || victims.len() == max_remove {
                next_cursor = k;
                break;
            }
            // Leaf-first (#1948): an ended parent is retained until its
            // resident descendants are reaped by earlier calls, so the
            // descendant closure in `remove_instance_set` never expands a
            // single pick past `max_remove` (a wide ended subtree drains across
            // ticks instead of monopolizing the actor in one call).
            if self.is_terminal_instance(k, parent_is_cold)
                && !self.state.children_by_parent.contains_key(&k)
            {
                victims.insert(k);
            }
        }
        self.retire_cursor = next_cursor;
        self.remove_instance_set(&victims, parent_is_cold)
            .into_iter()
            .collect()
    }

    /// Shared removal pass for [`Engine::evict_instances`],
    /// [`Engine::retire_instances`] and [`Engine::retire_below`]: drops every instance in `victims` from hot
    /// state along with its jobs (via the `jobs_by_instance` reverse index, so the
    /// cost is `O(evicted jobs)` not `O(total jobs)`), timers, subscriptions and
    /// incidents. Does **not** shrink the maps — capacity is reused by the next
    /// instances, which is exactly what is wanted under sustained load.
    ///
    /// The set is first closed over each victim's TERMINAL resident call-activity
    /// descendants, and removal goes through the same
    /// [`State::purge_instance_tree`] as history deletion (#1948): evicting an
    /// ended child unlinks it from its parent, so anything left behind under it
    /// (an ended grandchild, retained user tasks) would become unreachable from
    /// the root and survive a later deletion of that root. Returns the keys
    /// actually removed (a superset of the terminal `victims`).
    fn remove_instance_set(
        &mut self,
        victims: &BTreeSet<Key>,
        parent_is_cold: &dyn Fn(Key) -> bool,
    ) -> BTreeSet<Key> {
        let mut closed: BTreeSet<Key> = BTreeSet::new();
        for &victim in victims {
            if closed.contains(&victim) {
                continue;
            }
            for k in self.state.resident_instance_tree(victim) {
                if k == victim || self.is_terminal_instance(k, parent_is_cold) {
                    closed.insert(k);
                }
            }
        }
        if closed.is_empty() {
            return closed;
        }
        if self.track_dirty_vars {
            for key in &closed {
                self.dirty_vars.remove(key);
                self.forgotten_vars.insert(*key);
            }
        }
        for key in &closed {
            self.forget_stranded(*key);
            self.forget_scope_plans_on(*key);
        }
        self.state.purge_instance_tree(&closed);
        for key in &closed {
            self.spill_index.forget(*key);
        }
        closed
    }

    /// Evicts every completed instance (see [`Engine::evict_instance`]) and
    /// shrinks the backing maps so freed capacity is returned. Returns the
    /// number of instances evicted. Intended to run once after a boot replay,
    /// when the read model is already caught up, so recovered hot state holds
    /// only in-flight instances rather than the whole history.
    pub fn evict_completed(&mut self) -> usize {
        self.evict_completed_with(&|_| false)
    }

    /// [`Engine::evict_completed`] honouring the host's cold tier (see
    /// [`Engine::evict_instances_with`]): a completed child whose parent is a
    /// cold (legacy-spilled) instance is retained, because the post-adoption
    /// sweep runs BEFORE the recovery scan can rehydrate that parent (#2145).
    pub fn evict_completed_with(&mut self, parent_is_cold: &dyn Fn(Key) -> bool) -> usize {
        let done: BTreeSet<Key> = self.reapable_instances_with(parent_is_cold).collect();
        let done = self.remove_instance_set(&done, parent_is_cold);
        if !done.is_empty() {
            self.shrink();
        }
        done.len()
    }

    /// Shrinks the capacity of the hot-state maps to fit their live contents,
    /// returning memory freed by eviction back to the allocator. (Rust maps
    /// never shrink on their own, so removal alone does not lower the resident
    /// footprint until this is called.)
    pub fn shrink(&mut self) {
        // Engine-state maps are B-trees (#1662): nodes are freed as entries are
        // removed, so there is no retained hash-table capacity to release.
        // Kept as a stable host API.
    }

    // --- Variable spill: host-managed hot-state memory reclamation. ---
    //
    // The 50 KB-class `variables` payload dominates the per-instance footprint of
    // a large *active* backlog (instances created and parked on a job, waiting for
    // a worker). Such instances are quiescent: the only way their token resumes is
    // job activation followed by completion. So the host can move their variables
    // to a disk-backed store and rehydrate them at activation time, bounding hot
    // RAM the way Zeebe's RocksDB-backed state does — but keeping the in-memory
    // speed for the working set. These methods are pure (no I/O): the host owns the
    // store and decides the policy; the engine only swaps the `Arc` in and out.

    /// Returns `true` when `key`'s variables have been spilled and not yet
    /// rehydrated (so `instance(key).variables` is an empty placeholder).
    pub fn is_variables_spilled(&self, key: Key) -> bool {
        self.state
            .instances
            .get(&key)
            .is_some_and(|i| i.variables_spilled)
    }

    /// Spills `key`'s variables out of hot state: replaces them with an empty
    /// placeholder, marks the instance spilled, and returns the payload for the
    /// host to persist. Returns `None` (a no-op) if the instance does not exist,
    /// is already spilled, or carries no variables — nothing worth spilling.
    ///
    /// Pure: it only moves an `Arc` out of the map. The host must persist the
    /// returned payload and rehydrate it (via [`Engine::rehydrate_variables`])
    /// before any command that reads this instance's variables.
    ///
    /// Only the **root** variable payload is shed — the dominant per-instance
    /// cost of a job-parked backlog. Any non-root scope-local maps
    /// (`scope_variables`: sub-process / multi-instance locals) stay resident;
    /// they ride with the control snapshot and are typically small, and keeping
    /// them in place means a rehydrate need only restore the root before the host
    /// recomputes the merged view via [`Engine::element_variables`].
    pub fn spill_variables(&mut self, key: Key) -> Option<Arc<BTreeMap<String, Value>>> {
        self.spill_index.touch(key);
        let instance = self.state.instances.get_mut(&key)?;
        if instance.variables_spilled || instance.variables.is_empty() {
            return None;
        }
        instance.variables_spilled = true;
        Some(std::mem::take(&mut instance.variables))
    }

    /// Restores previously [spilled](Engine::spill_variables) variables into hot
    /// state. A no-op if the instance is gone. Idempotent with respect to the
    /// spilled flag (clears it regardless).
    ///
    /// #3397: any variable written into the placeholder while the instance was
    /// spilled (a call-activity output mapping, a correlated message's
    /// variables, `SetVariables`) is **newer** than the spilled payload, so it
    /// is merged over the restored set rather than discarded — the newest value
    /// wins. A clean placeholder (the common case) keeps the restored `Arc`
    /// unchanged.
    pub fn rehydrate_variables(&mut self, key: Key, variables: Arc<BTreeMap<String, Value>>) {
        self.spill_index.touch(key);
        if let Some(instance) = self.state.instances.get_mut(&key) {
            let written_while_spilled = std::mem::take(&mut instance.variables);
            instance.variables = if !instance.variables_spilled || written_while_spilled.is_empty()
            {
                variables
            } else {
                let mut merged = Arc::unwrap_or_clone(variables);
                for (name, value) in written_while_spilled.iter() {
                    merged.insert(name.clone(), value.clone());
                }
                Arc::new(merged)
            };
            instance.variables_spilled = false;
        }
    }

    /// The merged, scope-resolved variable view an activated job on
    /// `element_instance_key` should carry: the element's own scope plus every
    /// ancestor scope up to the (now-resident) root, nearer scopes shadowing
    /// farther ones. The host recomputes this **after** rehydrating a spilled
    /// instance's root variables, so a job on a nested scope (sub-process /
    /// multi-instance body or child) regains its full view — the scope-local
    /// bindings stay resident through a spill (only the root payload is shed),
    /// but the merged snapshot handed to a worker must fold the freshly restored
    /// root back in. For a flat (root-only) instance this returns the shared root
    /// `Arc` unchanged, so the flat activation path is byte-identical.
    pub fn element_variables(
        &self,
        instance_key: Key,
        element_instance_key: Key,
    ) -> Arc<BTreeMap<String, Value>> {
        self.variables_for_element(instance_key, element_instance_key)
    }

    /// Picks up to `limit` *resident* spill candidates: `Active` instances that
    /// are parked solely on a job (hold at least one job and have **no** armed
    /// timer or open message subscription), still carry their variables, and are
    /// not already spilled. Returned oldest-key first (keys are monotonic, so the
    /// oldest backlog — least likely to be activated next — is shed first). Used
    /// by the host to choose which instances to spill when hot RAM crosses its
    /// budget.
    ///
    /// Excluding instances with an armed timer or open subscription is a
    /// correctness guard: those tokens can resume the flow **without** going
    /// through job activation (a boundary timer firing, a message correlating),
    /// and the host only rehydrates on activation. Spilling such an instance
    /// would let an async resumption read the empty placeholder variables, so
    /// they are kept resident.
    pub fn spillable_instances(&self, limit: usize) -> Vec<Key> {
        self.spillable_instances_from(Key::MIN, limit)
    }

    /// [`spillable_instances`](Engine::spillable_instances) restricted to keys
    /// `>= from`. Lets a host continue a chunked shed (#2879) where the previous
    /// chunk stopped instead of re-walking the already-spilled oldest prefix.
    pub fn spillable_instances_from(&self, from: Key, limit: usize) -> Vec<Key> {
        if limit == 0 {
            return Vec::new();
        }
        let guarded = self.instances_with_async_token();
        // `instances` is a BTreeMap keyed by monotonic `Key`, so iteration is
        // already oldest-first: stop at `limit` instead of collecting and sorting
        // every candidate (#2879: that full collect+sort was part of the
        // backstop's synchronous shed stall at a deep backlog).
        let mut candidates: Vec<Key> = Vec::with_capacity(limit.min(self.state.instances.len()));
        for (key, instance) in self.state.instances.range(from..) {
            if candidates.len() >= limit {
                break;
            }
            if self.is_spillable(key, instance, &guarded) {
                candidates.push(*key);
            }
        }
        candidates
    }

    /// How many resident instances are spill candidates right now (see
    /// [`Engine::spillable_instances`]). Lets the host size its spill budget
    /// without materialising the key list.
    pub fn resident_spillable_count(&self) -> usize {
        let guarded = self.instances_with_async_token();
        self.state
            .instances
            .iter()
            .filter(|(key, i)| self.is_spillable(key, i, &guarded))
            .count()
    }

    /// [`resident_spillable_count`](Engine::resident_spillable_count) served
    /// from the maintained candidate index (#3214): costs O(instances mutated
    /// since the last call), not O(resident instances). The per-command spill
    /// backstop calls this; the `&self` scan remains the reference definition.
    pub fn spill_candidate_count(&mut self) -> usize {
        self.refresh_spill_index();
        self.spill_index.candidates.len()
    }

    /// [`spillable_instances_from`](Engine::spillable_instances_from) served
    /// from the maintained candidate index (#3214): walks only candidates, so
    /// an oldest-first shed no longer steps over the already-spilled prefix.
    pub fn spill_candidates_from(&mut self, from: Key, limit: usize) -> Vec<Key> {
        self.refresh_spill_index();
        self.spill_index
            .candidates
            .range(from..)
            .take(limit)
            .copied()
            .collect()
    }

    /// Test/bench probe (#3214): instances the spill index has evaluated so
    /// far (incremental re-checks plus full-rebuild visits), so a scaling test
    /// can assert the backstop's per-command cost does not grow with the
    /// resident backlog.
    #[doc(hidden)]
    pub fn spill_index_visits(&self) -> u64 {
        self.spill_index.visits
    }

    /// Test probe (#3214): mutations pending in the spill index (dirty
    /// instances plus unattributed new tokens, plus instances with recorded
    /// tokens), so a test can assert the index stays bounded by resident
    /// state while no host refreshes it.
    #[doc(hidden)]
    pub fn spill_index_pending(&self) -> usize {
        self.spill_index.dirty.len()
            + self.spill_index.new_tokens.len()
            + self.spill_index.tokens.len()
            + self.spill_index.candidates.len()
    }

    /// #3214 drift guard for the engine's own tests: rebuilds the index from
    /// scratch before an event is applied (tests may poke `state` directly
    /// between commands) and returns `true` when the caller must refresh it
    /// incrementally after the event — which, in debug builds, verifies the
    /// event's effect on spillability was attributed. Bounded to small engines
    /// so the backlog-scaling tests stay fast; always `false` outside tests.
    pub(super) fn spill_index_test_baseline(&mut self) -> bool {
        const VERIFY_MAX_INSTANCES: usize = 32;
        if !cfg!(test) || self.state.instances.len() > VERIFY_MAX_INSTANCES {
            return false;
        }
        self.spill_index.invalidate();
        self.refresh_spill_index();
        true
    }

    /// Brings the spill index up to date: a full rebuild when stale, otherwise
    /// a re-evaluation of just the instances touched since the last refresh,
    /// each against its own async tokens (O(changed), never O(retained
    /// timers + subscriptions)).
    pub(super) fn refresh_spill_index(&mut self) {
        let mut index = std::mem::take(&mut self.spill_index);
        if index.stale {
            let guarded = self.instances_with_async_token();
            index.candidates.clear();
            index.tokens.clear();
            for timer in self.state.timers.values() {
                index
                    .tokens
                    .entry(timer.instance_key)
                    .or_default()
                    .insert(timer.key);
            }
            for sub in self.state.message_subscriptions.values() {
                index
                    .tokens
                    .entry(sub.instance_key)
                    .or_default()
                    .insert(sub.key);
            }
            for sub in self.state.signal_subscriptions.values() {
                index
                    .tokens
                    .entry(sub.instance_key)
                    .or_default()
                    .insert(sub.key);
            }
            for sub in self.state.conditional_subscriptions.values() {
                index
                    .tokens
                    .entry(sub.instance_key)
                    .or_default()
                    .insert(sub.key);
            }
            for (key, instance) in &self.state.instances {
                index.visits = index.visits.saturating_add(1);
                if self.is_spillable(key, instance, &guarded) {
                    index.candidates.insert(*key);
                }
            }
            index.stale = false;
            index.dirty.clear();
            index.new_tokens.clear();
        } else {
            for token in std::mem::take(&mut index.new_tokens) {
                index.visits = index.visits.saturating_add(1);
                if let Some((owner, _)) = self.async_token_status(token) {
                    index.tokens.entry(owner).or_default().insert(token);
                    index.dirty.insert(owner);
                }
            }
            let empty = std::collections::BTreeSet::new();
            for key in std::mem::take(&mut index.dirty) {
                index.visits = index.visits.saturating_add(1);
                let Some(instance) = self.state.instances.get(&key) else {
                    index.candidates.remove(&key);
                    index.tokens.remove(&key);
                    continue;
                };
                let mut guarded_here = false;
                if let Some(tokens) = index.tokens.get_mut(&key) {
                    index.visits = index
                        .visits
                        .saturating_add(u64::try_from(tokens.len()).unwrap_or(u64::MAX));
                    tokens.retain(|token| match self.async_token_status(*token) {
                        Some((owner, guarding)) if owner == key => {
                            guarded_here |= guarding;
                            true
                        }
                        _ => false,
                    });
                    if tokens.is_empty() {
                        index.tokens.remove(&key);
                    }
                }
                if !guarded_here && self.is_spillable(&key, instance, &empty) {
                    index.candidates.insert(key);
                } else {
                    index.candidates.remove(&key);
                }
            }
        }
        // Drift guard: every debug-build test re-derives the set from the
        // reference scan, so an unattributed mutation cannot go unnoticed.
        #[cfg(debug_assertions)]
        {
            let guarded = self.instances_with_async_token();
            let expected: BTreeSet<Key> = self
                .state
                .instances
                .iter()
                .filter(|(key, i)| self.is_spillable(key, i, &guarded))
                .map(|(key, _)| *key)
                .collect();
            debug_assert_eq!(
                index.candidates, expected,
                "spill index drifted from the reference spillable scan (#3214)"
            );
        }
        self.spill_index = index;
    }

    /// Total resident instances, regardless of spillability. O(1). Spill
    /// candidates are a strict subset of this set, so a host can use it as a
    /// cheap upper bound: when the whole resident set already fits the spill
    /// budget, [`resident_spillable_count`](Engine::resident_spillable_count) is
    /// guaranteed to as well, letting the host skip that O(N) scan on the hot
    /// command path.
    pub fn resident_instance_count(&self) -> usize {
        self.state.instances.len()
    }

    /// Per-process-definition in-flight instance backlog for this partition:
    /// `(process_id, in_flight_L_P, cumulative_created)`. O(distinct definitions
    /// with live instances) — a handful of small map clones, cheap for the ~1 Hz
    /// monitor tick that aggregates these across the node's partitions to drive
    /// the ADR-0020 Tier-2 per-definition admission compressors. `created` is
    /// monotonic (survives an instance going terminal), so the monitor can
    /// difference it into the create rate `λ_P` even for a definition whose
    /// in-flight count has since returned to zero (and dropped out of `L_P`).
    pub fn backlog_by_process(&self) -> Vec<(String, u64, u64)> {
        self.state
            .created_by_process
            .iter()
            .map(|(pid, created)| {
                let inflight = self
                    .state
                    .inflight_by_process
                    .get(pid)
                    .copied()
                    .unwrap_or(0);
                (pid.clone(), inflight, *created)
            })
            .collect()
    }

    /// Total approximate heap bytes of variables held resident by instances in
    /// this partition (spilled instances hold an empty map, so they contribute
    /// ~0). O(N) over the resident set — call it off the hot path (the 250ms
    /// mem-pressure sampler). This is the decisive attribution gauge for the
    /// burst balloon: if the cluster-wide sum tracks the jemalloc live-heap
    /// peak, the resident instance variables ARE the balloon; if it stays far
    /// below, the balloon is in-flight pipeline copies, not resident variables.
    pub fn resident_variable_bytes(&self) -> u64 {
        self.state
            .instances
            .values()
            .map(|i| {
                let root: u64 = i
                    .variables
                    .values()
                    .map(crate::model::Value::approx_bytes)
                    .sum();
                // Non-root scope-local maps (sub-process / MI-child locals) stay
                // resident through a variable spill, so they count toward the
                // resident footprint too — for a flat (root-only) instance this
                // inner sum is zero and the flat gauge is unchanged.
                let scoped: u64 = i
                    .scope_variables
                    .values()
                    .flat_map(|m| m.values())
                    .map(crate::model::Value::approx_bytes)
                    .sum();
                root + scoped
            })
            .sum()
    }

    /// Whether `instance` (keyed `key`) may have its variables spilled, given the
    /// set of instances that hold an async-resumable token (`guarded`). Shared by
    /// [`spillable_instances`](Engine::spillable_instances) and
    /// [`resident_spillable_count`](Engine::resident_spillable_count) so the
    /// budget accounting and the spill selection never diverge.
    pub(crate) fn is_spillable(
        &self,
        key: &Key,
        instance: &state::ProcessInstance,
        guarded: &std::collections::BTreeSet<Key>,
    ) -> bool {
        instance.state == ProcessInstanceState::Active
            && !instance.variables_spilled
            && !instance.variables.is_empty()
            && !guarded.contains(key)
            && self
                .state
                .jobs_by_instance
                .get(key)
                .is_some_and(|jobs| !jobs.is_empty())
    }

    /// `(owner instance, guards it)` for an async token key: whether the timer
    /// or subscription is in a state that can resume the flow without job
    /// activation (the per-token half of
    /// [`instances_with_async_token`](Engine::instances_with_async_token)).
    pub(crate) fn async_token_status(&self, token: Key) -> Option<(Key, bool)> {
        use state::MessageSubscriptionState as S;
        if let Some(t) = self.state.timers.get(&token) {
            return Some((t.instance_key, t.state == state::TimerState::Created));
        }
        if let Some(s) = self.state.message_subscriptions.get(&token) {
            return Some((s.instance_key, matches!(s.state, S::Open | S::Opening)));
        }
        if let Some(s) = self.state.conditional_subscriptions.get(&token) {
            return Some((s.instance_key, s.state == S::Open));
        }
        if let Some(s) = self.state.signal_subscriptions.get(&token) {
            return Some((s.instance_key, matches!(s.state, S::Open | S::Opening)));
        }
        None
    }

    /// The set of instance keys holding a token that can resume the flow without
    /// job activation: an armed (`Created`) timer or an open message
    /// subscription (message, conditional or signal). Empty (and allocation-free on the fast path) when no timers
    /// or subscriptions exist — the common case under a create-heavy backlog.
    pub(crate) fn instances_with_async_token(&self) -> std::collections::BTreeSet<Key> {
        let mut guarded = std::collections::BTreeSet::new();
        if self.state.timers.is_empty()
            && self.state.message_subscriptions.is_empty()
            && self.state.conditional_subscriptions.is_empty()
            && self.state.signal_subscriptions.is_empty()
        {
            return guarded;
        }
        for timer in self.state.timers.values() {
            if timer.state == state::TimerState::Created {
                guarded.insert(timer.instance_key);
            }
        }
        for sub in self.state.message_subscriptions.values() {
            if matches!(
                sub.state,
                state::MessageSubscriptionState::Open | state::MessageSubscriptionState::Opening
            ) {
                guarded.insert(sub.instance_key);
            }
        }
        // A conditional catch/boundary can resume without job activation (a later
        // variable update flips its condition), so keep those instances resident.
        for sub in self.state.conditional_subscriptions.values() {
            if sub.state == state::MessageSubscriptionState::Open {
                guarded.insert(sub.instance_key);
            }
        }
        // A signal catch/boundary resumes on a broadcast, also without job
        // activation (#2126 review): shedding its variables would let the
        // broadcast advance it against the empty spill placeholder.
        for sub in self.state.signal_subscriptions.values() {
            if matches!(
                sub.state,
                state::MessageSubscriptionState::Open | state::MessageSubscriptionState::Opening
            ) {
                guarded.insert(sub.instance_key);
            }
        }
        guarded
    }

    // --- Cold spill: host-managed eviction of whole idle instances. ---
    //
    // Variable spill (above) sheds only the `variables` of a job-parked instance,
    // rehydrated at activation. It deliberately keeps instances parked on a timer
    // or message resident, because those resume *without* job activation. But the
    // long-lived, low-throughput workload — tens of thousands of instances each
    // waiting hours or days on a timer or an incoming message — is exactly those
    // instances, and their resident control state (the `active`/`scopes`/`join_*`
    // maps and the owned job/timer/subscription records) is what grows hot RAM
    // with the parked backlog even while nothing runs.
    //
    // Cold spill moves such an instance out of hot state *in full*: the host takes
    // a [`state::InstanceSnapshot`], persists it, and keeps only a slim routing
    // index (the instance's job keys, message name/correlation keys and timer
    // due-times) resident, so an event that targets the instance can rehydrate it
    // on demand. As with variable spill these methods are pure — no I/O: the host
    // owns the store, the index and the policy; the engine only lifts the instance
    // in and out of its maps and keeps its derived indices consistent.

    /// Picks up to `limit` *idle* cold-spill candidates: `Active` instances that
    /// hold at least one parked token and have **no activated (locked) job** — so
    /// no worker is mid-task on them and they are genuinely dormant. Returned
    /// oldest-key first (keys are monotonic, so the coldest backlog is shed
    /// first), the LRU order the host evicts in under memory pressure.
    ///
    /// Unlike [`spillable_instances`](Engine::spillable_instances) (variable
    /// spill) this **includes** instances parked on a timer or message — the
    /// whole point, since those are the long-lived waits — because the host
    /// rehydrates a cold instance on *any* targeting event (timer fire, message
    /// correlation, job activation or a direct command), not only activation.
    pub fn cold_spillable_instances(&self, limit: usize) -> Vec<Key> {
        if limit == 0 {
            return Vec::new();
        }
        let pinned = self.resume_pinned_instances();
        let mut candidates: Vec<Key> = self
            .state
            .instances
            .iter()
            .filter(|(key, i)| self.is_cold_spillable(key, i, &pinned))
            .map(|(key, _)| *key)
            .collect();
        candidates.sort_unstable();
        candidates.truncate(limit);
        candidates
    }

    /// How many resident instances are cold-spill candidates right now (see
    /// [`Engine::cold_spillable_instances`]).
    pub fn cold_spillable_count(&self) -> usize {
        let pinned = self.resume_pinned_instances();
        self.state
            .instances
            .iter()
            .filter(|(key, i)| self.is_cold_spillable(key, i, &pinned))
            .count()
    }

    /// Whether `instance` (keyed `key`) is an idle cold-spill candidate: `Active`,
    /// holding at least one parked token, and owning no job that currently holds
    /// an activation lock (a locked job means a worker is mid-task — keep it hot),
    /// and not owing a resume handshake (`pinned`, see
    /// [`Self::resume_pinned_instances`]): [`Engine::snapshot_instance`] refuses
    /// those, so offering one would let a batch of pinned instances starve the
    /// spill sweep of eligible ones (#2012).
    pub(crate) fn is_cold_spillable(
        &self,
        key: &Key,
        instance: &state::ProcessInstance,
        pinned: &std::collections::BTreeSet<Key>,
    ) -> bool {
        if instance.state != ProcessInstanceState::Active
            || instance.active.is_empty()
            || instance.variables_spilled
            || pinned.contains(key)
            // #2145: a stranded instance stays resident, so the safety net's
            // resident scan finds it whatever this replica's spill history.
            || self.is_stranded(*key)
            // #2661: a descendant halted by a chunked cancel stays resident,
            // so the ancestor walk of `cancel_is_pending` keeps seeing it.
            || self.cancel_is_pending(*key)
        {
            return false;
        }
        match self.state.jobs_by_instance.get(key) {
            Some(jobs) => !jobs.iter().any(|j| self.state.activated_jobs.contains(j)),
            None => true,
        }
    }

    /// The instances that owe a resume handshake (#1949: a subscription with
    /// `resume_pending`) and so must stay resident until it is confirmed. The
    /// single predicate shared by spill eligibility and the snapshot safety
    /// check (#2012), so the two can never disagree.
    ///
    /// Also pins every legacy event-gateway cutover blocker (#2004, #2047
    /// review; [`state::State::is_legacy_event_gateway_blocker`]): the
    /// cutover decision sees resident instances only, so a cold-spilled
    /// legacy race would let replicas with different spill histories decide
    /// the latch differently. Unneeded once latched (no legacy state exists).
    fn resume_pinned_instances(&self) -> std::collections::BTreeSet<Key> {
        let mut pinned: std::collections::BTreeSet<Key> = self
            .state
            .message_subscriptions
            .values()
            .filter(|s| s.resume_pending)
            .map(|s| s.instance_key)
            .collect();
        // #2087: a call-activity parent parked on a live resident child. The
        // child's completion releases the parent through a RESIDENT lookup
        // (`call_activity_completion_step`); a cold parent would be missed and
        // stay wedged on its call activity forever. Keep it hot until the
        // child finishes (a parent of a *cold* child is paged back in with
        // the child by the host: see the journal's ancestor rehydration).
        for parent in self.state.children_by_parent.keys() {
            // Retained releases are pinned in one pass below.
            if self.has_live_or_awaiting_resident_child(*parent) {
                pinned.insert(*parent);
            }
        }
        // #2118: a retained, unconsumed release pins its parent even after
        // the completed child shell is evicted (no `children_by_parent`
        // entry is left to visit above), matching `snapshot_instance`.
        for release in self.state.pending_call_releases.values() {
            pinned.insert(release.parent_instance_key);
        }
        if !self.state.event_gateway_runtime_latched {
            for (key, instance) in &self.state.instances {
                if self.state.is_legacy_event_gateway_blocker(instance) {
                    pinned.insert(*key);
                }
            }
        }
        pinned
    }

    /// Lifts an idle instance and every entity it owns (jobs, timers, message
    /// subscriptions, user tasks, incidents) out of hot state, returning a
    /// self-contained [`state::InstanceSnapshot`] for the host to persist. The
    /// engine's derived job indices are kept consistent (each job is deindexed as
    /// it leaves). Returns `None` — a no-op — for an unknown or terminal instance.
    ///
    /// If the instance's variables were previously variable-spilled the snapshot
    /// would capture an empty placeholder, so this refuses (returns `None`) while
    /// `variables_spilled` is set: the host must rehydrate the variables first so
    /// the cold snapshot is authoritative.
    pub fn snapshot_instance(&mut self, key: Key) -> Option<state::InstanceSnapshot> {
        let instance = self.state.instances.get(&key)?;
        if instance.state != ProcessInstanceState::Active || instance.variables_spilled {
            return None;
        }
        // An owed resume handshake (#1949) is re-driven from the RESIDENT
        // subscription scan (`pending_resume_handshakes`); cold-spilling it
        // would hide that recovery intent until a later rehydrate, stranding
        // the message partition's backlog. Keep it resident until confirmed.
        // A legacy event-gateway cutover blocker stays resident too (#2047
        // review): checked per instance here, not via the O(N) pinned set.
        if !self.state.event_gateway_runtime_latched
            && self.state.is_legacy_event_gateway_blocker(instance)
        {
            return None;
        }
        if self
            .state
            .message_subscriptions
            .values()
            .any(|s| s.resume_pending && s.instance_key == key)
        {
            return None;
        }
        // #2087: never lift a parent out from under a live resident child —
        // the child's completion could not find it to release the call
        // activity (same predicate as `resume_pinned_instances`).
        if self.has_live_resident_child(key) {
            return None;
        }
        // #2145: same rule as `is_cold_spillable` — a stranded instance stays
        // resident so the safety net sees it on every replica.
        if self.is_stranded(key) {
            return None;
        }
        // #2661: same rule as `is_cold_spillable` — an instance under a
        // chunked cancel (itself or via an ancestor) stays resident.
        if self.cancel_is_pending(key) {
            return None;
        }
        self.lift_instance(key)
    }

    /// Lifts `key` out of hot state WITHOUT the residency pins of
    /// [`Engine::snapshot_instance`]. Exists only so host test fixtures can
    /// construct the legacy (pre-#2087/#2145-pin) cold residency an older
    /// binary left on disk; production code must use `snapshot_instance`.
    #[doc(hidden)]
    pub fn snapshot_instance_unpinned(&mut self, key: Key) -> Option<state::InstanceSnapshot> {
        let instance = self.state.instances.get(&key)?;
        if instance.state != ProcessInstanceState::Active || instance.variables_spilled {
            return None;
        }
        self.lift_instance(key)
    }

    fn lift_instance(&mut self, key: Key) -> Option<state::InstanceSnapshot> {
        self.spill_index.forget(key);
        self.forget_scope_plans_on(key);
        let mut jobs = Vec::new();
        if let Some(job_keys) = self.state.jobs_by_instance.remove(&key) {
            for job_key in job_keys {
                if let Some(job) = self.state.jobs.remove(&job_key) {
                    self.state.deindex_job(&job.job_type, job_key, job.priority);
                    jobs.push(job);
                }
            }
        }

        let timers = drain_owned(&mut self.state.timers, key);
        for timer in &timers {
            self.state.deindex_timer(timer);
        }
        let message_subscriptions = drain_owned(&mut self.state.message_subscriptions, key);
        let signal_subscriptions = drain_owned(&mut self.state.signal_subscriptions, key);
        let conditional_subscriptions = drain_owned(&mut self.state.conditional_subscriptions, key);
        let user_tasks = drain_owned(&mut self.state.user_tasks, key);
        let incidents = drain_owned(&mut self.state.incidents, key);
        self.state
            .forget_element_resources(crate::state::element_index::RemovedResources {
                jobs: &jobs,
                timers: &timers,
                message_subscriptions: &message_subscriptions,
                signal_subscriptions: &signal_subscriptions,
                conditional_subscriptions: &conditional_subscriptions,
                user_tasks: &user_tasks,
                incidents: &incidents,
            });

        if self.state.instances.contains_key(&key) {
            self.forget_stranded(key);
        }
        let instance = self.state.remove_instance(key)?;
        // #3237: the lifted tokens leave state without an event, so drop any
        // still-unattributed ones and keep pending work bounded by residency.
        for token in timers
            .iter()
            .map(|t| t.key)
            .chain(message_subscriptions.iter().map(|s| s.key))
            .chain(signal_subscriptions.iter().map(|s| s.key))
            .chain(conditional_subscriptions.iter().map(|s| s.key))
        {
            self.spill_index.forget_token(token);
        }
        self.spill_index.bound_pending(self.state.instances.len());
        Some(state::InstanceSnapshot {
            instance,
            jobs,
            timers,
            message_subscriptions,
            signal_subscriptions,
            conditional_subscriptions,
            user_tasks,
            incidents,
        })
    }

    /// Restores a previously [snapshotted](Engine::snapshot_instance) instance
    /// into hot state, re-inserting every owned entity and rebuilding the derived
    /// job indices, so command processing sees exactly the state that was lifted
    /// out. Idempotent-ish: re-inserting keys that already exist overwrites them.
    pub fn rehydrate_instance(&mut self, snapshot: state::InstanceSnapshot) {
        self.spill_index.touch(snapshot.instance.key);
        for timer in &snapshot.timers {
            self.spill_index.touch_token(timer.key);
        }
        for sub in &snapshot.message_subscriptions {
            self.spill_index.touch_token(sub.key);
        }
        for sub in &snapshot.signal_subscriptions {
            self.spill_index.touch_token(sub.key);
        }
        for sub in &snapshot.conditional_subscriptions {
            self.spill_index.touch_token(sub.key);
        }
        // Rehydration re-inserts conditional subscriptions with their ORIGINAL
        // (old) keys, below a retained conditional index's watermark, where
        // `absorb_fresh` would never see them (#3340 review r4955217494). Any
        // path that adds subscriptions outside key-minting order must drop the
        // index so the next evaluation rebuilds it from the full state.
        self.conditional_index = None;
        let key = snapshot.instance.key;
        // Before too: the snapshot may overwrite a resident instance.
        self.forget_scope_plans_on(key);
        state::restore_instance_snapshot(&mut self.state, snapshot);
        self.forget_scope_plans_on(key);
        // #3237: rehydration records tokens without an event; bound them.
        self.spill_index.bound_pending(self.state.instances.len());
        self.stranded_watch.touch(key, &self.state.instances);
    }

    /// Streaming/sidecar snapshot support (#1337): lifts **every** instance —
    /// active or terminal, resident or variable-spilled — and the entities it
    /// owns out of a cloned [`State`], returning `(control, instances)` where
    /// `control` is the same state with `instances` emptied and `instances` is
    /// one self-contained [`state::InstanceSnapshot`] per instance.
    ///
    /// Unlike [`snapshot_instance`](Engine::snapshot_instance) this is a *snapshot
    /// decomposition*, not a cold-spill eviction: it runs on a throwaway clone the
    /// caller already owns, keeps terminal instances (a snapshot must carry them
    /// so the read-model eviction and owed-activation rebuild still see them), and
    /// keeps variable-spilled instances (the host resolves their payloads from the
    /// spill tier as it streams each one out — that resolution is the whole point
    /// of the sidecar, so the spilled set is never folded into one in-memory
    /// state). The derived job indices are left as-is in `control` (they are
    /// derived from `jobs`, which the host reassembles on restore), so the control
    /// half is still a valid [`State`] skeleton.
    ///
    /// The host drops each returned `InstanceSnapshot` right after its chunk is
    /// flushed, so the peak heap is bounded by the chunk, not the working set.
    #[cfg(feature = "serde")]
    pub fn decompose_state_for_streaming(
        mut state: State,
    ) -> (State, Vec<state::InstanceSnapshot>) {
        // Every instance is moved out, so take the map wholesale instead of
        // removing key by key (#2840: per-key B-tree removal was ~half of the
        // actor-side capture at a 300k backlog).
        let instances = std::mem::take(&mut state.instances);
        // The element-resource index (#3349) is serde-skipped: drop it in one
        // operation instead of a B-tree deletion per lifted record, and rebuild
        // it below from only what stays in the control half.
        state.element_resources = Default::default();
        // Group every owned-entity map by owning instance in ONE pass each, so
        // decomposition is linear in (instances + entities) — a per-instance
        // `drain_owned` rescan would be quadratic with a backlog (#1476).
        // The owner set is built straight from the map's keys: no intermediate
        // key buffer is materialized alongside it (#3424).
        let owners: BTreeSet<Key> = instances.keys().copied().collect();
        let mut timers_by = group_owned(&mut state.timers, &owners);
        for timer in timers_by.values().flatten() {
            state.armed_timers_by_due.remove(&(timer.due_at, timer.key));
        }
        let mut msg_by = group_owned(&mut state.message_subscriptions, &owners);
        let mut sig_by = group_owned(&mut state.signal_subscriptions, &owners);
        let mut cond_by = group_owned(&mut state.conditional_subscriptions, &owners);
        let mut ut_by = group_owned(&mut state.user_tasks, &owners);
        let mut inc_by = group_owned(&mut state.incidents, &owners);
        let mut out = Vec::with_capacity(instances.len());
        for (key, instance) in instances {
            // Every job this instance owns, gathered without disturbing the
            // control half's `jobs` map membership for other instances. Each job
            // is also removed from the derived activatable/activated indices, and
            // the instance's `jobs_by_instance` entry is dropped, so the control
            // skeleton's derived indices stay consistent with the maps drained
            // out of it (no dangling index entries pointing at removed jobs).
            let mut jobs = Vec::new();
            if let Some(job_keys) = state.jobs_by_instance.remove(&key) {
                for job_key in job_keys {
                    if let Some(job) = state.jobs.remove(&job_key) {
                        // Keep the control skeleton's derived job indices
                        // consistent with the drained `jobs` map (no dangling
                        // index entries pointing at removed jobs).
                        state.deindex_job(&job.job_type, job_key, job.priority);
                        jobs.push(job);
                    }
                }
            }
            let timers = timers_by.remove(&key).unwrap_or_default();
            let message_subscriptions = msg_by.remove(&key).unwrap_or_default();
            let signal_subscriptions = sig_by.remove(&key).unwrap_or_default();
            let conditional_subscriptions = cond_by.remove(&key).unwrap_or_default();
            let user_tasks = ut_by.remove(&key).unwrap_or_default();
            let incidents = inc_by.remove(&key).unwrap_or_default();
            if let Some(parent) = instance.parent_process_instance_key {
                state.unlink_child(parent, key);
            }
            out.push(state::InstanceSnapshot {
                instance,
                jobs,
                timers,
                message_subscriptions,
                signal_subscriptions,
                conditional_subscriptions,
                user_tasks,
                incidents,
            });
        }
        state.rebuild_element_resource_index();
        (state, out)
    }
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
/// Version `6` is written once the `start-dispatch-ack-v1` latch is recorded
/// (#2404): the snapshot then carries acknowledgement-protocol state
/// (`State::start_dispatch_ack_latched`, pending start dispatches, and the
/// per-sender low watermarks `State::start_dispatch_watermarks`, #2501) that a
/// pre-#2404 build would silently drop, serde ignoring the unknown fields.
/// Writing v6 makes such a build fail it closed as `FormatMismatch` and fall
/// back to replay, which rejects the latch event (one-way latch, rollback
/// refused). Before the latch the payload holds none of that state, so it is
/// still written as [`PRE_START_DISPATCH_ACK_SNAPSHOT_FORMAT_VERSION`]: an old
/// member of a mixed-version cluster can install a new leader's snapshot at
/// every step of a rolling upgrade. Pick the version to write with
/// [`snapshot_format_version`].
/// Version `7` is written once the partition has recorded a chunked fan-out
/// continuation (`State::fanout_continuations_latched`, #2660). The payload
/// then may carry `State::pending_fanouts` (#2578), which a pre-#2578 build
/// would silently drop (serde ignores unknown fields), losing the remaining
/// signal deliveries or stranding a chunked cancel. Writing v7 makes such a
/// build refuse the snapshot as `FormatMismatch` and fall back to replay,
/// which rejects the unknown `FanoutContinuationRecorded` variant (fail
/// closed, #1066). The field is additive, so this build reads v5/v6
/// snapshots unchanged. Before the latch the snapshot keeps the version
/// [`snapshot_format_version`] picks from the earlier latches, so an old
/// member of a mixed-version cluster can install it mid-roll.
///
/// Version `8` is written once the partition has applied or staged the
/// replicated authorization enforcement policy
/// (`State::enforcement_policy_required`, #2827). A pre-#2827 build would
/// silently drop `IdentityState::enforcement` (an unknown field) and decide
/// without the policy; writing v8 makes it refuse the snapshot as
/// `FormatMismatch` and fall back to replay, which rejects the unknown
/// `EnforcementPolicySet` record (fail closed). Before the policy the
/// snapshot keeps the version the earlier latches pick.
///
/// Version `9` is written once the state depends on identity revisions
/// (`State::identity_revision_required`, #2803). A pre-#2803 build would
/// silently drop `IdentityState::revision` / `entity_revisions` (unknown
/// fields) and so lose the stale-sync and tombstone guards; this matters
/// most after the stamped log entries were compacted away, when only the
/// snapshot remains. Writing v9 makes such a build refuse the snapshot as
/// `FormatMismatch` and fall back to replay, which fails closed. Before
/// revisions the snapshot keeps the version the earlier latches pick.
///
/// Version `10` is written once the partition has applied or staged a process
/// definition carrying an inline-FEEL script-task ad-hoc tool
/// (`State::adhoc_script_tools_latched`, #2906). A pre-#2906 build cannot
/// decode that tool kind; writing v10 makes it refuse the snapshot as a typed
/// `FormatMismatch` (and fall back to replay, which rejects the definition,
/// fail closed) rather than fail mid-decode. Before any script tool the
/// snapshot keeps the version the earlier latches pick.
///
/// Version `11` is written once the partition has recorded a forced
/// teardown continuation (`State::fanout_teardown_latched`, #3558) but
/// neither later latch: see
/// [`PRE_ENFORCEMENT_POLICY_V2_SNAPSHOT_FORMAT_VERSION`].
///
/// Version `12` is written once the partition has recorded the
/// enforcement-policy downgrade fence (`State::enforcement_policy_fenced`,
/// #3597), whatever older latch is set, but not the boundary latch: see
/// [`PRE_BOUNDARY_CANCELING_LISTENERS_SNAPSHOT_FORMAT_VERSION`].
///
/// Version `13` is written once the partition has recorded the
/// `boundary-canceling-listeners-v1` latch
/// (`State::boundary_canceling_listeners_latched`, #3464), whatever other
/// latch is set. The payload then may carry a user task's
/// `PendingUserTaskTransition::interrupting_boundary`, which a pre-#3464
/// build would silently drop (with the latch), so completing a restored
/// canceling listener would cancel the task without ever taking the
/// boundary's flow. Writing v13 makes such a build refuse the snapshot as
/// `FormatMismatch` and fall back to replay, which rejects the unknown
/// `BoundaryCancelingListenersActivated` variant (fail closed). Before the
/// latch the snapshot keeps the version the earlier latches pick. A
/// partition holding the latch but no revisioned configuration write
/// writes it: see [`PRE_CONFIG_DISTRIBUTION_SNAPSHOT_FORMAT_VERSION`].
///
/// Version `14` is written once the state depends on revisioned
/// configuration distribution (`State::config_distribution_required`,
/// #3606), whatever other latch is set. A pre-#3606 build would silently drop
/// the cluster-variable and global-listener `revision` / `revisions` /
/// `pending` fields (unknown fields) and so lose tombstones and pending
/// distributions; this matters most after the version-fenced log entries were
/// compacted away, when only the snapshot remains. Writing v14 makes such a
/// build refuse the snapshot as `FormatMismatch` and fall back to replay,
/// which fails closed. A partition that also staged a scope teardown writes
/// version `15`: see [`PRE_SCOPE_TEARDOWN_STAGES_SNAPSHOT_FORMAT_VERSION`].
///
/// Version `15` is written once the partition recorded a scope teardown under
/// the staged announcement semantics (`State::scope_teardown_staged`, #3698),
/// whatever other latch is set. Its pending continuations may then hold a
/// partial `announced` prefix and announcement-stage records, which a
/// pre-#3698 build would misread (running a stage as a teardown chunk and
/// never announcing the outstanding containers). Writing v15 makes such a
/// build refuse the snapshot as `FormatMismatch` and fall back to replay,
/// which rejects the journaled [`crate::Event::ScopeTeardownStaged`] as
/// `UnknownVariant` (fail closed). A partition that also staged a signal
/// recipient output writes version `16`: see
/// [`PRE_SIGNAL_OUTPUT_STAGING_SNAPSHOT_FORMAT_VERSION`].
///
/// Version `16` is written once the partition journaled a staged signal
/// recipient output (`State::signal_output_staging_latched`, #3611, #4052),
/// whatever other latch is set. Its `staged_signal_outputs` buffer (and the
/// instance halt it implies) is an unknown field a pre-#3611 build would
/// silently drop. Writing v16 makes such a build refuse the snapshot as
/// `FormatMismatch` and fall back to replay, which rejects the journaled
/// [`crate::Event::SignalOutputStaged`] as `UnknownVariant` (fail closed).
/// A partition that also recorded the ad-hoc container outputs latch writes
/// version `17`: see [`PRE_ADHOC_CONTAINER_OUTPUTS_SNAPSHOT_FORMAT_VERSION`].
///
/// Version `17` is written once the partition recorded the one-way
/// `adhoc-container-outputs-v1` activation latch
/// (`State::adhoc_container_outputs_latched`, #4222), whatever other latch is
/// set. A pre-#4222 build would silently drop the latch and complete a later
/// ad-hoc sub-process without its output mappings. Writing v17 makes such a
/// build refuse the snapshot as `FormatMismatch` and fall back to replay,
/// which rejects the journaled
/// [`crate::Event::AdhocContainerOutputsActivated`] as `UnknownVariant`
/// (fail closed). A partition that also activated a capability through the
/// generic latch writes version `18`: see
/// [`PRE_CAPABILITY_ACTIVATION_SNAPSHOT_FORMAT_VERSION`].
///
/// Version `18` is written once the partition activated any capability
/// through the generic one-way latch (`State::activated_capabilities`,
/// #4237), whatever other latch is set. A pre-#4237 build would silently
/// drop the set and switch the activated features back off while a member is
/// down. Writing v18 makes such a build refuse the snapshot as
/// `FormatMismatch` and fall back to replay, which rejects the journaled
/// [`crate::Event::CapabilitiesActivated`] as `UnknownVariant` (fail closed).
pub const SNAPSHOT_FORMAT_VERSION: u32 = 18;

/// The snapshot format version written once the ad-hoc container outputs
/// latch was recorded (#4222), whatever older latch is set, but no
/// capability was activated through the generic latch (#4237): the newest
/// format a pre-#4237 build reads. See [`SNAPSHOT_FORMAT_VERSION`].
pub const PRE_CAPABILITY_ACTIVATION_SNAPSHOT_FORMAT_VERSION: u32 = 17;

/// The snapshot format version written once a signal recipient output was
/// staged (#3611, #4052), whatever older latch is set, but the ad-hoc
/// container outputs latch was never recorded (#4222): the newest format a
/// pre-#4222 build reads. See [`SNAPSHOT_FORMAT_VERSION`].
pub const PRE_ADHOC_CONTAINER_OUTPUTS_SNAPSHOT_FORMAT_VERSION: u32 = 16;

/// The snapshot format version written once a scope teardown was staged
/// (#3698), whatever older latch is set, but no signal recipient output was
/// ever staged (#3611, #4052): the newest format a pre-#3611 build reads. See
/// [`SNAPSHOT_FORMAT_VERSION`].
pub const PRE_SIGNAL_OUTPUT_STAGING_SNAPSHOT_FORMAT_VERSION: u32 = 15;

/// The snapshot format version written once the state depends on revisioned
/// configuration distribution (#3606), whatever older latch is set, but no
/// scope teardown was ever staged (#3698): the newest format a pre-#3698
/// build reads. See [`SNAPSHOT_FORMAT_VERSION`].
pub const PRE_SCOPE_TEARDOWN_STAGES_SNAPSHOT_FORMAT_VERSION: u32 = 14;

/// The snapshot format version written once the partition has recorded the
/// `boundary-canceling-listeners-v1` latch (#3464), whatever older latch is
/// set, but no revisioned configuration write ever applied (#3606): the
/// newest format a pre-#3606 build reads. See [`SNAPSHOT_FORMAT_VERSION`].
pub const PRE_CONFIG_DISTRIBUTION_SNAPSHOT_FORMAT_VERSION: u32 = 13;

/// The snapshot format version written once the partition has recorded the
/// enforcement-policy downgrade fence (`State::enforcement_policy_fenced`,
/// #3597), whatever older latch is set, but never recorded the boundary
/// `canceling`-listener latch (#3464): the newest format a pre-#3464 build
/// reads. v0.21 through v0.24.1 read up to version `10` (and the releases
/// before #3455 up to `11`); those before v0.24.1 decode the policy but run
/// no per-command check: a node downgraded onto such a snapshot would apply
/// attributed commands unchecked. Writing v12 makes every one of them refuse
/// the snapshot as `FormatMismatch`, and their replay-migrator fallback
/// rejects the journaled [`crate::Event::EnforcementPolicyFenced`] as
/// `UnknownVariant` (fail closed), so the fence survives compaction of the
/// stamped Raft entries.
///
/// Until the fence (a rolling upgrade from v0.24.1, whose voters cannot read
/// v12), a policy-bearing state keeps the pre-#3455 ordering: version `8`
/// ([`PRE_IDENTITY_REVISION_SNAPSHOT_FORMAT_VERSION`]) unless a newer latch
/// picks a higher one. See [`SNAPSHOT_FORMAT_VERSION`].
pub const PRE_BOUNDARY_CANCELING_LISTENERS_SNAPSHOT_FORMAT_VERSION: u32 = 12;

/// The snapshot format version written once the partition has recorded a
/// forced teardown continuation (`State::fanout_teardown_latched`, #3558) but
/// the enforcement policy was never applied or staged (#3455): the newest
/// format a release before #3455 reads. A pre-#3049 build silently drops the
/// unknown `forced` flag of a `CancelInstance` continuation and would run the
/// torn-down descendants' `canceling` listeners; writing v11 makes it refuse
/// the snapshot as a typed `FormatMismatch` instead. Its migrate-by-replay
/// fallback is fenced too: the journal carries an
/// [`crate::Event::FanoutTeardownForced`] before the first forced record, a
/// variant such a build rejects as `UnknownVariant` (fail closed). See
/// [`PRE_BOUNDARY_CANCELING_LISTENERS_SNAPSHOT_FORMAT_VERSION`].
pub const PRE_ENFORCEMENT_POLICY_V2_SNAPSHOT_FORMAT_VERSION: u32 = 11;

/// The snapshot format version written once a script-task ad-hoc tool was
/// deployed or staged but neither a forced teardown continuation (#3558) nor
/// the enforcement policy (#3455) ever was: the newest format a pre-#3049
/// build reads. See [`SNAPSHOT_FORMAT_VERSION`].
pub const PRE_FANOUT_TEARDOWN_SNAPSHOT_FORMAT_VERSION: u32 = 10;

/// The snapshot format version written once identity revisions were
/// depended on but no script-task ad-hoc tool ever was (#2906): the newest
/// format a pre-#2906 build reads. See [`SNAPSHOT_FORMAT_VERSION`].
pub const PRE_ADHOC_SCRIPT_TOOLS_SNAPSHOT_FORMAT_VERSION: u32 = 9;

/// The snapshot format version written once the enforcement policy was
/// applied or staged but neither the #3597 downgrade fence nor identity
/// revisions ever were: the newest format a pre-#2803 build reads, and the
/// format a v0.24.1 voter reads during the rolling transition (#3597). See
/// [`SNAPSHOT_FORMAT_VERSION`].
pub const PRE_IDENTITY_REVISION_SNAPSHOT_FORMAT_VERSION: u32 = 8;

/// The snapshot format version written once a fan-out continuation was
/// recorded but the enforcement policy never was (#2827): the newest format
/// a pre-#2827 build reads. See [`SNAPSHOT_FORMAT_VERSION`].
pub const PRE_ENFORCEMENT_POLICY_SNAPSHOT_FORMAT_VERSION: u32 = 7;

/// The snapshot format version written while the `start-dispatch-ack-v1` latch
/// is not recorded (#2404): the newest format a pre-#2404 build reads. See
/// [`SNAPSHOT_FORMAT_VERSION`].
pub const PRE_START_DISPATCH_ACK_SNAPSHOT_FORMAT_VERSION: u32 = 5;

/// The snapshot format version written once the `start-dispatch-ack-v1` latch
/// is recorded but no fan-out continuation ever was (#2660): the newest
/// format a pre-#2578 build reads. See [`SNAPSHOT_FORMAT_VERSION`].
pub const PRE_FANOUT_CONTINUATION_SNAPSHOT_FORMAT_VERSION: u32 = 6;

/// The snapshot format version to WRITE for a snapshot whose state has the
/// given one-way latches: [`SNAPSHOT_FORMAT_VERSION`] once any capability is
/// activated through the generic latch (#4237), else
/// [`PRE_CAPABILITY_ACTIVATION_SNAPSHOT_FORMAT_VERSION`] once the ad-hoc
/// container outputs latch is recorded (#4222), else
/// [`PRE_ADHOC_CONTAINER_OUTPUTS_SNAPSHOT_FORMAT_VERSION`] once a signal
/// recipient output was ever staged (#3611, #4052), else
/// [`PRE_SIGNAL_OUTPUT_STAGING_SNAPSHOT_FORMAT_VERSION`] once a scope teardown
/// was ever staged (#3698), else
/// [`PRE_SCOPE_TEARDOWN_STAGES_SNAPSHOT_FORMAT_VERSION`] once a revisioned
/// configuration write was ever applied (#3606), else
/// [`PRE_CONFIG_DISTRIBUTION_SNAPSHOT_FORMAT_VERSION`] once the
/// `boundary-canceling-listeners-v1` latch is recorded (#3464), else
/// [`PRE_BOUNDARY_CANCELING_LISTENERS_SNAPSHOT_FORMAT_VERSION`] once the
/// enforcement-policy downgrade fence was recorded (#3597), else
/// [`PRE_ENFORCEMENT_POLICY_V2_SNAPSHOT_FORMAT_VERSION`] once a forced
/// teardown continuation was ever recorded (#3558), else
/// [`PRE_FANOUT_TEARDOWN_SNAPSHOT_FORMAT_VERSION`] once a script-task
/// ad-hoc tool was ever deployed or staged (#2906), else
/// [`PRE_ADHOC_SCRIPT_TOOLS_SNAPSHOT_FORMAT_VERSION`] once the state depends
/// on identity revisions (#2803), else
/// [`PRE_ENFORCEMENT_POLICY_SNAPSHOT_FORMAT_VERSION`] once a fan-out
/// continuation was ever recorded (#2660), else
/// [`PRE_FANOUT_CONTINUATION_SNAPSHOT_FORMAT_VERSION`] once
/// `start-dispatch-ack-v1` is latched (#2404), else
/// [`PRE_START_DISPATCH_ACK_SNAPSHOT_FORMAT_VERSION`]. So a mixed-version
/// cluster stays readable by its old members until every member has upgraded,
/// and a rolled-back binary refuses post-latch data. Prefer
/// [`State::snapshot_format_version`](crate::state::State::snapshot_format_version),
/// which reads the latches from the state itself.
#[allow(
    clippy::too_many_arguments,
    reason = "one flag per one-way latch; the exhaustive ordering test enumerates them positionally"
)]
pub const fn snapshot_format_version(
    start_dispatch_ack_latched: bool,
    fanout_continuations_latched: bool,
    enforcement_policy_latched: bool,
    identity_revision_latched: bool,
    adhoc_script_tools_latched: bool,
    fanout_teardown_latched: bool,
    boundary_canceling_listeners_latched: bool,
    enforcement_policy_fenced: bool,
    config_distribution_latched: bool,
    scope_teardown_staged: bool,
    signal_output_staging_latched: bool,
    adhoc_container_outputs_latched: bool,
    capabilities_activated: bool,
) -> u32 {
    if capabilities_activated {
        SNAPSHOT_FORMAT_VERSION
    } else if adhoc_container_outputs_latched {
        PRE_CAPABILITY_ACTIVATION_SNAPSHOT_FORMAT_VERSION
    } else if signal_output_staging_latched {
        PRE_ADHOC_CONTAINER_OUTPUTS_SNAPSHOT_FORMAT_VERSION
    } else if scope_teardown_staged {
        PRE_SIGNAL_OUTPUT_STAGING_SNAPSHOT_FORMAT_VERSION
    } else if config_distribution_latched {
        PRE_SCOPE_TEARDOWN_STAGES_SNAPSHOT_FORMAT_VERSION
    } else if boundary_canceling_listeners_latched {
        PRE_CONFIG_DISTRIBUTION_SNAPSHOT_FORMAT_VERSION
    } else if enforcement_policy_fenced {
        PRE_BOUNDARY_CANCELING_LISTENERS_SNAPSHOT_FORMAT_VERSION
    } else if fanout_teardown_latched {
        PRE_ENFORCEMENT_POLICY_V2_SNAPSHOT_FORMAT_VERSION
    } else if adhoc_script_tools_latched {
        PRE_FANOUT_TEARDOWN_SNAPSHOT_FORMAT_VERSION
    } else if identity_revision_latched {
        PRE_ADHOC_SCRIPT_TOOLS_SNAPSHOT_FORMAT_VERSION
    } else if enforcement_policy_latched {
        PRE_IDENTITY_REVISION_SNAPSHOT_FORMAT_VERSION
    } else if fanout_continuations_latched {
        PRE_ENFORCEMENT_POLICY_SNAPSHOT_FORMAT_VERSION
    } else if start_dispatch_ack_latched {
        PRE_FANOUT_CONTINUATION_SNAPSHOT_FORMAT_VERSION
    } else {
        PRE_START_DISPATCH_ACK_SNAPSHOT_FORMAT_VERSION
    }
}

impl State {
    /// The snapshot format version to write for this state (#2404, #2660):
    /// the single derivation from its one-way latches, so every snapshot
    /// writer (seglog, multi-partition, Raft transfer) picks the same one.
    pub fn snapshot_format_version(&self) -> u32 {
        snapshot_format_version(
            self.start_dispatch_ack_latched,
            self.fanout_continuations_latched,
            self.enforcement_policy_required(),
            self.identity_revision_required(),
            self.adhoc_script_tools_latched,
            self.fanout_teardown_latched,
            self.boundary_canceling_listeners_latched,
            self.enforcement_policy_fenced,
            self.config_distribution_required(),
            self.scope_teardown_staged,
            self.signal_output_staging_required(),
            self.adhoc_container_outputs_latched,
            !self.activated_capabilities.is_empty(),
        )
    }

    /// Whether this state depends on `signal-output-staging-v1` (#4052):
    /// the sticky latch, or staged outputs a pre-latch (#3611) snapshot
    /// carried without it. A reader without the capability drops them.
    pub fn signal_output_staging_required(&self) -> bool {
        self.signal_output_staging_latched || !self.staged_signal_outputs.is_empty()
    }

    /// Whether this state depends on revisioned configuration distribution
    /// (#3606): a cluster-variable or global-listener revision was ever
    /// assigned. One-way: the revision counters never decrease, so this
    /// survives delete, acknowledgement and snapshot recovery. A peer or
    /// snapshot reader without `config-distribution-v1` would drop the
    /// revisions, tombstones and pending distributions.
    pub fn config_distribution_required(&self) -> bool {
        self.cluster_variables.revision != 0 || self.global_task_listeners.revision != 0
    }

    /// Whether this state depends on the replicated enforcement policy
    /// (#2827): the sticky latch, or a policy in force (covers a state
    /// restored from a snapshot written before the latch existed). One-way,
    /// since the policy only rolls forward.
    pub fn enforcement_policy_required(&self) -> bool {
        self.enforcement_policy_latched || !self.identity.enforcement.is_off()
    }

    /// Whether this state depends on identity revisions (#2803): the sticky
    /// latch, or revisions present in the identity state (covers a state
    /// restored from a snapshot written before the latch existed). A peer
    /// without `identity-revision-v1` would drop them from a snapshot.
    pub fn identity_revision_required(&self) -> bool {
        self.identity_revision_latched
            || self.identity.revision != 0
            || !self.identity.entity_revisions.is_empty()
    }

    /// Whether this state depends on `subscription-process-id-v1` (#3927):
    /// the sticky latch, or a held subscription carrying a process id (covers
    /// a snapshot written by a #3595 binary before the latch existed). A peer
    /// without it would drop the canonical subscription's process id from a
    /// replicated entry or an installed snapshot.
    pub fn subscription_process_id_required(&self) -> bool {
        self.subscription_process_id_latched
            || self
                .message_subscriptions
                .values()
                .any(|s| s.process_id.is_some())
    }

    /// Whether this state depends on `exporting-control-v1` (#3429): the
    /// sticky latch, or a non-default phase/revision (covers a state restored
    /// from a snapshot written before the latch existed). One-way: kept after
    /// a resume, so a peer that ignores the phase is never admitted again.
    pub fn exporting_control_required(&self) -> bool {
        self.exporting_control_latched
            || self.exporting_phase != crate::ExportingPhase::Exporting
            || self.exporting_revision != 0
    }

    /// Whether this state depends on `exporting-revision-v1` (#3427): a
    /// non-zero revision. One-way, because the revision never decreases.
    pub fn exporting_revision_required(&self) -> bool {
        self.exporting_revision != 0
    }

    /// Whether this state depends on `exporting-soft-pause-v1` (#3430): the
    /// sticky latch, or a soft-paused phase (covers a state restored from a
    /// snapshot written before the latch existed). One-way: kept after a
    /// resume.
    pub fn exporting_soft_pause_required(&self) -> bool {
        self.exporting_soft_pause_latched
            || self.exporting_phase == crate::ExportingPhase::SoftPaused
    }

    /// Whether this state depends on `receive-task-v1` (#2751): the sticky
    /// latch, or a deployed definition holding a receive task (covers a state
    /// restored from a snapshot written before the latch existed). One-way.
    pub fn receive_task_required(&self) -> bool {
        self.receive_task_latched
            || self
                .processes
                .values()
                .any(|p| p.definition.carries_receive_task())
    }
}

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

/// An entity owned by a single process instance, identified by `instance_key`.
/// Lets [`drain_owned`] lift every record an instance owns out of a hot-state map
/// in one generic pass during cold-spill snapshotting.
pub(super) trait OwnedByInstance {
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

/// Removes from `map` every entity owned by `instance_key`, returning them. Used
/// to lift an instance's timers/subscriptions/user-tasks/incidents out of hot
/// state when snapshotting it for cold spill.
pub(super) fn drain_owned<V: OwnedByInstance + Clone>(
    map: &mut SharedMap<Key, V>,
    instance_key: Key,
) -> Vec<V> {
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
pub(super) fn group_owned<V: OwnedByInstance + Clone>(
    map: &mut SharedMap<Key, V>,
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
    use std::collections::BTreeSet;

    use super::{group_owned, Key, OwnedByInstance, SharedMap};

    thread_local! { static READS: Cell<usize> = const { Cell::new(0) }; }

    #[derive(Clone)]
    struct Probe(Key);
    impl OwnedByInstance for Probe {
        fn instance_key(&self) -> Key {
            READS.with(|r| r.set(r.get() + 1));
            self.0
        }
    }

    fn reads_for(n: u64) -> usize {
        let mut map: SharedMap<Key, Probe> = (0..n).map(|i| (1_000_000 + i, Probe(i))).collect();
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
                ended_at: None,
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
                element_started_at: Default::default(),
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
                migrations: Vec::new(),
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
