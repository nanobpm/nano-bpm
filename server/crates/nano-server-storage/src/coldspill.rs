//! The slim resident routing index for cold-spilled instances.
//!
//! When [`crate::Journal`] cold-spills a dormant instance it lifts the whole
//! instance — its `active`/`scopes`/`join_*` maps and every job, timer, message
//! subscription, user task and incident it owns — out of the engine and into the
//! disk-backed store, keeping only what is needed to *route a future event back
//! to it*: the keys and match criteria recorded here.
//!
//! This index is deliberately tiny. Per cold instance it holds a handful of
//! `u64` keys and (for messages) two short strings — never the variables or the
//! control-state maps. So a backlog of 100k dormant instances costs a few MB of
//! index instead of the hundreds of MB their live state would, and any targeting
//! event (a worker activating its job type, a correlated message, a due timer, or
//! a direct command by key) is matched here first and the owning instance
//! rehydrated on demand before the engine processes it.

use std::collections::{BTreeMap, BTreeSet};

use nanobpmn_engine_core::{
    Command, IncidentState, InstanceSnapshot, JobState, Key, MessageSubscriptionKind,
    MessageSubscriptionState, ProcessInstanceState, TimerKind, TimerState, UserTaskState,
    activation_order,
};

/// Whether a subscription of `kind` is an event sub-process start: a scope
/// trigger armed for the enclosing scope's life, not a token-holding wait.
fn is_scope_trigger(kind: &MessageSubscriptionKind) -> bool {
    matches!(kind, MessageSubscriptionKind::EventSubProcess { .. })
}

/// A job's place in the line of its type (#4663): jobs in readable rows first,
/// then the engine's own [`activation_order`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct ActivationRank {
    /// `0` for a job whose row is not known to be unreadable. An activation
    /// that cannot read a row moves its jobs to the back of the line (#1388)
    /// with the next number of [`ColdIndex::demotions`], so such rows are
    /// retried in turn.
    demoted: u64,
    order: (i64, Key),
}

impl ActivationRank {
    /// The place of a job that is resident or in a readable row.
    pub fn new(priority: i32, job_key: Key) -> Self {
        Self {
            demoted: 0,
            order: activation_order(priority, job_key),
        }
    }
}

/// A cold job that is, or at a known time becomes, activatable.
#[derive(Debug, Clone, Copy)]
struct ColdJob {
    /// When an activation may take it: `0` for a waiting job, else the end of
    /// its `retryBackOff` or of its lock.
    ready_at: u64,
    rank: ActivationRank,
}

/// The cold jobs of one type. Like the engine's own indexes, the deferred ones
/// are kept apart by deadline. A poll moves the due ones to `ready` once, so it
/// never sorts or walks a due backlog to serve its first few jobs.
#[derive(Default)]
struct ColdLine {
    ready: BTreeSet<(ActivationRank, Key)>,
    deferred: BTreeSet<(u64, ActivationRank, Key)>,
    /// When rows known to be unreadable were last offered by
    /// [`ColdIndex::unreadable_rows_to_retry`].
    retried_at: Option<u64>,
}

/// The least time between two reserved retries of a type's unreadable rows.
const UNREADABLE_RETRY_INTERVAL_MS: u64 = 1_000;

impl ColdLine {
    fn insert(&mut self, job: ColdJob, instance: Key) {
        if job.ready_at == 0 {
            self.ready.insert((job.rank, instance));
        } else {
            self.deferred.insert((job.ready_at, job.rank, instance));
        }
    }

    /// Moves the deferred jobs due at `now` to `ready`: each one once, in
    /// logarithmic time. If the clock then steps back, a poll may restore such
    /// a job early; the engine still decides whether it is activatable.
    fn promote_due(&mut self, now: u64) {
        while let Some(&(ready_at, rank, instance)) = self.deferred.first() {
            if ready_at > now {
                break;
            }
            self.deferred.pop_first();
            self.ready.insert((rank, instance));
        }
    }

    fn remove(&mut self, job: ColdJob, instance: Key) {
        self.ready.remove(&(job.rank, instance));
        self.deferred.remove(&(job.ready_at, job.rank, instance));
    }

    fn is_empty(&self) -> bool {
        self.ready.is_empty() && self.deferred.is_empty()
    }
}

/// The routing facets of one cold instance, retained so its reverse-index
/// entries can be removed wholesale when it is rehydrated.
#[derive(Default)]
struct ColdFacets {
    /// The instance's lifecycle state (always set by `insert`), so a state
    /// histogram can include cold instances without reading their rows (#4560).
    state: Option<ProcessInstanceState>,
    /// Key and state of every job the instance owns (any state): the key for
    /// key-targeted commands (`CompleteJob`, `FailJob`, `UpdateJobRetries`,
    /// ...), the state for the same histogram as `state`.
    jobs: Vec<(Key, JobState)>,
    /// The `Created` and `Activated` jobs by type, for worker activation.
    activatable_jobs: BTreeMap<String, Vec<ColdJob>>,
    /// (message name, correlation key) of each *open* subscription, for
    /// `CorrelateMessage`.
    messages: Vec<(String, String)>,
    /// (signal name, subscription key) of each *open* signal subscription,
    /// for `BroadcastSignal` (#2126) and its windowed continuation chunks
    /// (#2578).
    signals: Vec<(String, Key)>,
    /// `due_at` of each *armed* (`Created`) timer, for `TriggerTimers`.
    timers: Vec<u64>,
    /// Keys of every user task the instance owns, for user-task commands.
    user_tasks: Vec<Key>,
    /// Keys of every incident the instance owns, for `ResolveIncident`.
    incidents: Vec<Key>,
    /// Active element-instance (token) scope keys, for `SetVariables` targeting a
    /// local scope rather than the instance root.
    scopes: Vec<Key>,
    /// The calling parent instance (call-activity child), for instance-wide
    /// teardown commands that must page in cold descendants.
    parent: Option<Key>,
    /// The process-definition version the instance runs, for
    /// `DeleteResource` (#1954): its live-instance gate must see cold
    /// instances, or replicas with different spill residency would accept
    /// versus reject the same deletion.
    definition: Key,
    /// `true` when the instance holds known pending work the stranded repair
    /// rejects: a failed (incident-parked) job or an active incident (#2145).
    pending_work: bool,
    /// `true` when the instance owns any open wait: a live job, an open
    /// message, signal or conditional subscription, an armed timer or an open
    /// user task (#2178). The single wait predicate the stranded-suspect scan
    /// reads, derived at insert from every wait kind an [`InstanceSnapshot`]
    /// carries, so a waiting instance is never paged in and re-spilled.
    waits: bool,
    /// The process id of a legacy instance (`definition == 0`, created before
    /// definition-key pinning), which resolves its definition by process id;
    /// `None` for a pinned instance (#1954 review).
    legacy_process: Option<String>,
}

/// A resident index from routing keys to the cold instance that owns them.
#[derive(Default)]
pub struct ColdIndex {
    /// Ordered by key for deterministic iteration.
    instances: BTreeMap<Key, ColdFacets>,
    by_job: BTreeMap<Key, Key>,
    by_job_type: BTreeMap<String, ColdLine>,
    /// Number of [`ColdIndex::demote`] calls, the source of
    /// [`ActivationRank::demoted`].
    demotions: u64,
    by_message: BTreeMap<(String, String), BTreeSet<Key>>,
    /// Signal name -> instance key -> its open subscription keys. The
    /// subscription keys let a `ContinueFanout` chunk page in only the
    /// subscribers left in its `(cursor, watermark]` window (#2578 review).
    by_signal: BTreeMap<String, BTreeMap<Key, BTreeSet<Key>>>,
    by_timer: BTreeMap<u64, BTreeSet<Key>>,
    by_user_task: BTreeMap<Key, Key>,
    by_incident: BTreeMap<Key, Key>,
    by_scope: BTreeMap<Key, Key>,
    by_parent: BTreeMap<Key, BTreeSet<Key>>,
    by_definition: BTreeMap<Key, BTreeSet<Key>>,
    /// Legacy (definition key `0`) cold instances by process id, so a
    /// resource deletion pages in a legacy witness of the SAME process, never
    /// one of an unrelated process (#1954 review).
    by_legacy_process: BTreeMap<String, BTreeSet<Key>>,
}

impl ColdIndex {
    /// Records the routing facets of a freshly cold-spilled `snapshot`.
    pub fn insert(&mut self, snapshot: &InstanceSnapshot) {
        let key = snapshot.instance.key;
        let mut facets = ColdFacets {
            state: Some(snapshot.instance.state),
            ..ColdFacets::default()
        };

        for job in &snapshot.jobs {
            self.by_job.insert(job.key, key);
            facets.jobs.push((job.key, job.state));
            if job.state == JobState::Failed {
                facets.pending_work = true;
            }
            let ready_at = match job.state {
                JobState::Created => job.retry_backoff_until.unwrap_or(0),
                JobState::Activated => job.deadline.unwrap_or(u64::MAX),
                _ => continue,
            };
            facets
                .activatable_jobs
                .entry(job.job_type.clone())
                .or_default()
                .push(ColdJob {
                    ready_at,
                    rank: ActivationRank::new(job.priority, job.key),
                });
        }
        for (job_type, jobs) in &facets.activatable_jobs {
            let line = self.by_job_type.entry(job_type.clone()).or_default();
            for job in jobs {
                line.insert(*job, key);
            }
        }
        // #2178 review: an event sub-process start (message / signal /
        // conditional / timer) is a scope *trigger*, armed for the scope's
        // whole life, not a token-holding wait. It keeps its routing entry
        // (so a trigger still pages the instance in) but never counts as a
        // wait — the stranded-repair kernel ignores it too, so a root resting
        // on its plain end event with an armed trigger stays a suspect.
        let mut blocking_wait = false;
        for sub in &snapshot.message_subscriptions {
            if sub.state == MessageSubscriptionState::Open {
                blocking_wait |= !is_scope_trigger(&sub.kind);
                let id = (sub.message_name.clone(), sub.correlation_key.clone());
                self.by_message.entry(id.clone()).or_default().insert(key);
                facets.messages.push(id);
            } else if sub.state == MessageSubscriptionState::Opening {
                // #2178 review: a cross-partition catch parks its token here
                // while the canonical subscription lives on the message
                // partition. It is a wait (not a stranded suspect), but no
                // local message routes to it, so it gets no routing entry.
                blocking_wait |= !is_scope_trigger(&sub.kind);
            }
        }
        for sub in &snapshot.signal_subscriptions {
            if sub.state == MessageSubscriptionState::Open {
                blocking_wait |= !is_scope_trigger(&sub.kind);
                self.by_signal
                    .entry(sub.signal_name.clone())
                    .or_default()
                    .entry(key)
                    .or_default()
                    .insert(sub.key);
                facets.signals.push((sub.signal_name.clone(), sub.key));
            }
        }
        for timer in &snapshot.timers {
            if timer.state == TimerState::Created {
                blocking_wait |= !matches!(timer.kind, TimerKind::EventSubProcess { .. });
                self.by_timer.entry(timer.due_at).or_default().insert(key);
                facets.timers.push(timer.due_at);
            }
        }
        for task in &snapshot.user_tasks {
            if task.state == UserTaskState::Created {
                self.by_user_task.insert(task.key, key);
                facets.user_tasks.push(task.key);
            }
        }
        for incident in &snapshot.incidents {
            self.by_incident.insert(incident.key, key);
            facets.incidents.push(incident.key);
            if incident.state == IncidentState::Active {
                facets.pending_work = true;
            }
        }
        // #2178: conditional subscriptions have no routing entry in the
        // index, but an open one is still a wait.
        facets.waits = blocking_wait
            || !facets.activatable_jobs.is_empty()
            || !facets.user_tasks.is_empty()
            || snapshot
                .conditional_subscriptions
                .iter()
                .any(|s| s.state == MessageSubscriptionState::Open && !is_scope_trigger(&s.kind));
        for &scope in snapshot.instance.active.keys() {
            self.by_scope.insert(scope, key);
            facets.scopes.push(scope);
        }
        if let Some(parent) = snapshot.instance.parent_process_instance_key {
            self.by_parent.entry(parent).or_default().insert(key);
            facets.parent = Some(parent);
        }

        let definition = snapshot.instance.process_definition_key;
        self.by_definition
            .entry(definition)
            .or_default()
            .insert(key);
        facets.definition = definition;
        if definition == 0 {
            let process = snapshot.instance.process_id.clone();
            self.by_legacy_process
                .entry(process.clone())
                .or_default()
                .insert(key);
            facets.legacy_process = Some(process);
        }

        self.instances.insert(key, facets);
    }

    /// Forgets every entry for `key` (called when the instance is rehydrated).
    pub fn remove(&mut self, key: Key) {
        let Some(facets) = self.instances.remove(&key) else {
            return;
        };
        for (job, _) in facets.jobs {
            self.by_job.remove(&job);
        }
        for (job_type, jobs) in facets.activatable_jobs {
            if let Some(line) = self.by_job_type.get_mut(&job_type) {
                for job in jobs {
                    line.remove(job, key);
                }
                if line.is_empty() {
                    self.by_job_type.remove(&job_type);
                }
            }
        }
        for id in facets.messages {
            if let Some(set) = self.by_message.get_mut(&id) {
                set.remove(&key);
                if set.is_empty() {
                    self.by_message.remove(&id);
                }
            }
        }
        for (name, _) in facets.signals {
            if let Some(set) = self.by_signal.get_mut(&name) {
                set.remove(&key);
                if set.is_empty() {
                    self.by_signal.remove(&name);
                }
            }
        }
        for due in facets.timers {
            if let Some(set) = self.by_timer.get_mut(&due) {
                set.remove(&key);
                if set.is_empty() {
                    self.by_timer.remove(&due);
                }
            }
        }
        for task in facets.user_tasks {
            self.by_user_task.remove(&task);
        }
        for incident in facets.incidents {
            self.by_incident.remove(&incident);
        }
        for scope in facets.scopes {
            self.by_scope.remove(&scope);
        }
        if let Some(parent) = facets.parent
            && let Some(set) = self.by_parent.get_mut(&parent)
        {
            set.remove(&key);
            if set.is_empty() {
                self.by_parent.remove(&parent);
            }
        }
        if let Some(set) = self.by_definition.get_mut(&facets.definition) {
            set.remove(&key);
            if set.is_empty() {
                self.by_definition.remove(&facets.definition);
            }
        }
        if let Some(process) = facets.legacy_process
            && let Some(set) = self.by_legacy_process.get_mut(&process)
        {
            set.remove(&key);
            if set.is_empty() {
                self.by_legacy_process.remove(&process);
            }
        }
    }

    /// The lifecycle state of every cold instance (#4560). A cold instance only
    /// changes once it is rehydrated, so the state recorded at spill is current.
    pub fn instance_states(&self) -> impl Iterator<Item = ProcessInstanceState> + '_ {
        self.instances.values().filter_map(|f| f.state)
    }

    /// The state of every job owned by a cold instance (#4560).
    pub fn job_states(&self) -> impl Iterator<Item = JobState> + '_ {
        self.instances
            .values()
            .flat_map(|f| f.jobs.iter().map(|&(_, state)| state))
    }

    /// One bounded, resumable page of the stranded-child scan (#2145): examines
    /// at most `scan_limit` cold instances strictly after `after`, ascending,
    /// and returns the instances among them (roots and call-activity children
    /// alike) with no cold children and no wait state of
    /// their own (no live job, open message/signal/conditional subscription,
    /// armed timer or open user task: the `waits` facet, #2178) and no known
    /// pending work (failed job, active incident), plus the cursor to resume from — the last key *examined*, or `None` once the
    /// index is exhausted. The budget bounds entries examined, not matches, so
    /// a backlog of non-suspects (parents of cold children, pending work) still
    /// makes bounded progress per sweep instead of being walked in full (#2145
    /// review). These are the only cold shapes that can hold
    /// stranded-completion evidence (#2087 / #2145) — an instance (root or
    /// child) resting on its end event, or a completed child whose parent was
    /// never released.
    /// Nothing else will ever page them in, so the stranded sweep must, or a
    /// tree spilled by a pre-pin binary wedges.
    pub fn stranded_child_suspects(
        &self,
        after: Option<Key>,
        scan_limit: usize,
    ) -> (Vec<Key>, Option<Key>) {
        use std::ops::Bound;
        let lower = after.map_or(Bound::Unbounded, Bound::Excluded);
        let mut suspects = Vec::new();
        let mut last = None;
        for (examined, (key, f)) in self.instances.range((lower, Bound::Unbounded)).enumerate() {
            if examined >= scan_limit {
                return (suspects, last);
            }
            last = Some(*key);
            // Roots count too (#2145 review): a root resting on a plain end
            // event is repairable exactly like a child. An instance with cold
            // children is waiting on them, not stranded — the child is the
            // suspect and its rehydration brings the ancestors in.
            if !self.by_parent.contains_key(key) && !f.pending_work && !f.waits {
                suspects.push(*key);
            }
        }
        (suspects, None)
    }

    /// Cold instances called by `parent` (direct call-activity children),
    /// ascending.
    pub fn children_of(&self, parent: Key) -> Vec<Key> {
        self.by_parent
            .get(&parent)
            .map(|set| set.iter().copied().collect())
            .unwrap_or_default()
    }

    /// The cold instances `command` addresses by key (job, user task,
    /// incident, scope, instance) or by message correlation — the instances a
    /// replica must page in before applying it. The single routing table for
    /// both apply-time rehydration and proposal-time deadline stamping
    /// (#1856 review), so the two cannot drift. Batch commands that page in
    /// on their own terms (`ActivateJobs`, `TriggerTimers`) are not covered.
    pub fn command_targets(&self, command: &Command) -> Vec<Key> {
        let mut targets: Vec<Key> = Vec::new();
        match command {
            Command::CompleteJob { job_key, .. }
            | Command::FailJob { job_key, .. }
            | Command::ThrowJobError { job_key, .. }
            | Command::UpdateJobRetries { job_key, .. }
            | Command::UpdateJobTimeout { job_key, .. }
            | Command::UpdateJob { job_key, .. } => {
                targets.extend(self.instance_for_job(*job_key));
            }
            Command::ActivateJobsByKey { job_keys, .. } => {
                targets.extend(
                    job_keys
                        .iter()
                        .filter_map(|key| self.instance_for_job(*key)),
                );
            }
            Command::AssignUserTask { user_task_key, .. }
            | Command::UnassignUserTask { user_task_key }
            | Command::UpdateUserTask { user_task_key, .. }
            | Command::CompleteUserTask { user_task_key, .. } => {
                targets.extend(self.instance_for_user_task(*user_task_key));
            }
            Command::ResolveIncident { incident_key, .. } => {
                targets.extend(self.instance_for_incident(*incident_key));
            }
            Command::SetVariables { scope_key, .. } => {
                // The scope may be the instance root or one of its active
                // element-instance (token) scopes; both can address a cold
                // instance and must page it back in before the update applies.
                if self.contains(*scope_key) {
                    targets.push(*scope_key);
                } else {
                    targets.extend(self.instance_for_scope(*scope_key));
                }
            }
            // Every by-instance-key lifecycle command must page a cold instance
            // in: spilling removes a LIVE instance from resident engine state, so
            // without rehydration the engine would see it as absent and judge
            // the command against replica-local spill state (e.g. history
            // deletion, #1948, would accept a cold live instance it rejects
            // when resident).
            Command::CancelInstance { instance_key, .. }
            | Command::SuspendInstance { instance_key }
            | Command::ResumeInstance { instance_key }
            | Command::DeleteProcessInstanceHistory { instance_key } => {
                if self.contains(*instance_key) {
                    targets.push(*instance_key);
                }
            }
            Command::ModifyInstance { instance_key, .. }
            | Command::MigrateInstance { instance_key, .. }
            // A routed message delivery (#1874/#1949) advances a token of
            // this instance and derives its ack from the instance's
            // subscription record: page it in first, or the delivery would be
            // answered "not consumed" against a subscription that is merely
            // on disk.
            | Command::CorrelateMessageSubscription { instance_key, .. } => {
                // Modify/migrate address a single instance (activating/terminating its
                // element instances); page it in before the command applies.
                if self.contains(*instance_key) {
                    targets.push(*instance_key);
                }
            }
            Command::RecoverStrandedCompletions {
                instance_keys,
                call_releases,
            } => {
                targets.extend(instance_keys.iter().copied().filter(|k| self.contains(*k)));
                targets.extend(
                    call_releases
                        .iter()
                        .map(|(parent, _)| *parent)
                        .filter(|k| self.contains(*k)),
                );
            }
            Command::CorrelateMessage {
                message_name,
                correlation_key,
                ..
            } => {
                targets.extend(self.instances_for_message(message_name, correlation_key));
            }
            // A cold instance parked on a signal catch/boundary must be paged
            // in before a broadcast applies, or it silently misses the signal
            // and a replica holding it resident journals different events for
            // the same command (#2126).
            Command::BroadcastSignal { signal_name, .. } => {
                targets.extend(self.instances_for_signal(signal_name));
            }
            _ => {}
        }
        // Resource deletion (#1954) is gated on the definition's live
        // instances; a cold-spilled instance is live but not resident, so
        // a replica holding them cold must still reject a deletion a
        // replica holding them resident rejects. One live instance is
        // enough to reject, so page in a single pinned WITNESS — the
        // lowest-keyed cold instance of the definition. Paging in every
        // instance would load an unbounded set into memory just to reject
        // the command. Legacy (unpinned) instances count against every
        // version of their PROCESS ID, which this index cannot resolve
        // from a definition key: the journal adds that witness through
        // [`Self::legacy_deletion_witness`]. If the witness row is missing
        // or unreadable the deletion fails closed (retryable) and the
        // next attempt picks the next witness.
        // Every live-instance-gated command (`Command::live_instance_gate`:
        // the deciding deletion, a process copy and the finalize, #2447,
        // #3209) routes here, so no gated command is judged against spill
        // residency.
        if let Some(resource_key) = command.live_instance_gate() {
            targets.extend(
                self.by_definition
                    .get(&resource_key)
                    .and_then(|set| set.iter().next())
                    .copied(),
            );
        }
        targets
    }

    /// The lowest-keyed legacy (unpinned) cold instance of `process_id`: the
    /// deletion witness when no pinned instance of the definition is cold
    /// (#1954 review). Legacy instances of other processes never qualify.
    pub fn legacy_deletion_witness(&self, process_id: &str) -> Option<Key> {
        self.by_legacy_process
            .get(process_id)
            .and_then(|set| set.iter().next())
            .copied()
    }

    /// The definition facets `DeleteResource`'s live-instance gate reads for
    /// the cold instance `key` (#2380): its pinned definition key and, for a
    /// legacy (unpinned) instance, its process id. Captured before a lost
    /// row's routing entry is dropped so the deletion gate can still see it
    /// until the loss is resolved through replication.
    pub fn deletion_facets(&self, key: Key) -> Option<(Key, Option<String>)> {
        self.instances
            .get(&key)
            .map(|facets| (facets.definition, facets.legacy_process.clone()))
    }

    /// Whether any cold instance has a calling parent — i.e. whether a
    /// cascade could reach a cold call-activity child at all (#2104).
    pub(crate) fn has_cold_children(&self) -> bool {
        !self.by_parent.is_empty()
    }

    /// The calling parent of the cold instance `key`, if any.
    pub fn parent_of(&self, key: Key) -> Option<Key> {
        self.instances.get(&key).and_then(|facets| facets.parent)
    }

    /// The cold instances running process-definition version `definition`.
    pub fn instances_of_definition(&self, definition: Key) -> Vec<Key> {
        self.by_definition
            .get(&definition)
            .map(|set| set.iter().copied().collect())
            .unwrap_or_default()
    }

    /// Whether `key` is a cold instance.
    pub fn contains(&self, key: Key) -> bool {
        self.instances.contains_key(&key)
    }

    /// How many instances are currently cold.
    // `pub(crate)`: consumed only by `journal` (same crate); keeping it off the
    // public API also avoids the `len_without_is_empty` clippy lint without
    // growing an `is_empty` this index never needs.
    pub(crate) fn len(&self) -> usize {
        self.instances.len()
    }

    /// Iterator over every cold instance key. Used by reconciliation to include
    /// cold-spilled (still-running) instances in the engine's live-instance set,
    /// so they are never mistaken for orphaned read rows.
    pub fn keys(&self) -> impl Iterator<Item = Key> + '_ {
        self.instances.keys().copied()
    }

    /// The cold instance owning `job_key`, if any.
    pub fn instance_for_job(&self, job_key: Key) -> Option<Key> {
        self.by_job.get(&job_key).copied()
    }

    /// The cold instance owning `user_task_key`, if any.
    pub fn instance_for_user_task(&self, user_task_key: Key) -> Option<Key> {
        self.by_user_task.get(&user_task_key).copied()
    }

    /// The cold instance owning `incident_key`, if any.
    pub fn instance_for_incident(&self, incident_key: Key) -> Option<Key> {
        self.by_incident.get(&incident_key).copied()
    }

    /// The cold instance owning element-instance scope `scope_key`, if any — for
    /// a `SetVariables` addressing a local (token) scope rather than the instance
    /// root.
    pub fn instance_for_scope(&self, scope_key: Key) -> Option<Key> {
        self.by_scope.get(&scope_key).copied()
    }

    /// Every cold instance with a `Created` or `Activated` job of `job_type`,
    /// ascending: a set that does not depend on this replica's read history.
    pub fn instances_for_job_type(&self, job_type: &str) -> BTreeSet<Key> {
        let Some(line) = self.by_job_type.get(job_type) else {
            return BTreeSet::new();
        };
        let ready = line.ready.iter().map(|(_, key)| *key);
        ready
            .chain(line.deferred.iter().map(|(_, _, key)| *key))
            .collect()
    }

    /// The first `limit` cold jobs of `job_type` that an activation at `now`
    /// may take, each with the instance that owns it, leaving out the
    /// instances in `skip`. A job still waiting out its `retryBackOff` or its
    /// lock is left out, so it cannot lend its place to another job of its
    /// instance.
    pub fn activation_line(
        &mut self,
        job_type: &str,
        now: u64,
        skip: &BTreeSet<Key>,
        limit: usize,
    ) -> Vec<(ActivationRank, Key)> {
        let Some(line) = self.by_job_type.get_mut(job_type) else {
            return Vec::new();
        };
        line.promote_due(now);
        line.ready
            .iter()
            .filter(|(_, key)| !skip.contains(key))
            .take(limit)
            .copied()
            .collect()
    }

    /// Up to `limit` instances with a due job of `job_type` whose rows could
    /// not be read, the longest untried first. They stand behind every
    /// readable job, so a steady supply of those would otherwise keep a row
    /// from being read again after the fault clears. Empty until
    /// [`UNREADABLE_RETRY_INTERVAL_MS`] after the last call that returned any,
    /// so a row that stays unreadable costs a busy type little.
    pub fn unreadable_rows_to_retry(&mut self, job_type: &str, now: u64, limit: usize) -> Vec<Key> {
        let Some(line) = self.by_job_type.get_mut(job_type) else {
            return Vec::new();
        };
        if line
            .retried_at
            .is_some_and(|at| at.abs_diff(now) < UNREADABLE_RETRY_INTERVAL_MS)
        {
            return Vec::new();
        }
        line.promote_due(now);
        let first_demoted = ActivationRank {
            demoted: 1,
            order: (i64::MIN, Key::MIN),
        };
        let mut rows: Vec<Key> = Vec::new();
        // One demotion covers all of an instance's jobs, so they are adjacent.
        for (_, key) in line.ready.range((first_demoted, Key::MIN)..) {
            if rows.last() == Some(key) {
                continue;
            }
            if rows.len() >= limit {
                break;
            }
            rows.push(*key);
        }
        if !rows.is_empty() {
            line.retried_at = Some(now);
        }
        rows
    }

    /// Moves the jobs of the still-cold instance `key` to the back of the line
    /// for `job_type` because its row could not be read, so it cannot starve
    /// the healthy ones (#1388).
    pub fn demote(&mut self, job_type: &str, key: Key) {
        let Some(jobs) = self
            .instances
            .get_mut(&key)
            .and_then(|facets| facets.activatable_jobs.get_mut(job_type))
        else {
            return;
        };
        self.demotions = self.demotions.saturating_add(1);
        let line = self.by_job_type.entry(job_type.to_string()).or_default();
        for job in jobs {
            line.remove(*job, key);
            job.rank.demoted = self.demotions;
            line.insert(*job, key);
        }
    }

    /// Cold instances with an open subscription matching `(message_name,
    /// correlation_key)` — the ones a `CorrelateMessage` must rehydrate.
    pub fn instances_for_message(&self, message_name: &str, correlation_key: &str) -> Vec<Key> {
        let id = (message_name.to_string(), correlation_key.to_string());
        match self.by_message.get(&id) {
            Some(set) => set.iter().copied().collect(),
            None => Vec::new(),
        }
    }

    /// Cold instances holding an open signal subscription for `signal_name`
    /// (#2126), ascending — the ones a `BroadcastSignal` must rehydrate.
    pub fn instances_for_signal(&self, signal_name: &str) -> Vec<Key> {
        match self.by_signal.get(signal_name) {
            Some(set) => set.keys().copied().collect(),
            None => Vec::new(),
        }
    }

    /// Cold instances holding an open `signal_name` subscription whose key
    /// lies in `(cursor, watermark]`, ascending — the only ones a windowed
    /// signal `ContinueFanout` chunk can deliver to (#2578 review). A
    /// subscriber at or below `cursor` was already delivered (a persistent
    /// one, e.g. a non-interrupting event sub-process, stays open), and one
    /// above `watermark` was created after the broadcast.
    pub fn instances_for_signal_window(
        &self,
        signal_name: &str,
        cursor: Key,
        watermark: Key,
    ) -> Vec<Key> {
        let Some(set) = self.by_signal.get(signal_name) else {
            return Vec::new();
        };
        if cursor >= watermark {
            return Vec::new();
        }
        set.iter()
            .filter(|(_, subs)| subs.range(cursor + 1..=watermark).next().is_some())
            .map(|(inst, _)| *inst)
            .collect()
    }

    /// Cold instances holding an armed timer due at or before `now` — the ones a
    /// `TriggerTimers(now)` must rehydrate so the tick can fire them.
    pub fn instances_due(&self, now: u64) -> Vec<Key> {
        let mut due = BTreeSet::new();
        for (_, set) in self.by_timer.range(..=now) {
            due.extend(set.iter().copied());
        }
        due.into_iter().collect()
    }

    /// Whether any cold instance holds an armed timer due at or before `now`.
    /// O(log n) — the Raft tick pre-check (#1483) runs this every tick, so it
    /// must not collect the way [`ColdIndex::instances_due`] does.
    pub fn has_due_timers(&self, now: u64) -> bool {
        self.by_timer
            .range(..=now)
            .next()
            .is_some_and(|(_, set)| !set.is_empty())
    }
}

/// The cold tier's call-activity links and command roots, for walks that must
/// cross cold instances (#1856 review).
impl nanobpmn_engine_core::ColdTopology for ColdIndex {
    fn parent_of(&self, key: Key) -> Option<Key> {
        ColdIndex::parent_of(self, key)
    }

    fn children_of(&self, parent: Key) -> Vec<Key> {
        ColdIndex::children_of(self, parent)
    }

    fn command_roots(&self, command: &Command) -> Vec<Key> {
        let mut roots = self.command_targets(command);
        if let Command::TriggerTimers { now } = command {
            roots.extend(self.instances_due(*now));
        }
        roots
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use nanobpmn_engine_core::{
        Job, MessageSubscription, ProcessInstance, ProcessInstanceState, Timer,
    };

    use super::*;

    fn instance(key: Key) -> ProcessInstance {
        ProcessInstance {
            start_message_key: None,
            key,
            process_id: "p".into(),
            process_definition_key: 0,
            state: ProcessInstanceState::Active,
            created_at: 0,
            tags: Vec::new(),
            business_id: None,
            parent_process_instance_key: None,
            parent_element_instance_key: None,
            suspended_at: None,
            ended_at: None,
            terminated_epoch: 0,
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
        }
    }

    fn job(key: Key, instance_key: Key, job_type: &str) -> Job {
        Job {
            key,
            instance_key,
            element_instance_key: 0,
            element_id: "t".into(),
            job_type: job_type.into(),
            state: JobState::Created,
            worker: None,
            deadline: None,
            activated_at: None,
            activation_timeout: None,
            activated: false,
            lease_token: None,
            durable_activation: false,
            retries: 3,
            priority: nanobpmn_engine_core::DEFAULT_JOB_PRIORITY,
            created_at: 0,
            kind: nanobpmn_engine_core::JobKind::BpmnElement,
            error_message: None,
            error_code: None,
            has_failed_with_retries_left: false,
            retry_backoff_until: None,
            settled_tokens: Vec::new(),
            terminal_end: None,
            secret_provenance: Vec::new(),
        }
    }

    fn snapshot_with_job(instance_key: Key, job_key: Key, job_type: &str) -> InstanceSnapshot {
        InstanceSnapshot {
            instance: instance(instance_key),
            jobs: vec![job(job_key, instance_key, job_type)],
            timers: Vec::new(),
            message_subscriptions: Vec::new(),
            signal_subscriptions: Vec::new(),
            conditional_subscriptions: Vec::new(),
            user_tasks: Vec::new(),
            incidents: Vec::new(),
        }
    }

    /// #2145 review: the cold stranded-child page-in is a bounded, resumable
    /// page, and children parked on known pending work (a failed job) are not
    /// suspects, so they are never paged in and re-spilled every sweep.
    #[test]
    fn stranded_child_suspects_are_paged_and_exclude_pending_work() {
        let mut idx = ColdIndex::default();
        for key in [10, 20, 30, 40] {
            let mut snap = snapshot_with_job(key, key + 1, "w");
            snap.jobs[0].state = JobState::Completed;
            snap.instance.parent_process_instance_key = Some(1);
            idx.insert(&snap);
        }
        // A failed (incident-parked) child: known pending work.
        let mut failed = snapshot_with_job(25, 26, "w");
        failed.jobs[0].state = JobState::Failed;
        failed.instance.parent_process_instance_key = Some(1);
        idx.insert(&failed);
        // A live-job child is never a suspect.
        let mut live = snapshot_with_job(35, 36, "w");
        live.instance.parent_process_instance_key = Some(1);
        idx.insert(&live);
        // The parent (1) has cold children, so it waits on them: not a suspect.
        let mut parent = snapshot_with_job(1, 2, "w");
        parent.jobs[0].state = JobState::Completed;
        idx.insert(&parent);
        // A childless root with no wait state is a suspect (#2145 review): it
        // may rest on a plain end event.
        let mut root = snapshot_with_job(5, 6, "w");
        root.jobs[0].state = JobState::Completed;
        idx.insert(&root);

        // Keys ascending: 1 parent, 5 root, 10, 20, 25 failed, 30, 35 live, 40.
        assert_eq!(
            idx.stranded_child_suspects(None, 10),
            (vec![5, 10, 20, 30, 40], None)
        );
        // The budget bounds entries examined, not matches: the parent (1) counts.
        assert_eq!(idx.stranded_child_suspects(None, 1), (vec![], Some(1)));
        assert_eq!(
            idx.stranded_child_suspects(Some(1), 2),
            (vec![5, 10], Some(10))
        );
        assert_eq!(
            idx.stranded_child_suspects(Some(10), 2),
            (vec![20], Some(25))
        );
        // A page of only non-suspects still advances the cursor.
        assert_eq!(
            idx.stranded_child_suspects(Some(25), 1),
            (vec![30], Some(30))
        );
        assert_eq!(idx.stranded_child_suspects(Some(30), 1), (vec![], Some(35)));
        // Exhausting the index ends the pass.
        assert_eq!(idx.stranded_child_suspects(Some(35), 2), (vec![40], None));
        assert_eq!(idx.stranded_child_suspects(Some(40), 2), (vec![], None));
    }

    /// #2178 (from the #2155 review): an instance blocked on ANY open
    /// subscription is waiting, not stranded. The suspect scan once ignored
    /// signal and conditional subscriptions, so the stranded sweep paged such
    /// an instance in, found nothing to repair, memory pressure spilled it
    /// again, and the next sweep paged it back in: an endless spill/restore
    /// cycle. Each wait kind a cold snapshot can own must exclude it, and only
    /// an OPEN subscription counts as a wait.
    #[test]
    fn instances_blocked_on_any_subscription_are_not_stranded_suspects() {
        use nanobpmn_engine_core::{ConditionalSubscription, SignalSubscription};
        let idle = |key: Key| {
            let mut snap = snapshot_with_job(key, key + 1, "w");
            snap.jobs[0].state = JobState::Completed;
            snap
        };
        let signal = |key: Key, state| SignalSubscription {
            key: key + 2,
            instance_key: key,
            element_instance_key: 0,
            element_id: "s".into(),
            signal_name: "go".into(),
            state,
            kind: MessageSubscriptionKind::IntermediateCatch,
        };
        let conditional = |key: Key, state| ConditionalSubscription {
            key: key + 3,
            instance_key: key,
            element_instance_key: 0,
            element_id: "c".into(),
            condition: "=x > 1".into(),
            referenced_vars: vec!["x".into()],
            state,
            kind: MessageSubscriptionKind::IntermediateCatch,
        };
        let mut idx = ColdIndex::default();
        let mut on_signal = idle(10);
        on_signal
            .signal_subscriptions
            .push(signal(10, MessageSubscriptionState::Open));
        idx.insert(&on_signal);
        let mut on_condition = idle(20);
        on_condition
            .conditional_subscriptions
            .push(conditional(20, MessageSubscriptionState::Open));
        idx.insert(&on_condition);
        // Settled subscriptions are history, not waits: still suspects.
        let mut settled = idle(30);
        settled
            .signal_subscriptions
            .push(signal(30, MessageSubscriptionState::Correlated));
        settled
            .conditional_subscriptions
            .push(conditional(30, MessageSubscriptionState::Correlated));
        idx.insert(&settled);
        assert_eq!(idx.stranded_child_suspects(None, 10), (vec![30], None));

        // Restoring and re-spilling the waiting instances never makes them
        // suspects: no sweep pages them in again.
        for _ in 0..3 {
            idx.remove(10);
            idx.remove(20);
            idx.insert(&on_signal);
            idx.insert(&on_condition);
            assert_eq!(idx.stranded_child_suspects(None, 10), (vec![30], None));
        }
    }

    /// #2178 review: an armed event sub-process start (message, signal,
    /// conditional or timer) is a scope trigger, not a wait. A legacy-cold
    /// root resting on its plain end event with one armed is still a stranded
    /// suspect — the repair kernel ignores triggers — yet the trigger keeps its
    /// routing entry so it can still page the instance in.
    #[test]
    fn armed_event_subprocess_triggers_are_not_waits() {
        use nanobpmn_engine_core::{ConditionalSubscription, SignalSubscription};
        let esp = || MessageSubscriptionKind::EventSubProcess {
            esp_element_id: "esp".into(),
            interrupting: false,
        };
        let idle = |key: Key| {
            let mut snap = snapshot_with_job(key, key + 1, "w");
            snap.jobs[0].state = JobState::Completed;
            snap
        };
        let mut idx = ColdIndex::default();
        let mut on_message = idle(10);
        on_message.message_subscriptions.push(MessageSubscription {
            start_message_key: None,
            key: 12,
            instance_key: 10,
            element_instance_key: 0,
            element_id: "m".into(),
            message_name: "msg".into(),
            correlation_key: "ck".into(),
            state: MessageSubscriptionState::Open,
            kind: esp(),
            correlated_message_keys: Default::default(),
            awaiting_ack: None,
            rescan_from: None,
            resume_pending: false,
            resume_generation: 0,
            deferred: false,
            last_answered_delivery: 0,
            process_id: None,
        });
        idx.insert(&on_message);
        let mut on_signal = idle(20);
        on_signal.signal_subscriptions.push(SignalSubscription {
            key: 22,
            instance_key: 20,
            element_instance_key: 0,
            element_id: "s".into(),
            signal_name: "go".into(),
            state: MessageSubscriptionState::Open,
            kind: esp(),
        });
        idx.insert(&on_signal);
        let mut on_condition = idle(30);
        on_condition
            .conditional_subscriptions
            .push(ConditionalSubscription {
                key: 32,
                instance_key: 30,
                element_instance_key: 0,
                element_id: "c".into(),
                condition: "=x > 1".into(),
                referenced_vars: vec!["x".into()],
                state: MessageSubscriptionState::Open,
                kind: esp(),
            });
        idx.insert(&on_condition);
        let mut on_timer = idle(40);
        on_timer.timers.push(Timer {
            key: 42,
            instance_key: 40,
            element_instance_key: 0,
            element_id: "t".into(),
            due_at: 7,
            state: TimerState::Created,
            kind: TimerKind::EventSubProcess {
                esp_element_id: "esp".into(),
                interrupting: true,
            },
            repetitions: None,
        });
        idx.insert(&on_timer);
        assert_eq!(
            idx.stranded_child_suspects(None, 10),
            (vec![10, 20, 30, 40], None)
        );
        assert_eq!(idx.by_signal.get("go").map(|s| s.len()), Some(1));
        assert_eq!(idx.by_timer.get(&7).map(|s| s.len()), Some(1));
        assert_eq!(idx.by_message.len(), 1);
    }

    /// #2178 review: a cross-partition message catch parks its token in an
    /// instance-partition `Opening` subscription. That is a wait, so the
    /// instance is not a stranded suspect, but no local message routes to it.
    #[test]
    fn cross_partition_opening_message_catch_is_a_wait_without_routing() {
        let sub = |key: Key, kind| MessageSubscription {
            start_message_key: None,
            key: key + 2,
            instance_key: key,
            element_instance_key: 0,
            element_id: "m".into(),
            message_name: "msg".into(),
            correlation_key: "ck".into(),
            state: MessageSubscriptionState::Opening,
            kind,
            correlated_message_keys: Default::default(),
            awaiting_ack: None,
            rescan_from: None,
            resume_pending: false,
            resume_generation: 0,
            deferred: false,
            last_answered_delivery: 0,
            process_id: None,
        };
        let idle = |key: Key| {
            let mut snap = snapshot_with_job(key, key + 1, "w");
            snap.jobs[0].state = JobState::Completed;
            snap
        };
        let mut idx = ColdIndex::default();
        let mut catch = idle(10);
        catch
            .message_subscriptions
            .push(sub(10, MessageSubscriptionKind::IntermediateCatch));
        idx.insert(&catch);
        // An Opening event sub-process trigger is still not a wait.
        let mut trigger = idle(20);
        trigger.message_subscriptions.push(sub(
            20,
            MessageSubscriptionKind::EventSubProcess {
                esp_element_id: "esp".into(),
                interrupting: false,
            },
        ));
        idx.insert(&trigger);
        assert_eq!(idx.stranded_child_suspects(None, 10), (vec![20], None));
        assert!(idx.by_message.is_empty());
        for _ in 0..3 {
            idx.remove(10);
            idx.insert(&catch);
            assert_eq!(idx.stranded_child_suspects(None, 10), (vec![20], None));
        }
    }

    /// The owners of the first `limit` jobs of the `job_type` line at `now`.
    fn line(idx: &mut ColdIndex, job_type: &str, now: u64, limit: usize) -> Vec<Key> {
        idx.activation_line(job_type, now, &BTreeSet::new(), limit)
            .into_iter()
            .map(|(_, key)| key)
            .collect()
    }

    /// #4663: the cold line follows the engine's activation order: highest
    /// priority first, then the lowest JOB key, whatever the instance keys.
    #[test]
    fn job_type_line_follows_the_activation_order() {
        let with = |key: Key, jobs: &[(Key, i32)]| {
            let mut snapshot = snapshot_with_job(key, key + 1, "payment");
            snapshot.jobs = jobs
                .iter()
                .map(|&(job_key, priority)| Job {
                    priority,
                    ..job(job_key, key, "payment")
                })
                .collect();
            snapshot
        };
        let mut idx = ColdIndex::default();
        idx.insert(&with(100, &[(900, 0)]));
        idx.insert(&with(200, &[(201, -5), (902, 80)]));
        idx.insert(&with(300, &[(301, 80), (302, 0)]));
        idx.insert(&with(400, &[(401, i32::MAX)]));
        idx.insert(&with(500, &[(501, i32::MIN)]));
        let want = [400, 300, 200, 300, 100, 200, 500];
        assert_eq!(line(&mut idx, "payment", 0, 10), want);
        assert_eq!(line(&mut idx, "payment", 0, 2), want[..2]);
        let skipped = idx.activation_line("payment", 0, &BTreeSet::from([400, 300]), 1);
        assert_eq!(skipped[0].1, 200);
        for key in [100, 200, 300, 400, 500] {
            idx.remove(key);
        }
        assert!(idx.by_job_type.is_empty());
    }

    /// #4663 (review): a job waiting out its `retryBackOff` or its lock is in
    /// the line only once it is due, and then at its own priority.
    #[test]
    fn job_type_line_holds_only_due_jobs() {
        let mut snapshot = snapshot_with_job(100, 101, "payment");
        snapshot.jobs = vec![
            Job {
                priority: 100,
                retry_backoff_until: Some(50),
                ..job(101, 100, "payment")
            },
            Job {
                priority: 95,
                state: JobState::Activated,
                deadline: Some(70),
                ..job(102, 100, "payment")
            },
            job(103, 100, "payment"),
        ];
        let mut idx = ColdIndex::default();
        idx.insert(&snapshot);
        idx.insert(&snapshot_with_job(200, 201, "payment"));
        let keys = |idx: &mut ColdIndex, now| -> Vec<Key> {
            idx.activation_line("payment", now, &BTreeSet::new(), 10)
                .into_iter()
                .map(|(rank, _)| rank.order.1)
                .collect()
        };
        assert_eq!(keys(&mut idx, 49), [103, 201]);
        assert_eq!(keys(&mut idx, 50), [101, 103, 201]);
        assert_eq!(keys(&mut idx, 70), [101, 102, 103, 201]);
        // The strict path still sees the instance, due or not.
        assert_eq!(
            idx.instances_for_job_type("payment"),
            BTreeSet::from([100, 200])
        );
        idx.demote("payment", 100);
        assert_eq!(keys(&mut idx, 70), [201, 101, 102, 103]);
        idx.remove(100);
        idx.remove(200);
        assert!(idx.by_job_type.is_empty());
    }

    /// #4663 (review): a poll moves each due job to the ordered line once, so
    /// a large backlog whose backoffs expired is not collected and sorted again
    /// by every restore pass.
    #[test]
    fn due_jobs_leave_the_deferred_set_once() {
        let mut idx = ColdIndex::default();
        for i in 0..50 {
            let mut snapshot = snapshot_with_job(1_000 + i, 2_000 + i, "payment");
            snapshot.jobs[0].retry_backoff_until = Some(if i < 40 { 50 } else { 90 });
            idx.insert(&snapshot);
        }
        assert_eq!(line(&mut idx, "payment", 50, 1), [1_000]);
        let held = |idx: &ColdIndex| {
            let line = &idx.by_job_type["payment"];
            (line.ready.len(), line.deferred.len())
        };
        assert_eq!(held(&idx), (40, 10));
        for i in 0..50 {
            idx.remove(1_000 + i);
        }
        assert!(idx.by_job_type.is_empty());
    }

    /// #4663 (review): unreadable rows are offered again in turn, whatever
    /// readable work stands before them, and at most once per interval.
    #[test]
    fn unreadable_rows_are_offered_again_in_turn() {
        let mut idx = ColdIndex::default();
        for key in [100, 200, 300] {
            idx.insert(&snapshot_with_job(key, key + 1, "payment"));
        }
        assert!(idx.unreadable_rows_to_retry("payment", 0, 8).is_empty());
        idx.demote("payment", 200);
        idx.demote("payment", 100);
        assert_eq!(idx.unreadable_rows_to_retry("payment", 5, 1), [200]);
        idx.demote("payment", 200);
        let next = 5 + UNREADABLE_RETRY_INTERVAL_MS;
        assert!(
            idx.unreadable_rows_to_retry("payment", next - 1, 8)
                .is_empty()
        );
        assert_eq!(idx.unreadable_rows_to_retry("payment", next, 8), [100, 200]);
        // A clock that stepped back does not stop the retries.
        assert_eq!(idx.unreadable_rows_to_retry("payment", 0, 8), [100, 200]);
    }

    #[test]
    fn routes_jobs_and_job_types_then_clears_on_remove() {
        let mut idx = ColdIndex::default();
        idx.insert(&snapshot_with_job(100, 101, "payment"));
        idx.insert(&snapshot_with_job(200, 201, "payment"));

        assert_eq!(idx.instance_for_job(101), Some(100));
        assert_eq!(idx.instance_for_job(201), Some(200));
        // Oldest-first, limit-respecting.
        assert_eq!(line(&mut idx, "payment", 0, 1), vec![100]);
        assert_eq!(line(&mut idx, "payment", 0, 10), vec![100, 200]);
        assert!(line(&mut idx, "other", 0, 10).is_empty());
        // An unreadable row goes to the back (#1388), so an unreadable oldest
        // row cannot starve later instances; several are retried in turn.
        idx.demote("payment", 100);
        assert_eq!(line(&mut idx, "payment", 0, 10), vec![200, 100]);
        idx.demote("payment", 200);
        assert_eq!(line(&mut idx, "payment", 0, 1), vec![100]);
        idx.demote("other", 100);
        idx.demote("payment", 999);
        assert_eq!(line(&mut idx, "payment", 0, 10), vec![100, 200]);
        assert!(line(&mut idx, "other", 0, 10).is_empty());

        idx.remove(100);
        assert_eq!(idx.instance_for_job(101), None);
        assert_eq!(line(&mut idx, "payment", 0, 10), vec![200]);
        idx.remove(200);
        assert!(line(&mut idx, "payment", 0, 10).is_empty());
        assert_eq!(idx.len(), 0);
    }

    /// #2126: an open signal subscription routes a `BroadcastSignal` for its
    /// name to the cold instance; a closed one, another name, or a removed
    /// instance does not.
    #[test]
    fn routes_open_signal_subscriptions_then_clears_on_remove() {
        use nanobpmn_engine_core::SignalSubscription;
        let mut idx = ColdIndex::default();
        let mut snap = snapshot_with_job(400, 401, "work");
        for (key, name, state) in [
            (410, "go", MessageSubscriptionState::Open),
            (411, "closed", MessageSubscriptionState::Correlated),
        ] {
            snap.signal_subscriptions.push(SignalSubscription {
                key,
                instance_key: 400,
                element_instance_key: 0,
                element_id: "s".into(),
                signal_name: name.into(),
                state,
                kind: MessageSubscriptionKind::IntermediateCatch,
            });
        }
        idx.insert(&snap);
        let cast = |name: &str| Command::BroadcastSignal {
            signal_name: name.into(),
            variables: Default::default(),
            signal_key: None,
        };
        assert_eq!(idx.instances_for_signal("go"), vec![400]);
        assert_eq!(idx.command_targets(&cast("go")), vec![400]);
        assert!(idx.command_targets(&cast("closed")).is_empty());
        assert!(idx.command_targets(&cast("other")).is_empty());
        idx.remove(400);
        assert!(idx.command_targets(&cast("go")).is_empty());
        assert!(idx.by_signal.is_empty());
    }

    /// #2578 review: a windowed signal chunk pages in only cold instances
    /// with an open subscription keyed in `(cursor, watermark]`.
    #[test]
    fn signal_window_selects_by_subscription_key() {
        use nanobpmn_engine_core::SignalSubscription;
        let mut idx = ColdIndex::default();
        for (inst, sub) in [(10, 12), (20, 22), (30, 32)] {
            let mut snap = snapshot_with_job(inst, inst + 1, "w");
            snap.signal_subscriptions.push(SignalSubscription {
                key: sub,
                instance_key: inst,
                element_instance_key: 0,
                element_id: "s".into(),
                signal_name: "go".into(),
                state: MessageSubscriptionState::Open,
                kind: MessageSubscriptionKind::IntermediateCatch,
            });
            idx.insert(&snap);
        }
        assert_eq!(
            idx.instances_for_signal_window("go", 0, 32),
            vec![10, 20, 30]
        );
        // Delivered (<= cursor) and post-broadcast (> watermark) are excluded.
        assert_eq!(idx.instances_for_signal_window("go", 12, 22), vec![20]);
        assert!(idx.instances_for_signal_window("go", 32, 32).is_empty());
        assert!(idx.instances_for_signal_window("go", 40, 10).is_empty());
        assert!(idx.instances_for_signal_window("other", 0, 99).is_empty());
    }

    #[test]
    fn routes_messages_and_due_timers() {
        let mut idx = ColdIndex::default();
        let mut snap = snapshot_with_job(300, 301, "work");
        snap.message_subscriptions.push(MessageSubscription {
            start_message_key: None,
            key: 310,
            instance_key: 300,
            element_instance_key: 0,
            element_id: "m".into(),
            message_name: "approve".into(),
            correlation_key: "A".into(),
            state: MessageSubscriptionState::Open,
            kind: MessageSubscriptionKind::IntermediateCatch,
            correlated_message_keys: Default::default(),
            awaiting_ack: None,
            rescan_from: None,
            resume_pending: false,
            resume_generation: 0,
            deferred: false,
            last_answered_delivery: 0,
            process_id: None,
        });
        snap.timers.push(Timer {
            key: 320,
            instance_key: 300,
            element_instance_key: 0,
            element_id: "t".into(),
            due_at: 5_000,
            state: TimerState::Created,
            kind: TimerKind::IntermediateCatch,
            repetitions: None,
        });
        idx.insert(&snap);

        assert_eq!(idx.instances_for_message("approve", "A"), vec![300]);
        assert!(idx.instances_for_message("approve", "B").is_empty());
        assert!(idx.instances_due(4_999).is_empty(), "not yet due");
        assert_eq!(idx.instances_due(5_000), vec![300], "due at boundary");
        // The O(log n) tick pre-check probe (#1483) agrees with the scan.
        assert!(!idx.has_due_timers(4_999), "not yet due");
        assert!(idx.has_due_timers(5_000), "due at boundary");
        assert!(idx.contains(300));

        idx.remove(300);
        assert!(idx.instances_for_message("approve", "A").is_empty());
        assert!(idx.instances_due(10_000).is_empty());
        assert!(!idx.has_due_timers(10_000));
        assert!(!idx.contains(300));
    }

    /// #1949: a routed buffered delivery to a cold-spilled instance pages it
    /// in before applying, so its receipt is derived from the real
    /// subscription record rather than an absent one.
    #[test]
    fn routes_a_routed_message_delivery_to_its_cold_instance() {
        let mut idx = ColdIndex::default();
        idx.insert(&snapshot_with_job(400, 401, "work"));
        let deliver = |instance_key| Command::CorrelateMessageSubscription {
            subscription_key: 410,
            message_key: 411,
            instance_key,
            element_instance_key: 0,
            element_id: "m".into(),
            kind: MessageSubscriptionKind::IntermediateCatch,
            variables: Default::default(),
            delivery_key: 412,
            ack_partition: Some(1),
        };
        assert_eq!(idx.command_targets(&deliver(400)), vec![400]);
        assert!(idx.command_targets(&deliver(999)).is_empty(), "not cold");
    }

    #[test]
    fn routes_element_instance_scopes_for_set_variables() {
        let mut idx = ColdIndex::default();
        let mut snap = snapshot_with_job(400, 401, "work");
        // an active token scope within the instance (the SetVariables target)
        snap.instance.active.insert(450, "task".into());
        idx.insert(&snap);

        // both the instance root and the element-instance scope resolve to it
        assert!(idx.contains(400));
        assert_eq!(idx.instance_for_scope(450), Some(400));
        assert_eq!(idx.instance_for_scope(999), None);

        idx.remove(400);
        assert_eq!(idx.instance_for_scope(450), None);
    }

    /// Every by-instance-key lifecycle command addressing a cold instance pages
    /// it in (#1948 review): a cold LIVE instance must be judged exactly as its
    /// resident equivalent, not as absent.
    #[test]
    fn routes_by_instance_lifecycle_commands_to_cold_instances() {
        let mut idx = ColdIndex::default();
        idx.insert(&snapshot_with_job(700, 701, "work"));
        for command in [
            Command::CancelInstance {
                instance_key: 700,
                terminate_suspended: true,
            },
            Command::SuspendInstance { instance_key: 700 },
            Command::ResumeInstance { instance_key: 700 },
            Command::DeleteProcessInstanceHistory { instance_key: 700 },
        ] {
            assert_eq!(idx.command_targets(&command), vec![700], "{command:?}");
        }
        assert!(
            idx.command_targets(&Command::DeleteProcessInstanceHistory { instance_key: 999 })
                .is_empty()
        );
    }

    /// #1954 review: `DeleteResource` is gated on the definition's live
    /// instances, so it must page in a cold instance of that definition —
    /// one bounded witness, never the whole set — or replicas with different spill residency decide the
    /// same deletion differently.
    #[test]
    fn routes_resource_deletion_to_cold_instances_of_the_definition() {
        let mut idx = ColdIndex::default();
        for (key, definition) in [(800, 50), (810, 50), (820, 60)] {
            let mut snap = snapshot_with_job(key, key + 1, "work");
            snap.instance.process_definition_key = definition;
            idx.insert(&snap);
        }
        let delete = |resource_key| Command::DeleteResource {
            resource_key,
            distributed: None,
            attempt: 0,
            delete_history: false,
            drain: true,
        };
        // One witness suffices to reject: never page the whole set in.
        assert_eq!(idx.command_targets(&delete(50)), vec![800]);
        assert_eq!(idx.command_targets(&delete(60)), vec![820]);
        assert!(idx.command_targets(&delete(70)).is_empty());
        // #3209: a process copy and the finalize are gated on the same live
        // instances, so they route to the same witness; the begin, a fence
        // (live instances drain, never reject) and a non-process copy are
        // never gated.
        assert_eq!(
            idx.command_targets(&Command::FinalizeResourceDeletion { resource_key: 50 }),
            vec![800]
        );
        assert_eq!(
            idx.command_targets(&Command::DeleteResource {
                resource_key: 50,
                distributed: Some(nanobpmn_engine_core::DeletedResourceKind::Process),
                attempt: 0,
                delete_history: false,
                drain: true,
            }),
            vec![800]
        );
        assert!(
            idx.command_targets(&Command::BeginResourceDeletion {
                resource_key: 50,
                drain: true
            })
            .is_empty()
        );
        for release in [false, true] {
            assert!(
                idx.command_targets(&Command::FenceResourceDeletion {
                    resource_key: 50,
                    release,
                    attempt: 3,
                    drain: true,
                })
                .is_empty()
            );
        }
        assert!(
            idx.command_targets(&Command::DeleteResource {
                resource_key: 50,
                distributed: Some(nanobpmn_engine_core::DeletedResourceKind::Form),
                attempt: 0,
                delete_history: false,
                drain: true,
            })
            .is_empty()
        );

        idx.remove(800);
        assert_eq!(idx.command_targets(&delete(50)), vec![810]);
        idx.remove(810);
        assert!(idx.command_targets(&delete(50)).is_empty());

        // A legacy (pre-pinning, definition key 0) cold instance is indexed by
        // its process id: the bucket mixes processes, so the witness must
        // match the target's process, not merely be the lowest legacy key.
        for (key, process) in [(830, "other"), (840, "orders")] {
            let mut legacy = snapshot_with_job(key, key + 1, "work");
            legacy.instance.process_definition_key = 0;
            legacy.instance.process_id = process.into();
            idx.insert(&legacy);
        }
        assert_eq!(idx.command_targets(&delete(60)), vec![820]);
        assert!(idx.command_targets(&delete(70)).is_empty());
        assert_eq!(idx.legacy_deletion_witness("orders"), Some(840));
        assert_eq!(idx.legacy_deletion_witness("other"), Some(830));
        assert_eq!(idx.legacy_deletion_witness("missing"), None);
        idx.remove(840);
        assert_eq!(idx.legacy_deletion_witness("orders"), None);
    }
}
