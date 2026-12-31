//! `impl Engine` methods: api concern (extracted from the monolithic engine module).

use super::*;
use crate::json::write_json_string;

/// The custom-header key under which resolved [`crate::model::LinkedResource`]s are delivered
/// to the worker (Zeebe `linkedResources`). The value is a JSON array of
/// `{ resourceKey, resourceType, linkName }` objects.
pub(super) const LINKED_RESOURCES_HEADER: &str = "linkedResources";

impl Engine {
    /// Looks up a process instance.
    pub fn instance(&self, key: Key) -> Option<&state::ProcessInstance> {
        self.state.instances.get(&key)
    }

    /// Returns `true` if the instance exists and has completed.
    pub fn is_completed(&self, key: Key) -> bool {
        matches!(
            self.state.instances.get(&key).map(|i| i.state),
            Some(ProcessInstanceState::Completed)
        )
    }

    /// Looks up a job.
    pub fn job(&self, key: Key) -> Option<&state::Job> {
        self.state.jobs.get(&key)
    }

    /// Looks up an incident by key, whether active or resolved (resolved records
    /// are retained for audit).
    pub fn incident(&self, key: Key) -> Option<&state::Incident> {
        self.state.incidents.get(&key)
    }

    /// The process instance owning the entity `command` targets by key (a
    /// user task, job, incident or variable scope), resolved from the current
    /// state, or `None` when the command names none or the entity is unknown.
    /// Lets a rejected command's audit entry (#2705) name its instance, so
    /// the instance's history deletion removes it too.
    pub fn command_target_instance(&self, command: &Command) -> Option<Key> {
        match command {
            Command::CompleteUserTask { user_task_key, .. }
            | Command::AssignUserTask { user_task_key, .. }
            | Command::UnassignUserTask { user_task_key }
            | Command::UpdateUserTask { user_task_key, .. } => self
                .state
                .user_tasks
                .get(user_task_key)
                .map(|t| t.instance_key),
            Command::UpdateJobRetries { job_key, .. }
            | Command::UpdateJobTimeout { job_key, .. }
            | Command::UpdateJob { job_key, .. } => {
                self.state.jobs.get(job_key).map(|j| j.instance_key)
            }
            Command::ResolveIncident { incident_key } => self
                .state
                .incidents
                .get(incident_key)
                .map(|i| i.instance_key),
            Command::SetVariables { scope_key, .. } => self.resolve_scope(*scope_key),
            _ => None,
        }
    }

    /// All incidents ever raised, active and resolved (resolved records are
    /// retained as an audit trail). Filter by [`state::Incident::state`] for a
    /// specific lifecycle state.
    pub fn incidents(&self) -> Vec<&state::Incident> {
        self.state.incidents.values().collect()
    }

    /// Only the currently-active (open) incidents.
    pub fn active_incidents(&self) -> Vec<&state::Incident> {
        self.state
            .incidents
            .values()
            .filter(|i| i.state == state::IncidentState::Active)
            .collect()
    }

    /// All jobs currently awaiting activation (created, or with an expired lock).
    pub fn pending_jobs(&self) -> Vec<&state::Job> {
        self.state
            .jobs
            .values()
            .filter(|j| j.state == state::JobState::Created)
            .collect()
    }

    /// The currently-held soft locks as `(job_key, deadline)` pairs.
    /// Durable activations, including unleased ones, are excluded. Used by the
    /// best-effort **lease digest** (leader-local activation, `digest` mode): a
    /// partition leader periodically broadcasts these so a future leader can
    /// recover them on takeover ([`Engine::recover_lease`]) and honour the
    /// deadline before redelivering, instead of redelivering immediately. Pure
    /// read; the digest is soft state and is never journaled or replicated.
    pub fn activated_leases(&self) -> Vec<(Key, u64)> {
        self.state
            .jobs
            .values()
            .filter(|j| j.state == state::JobState::Activated && !j.has_replicated_lock())
            .filter_map(|j| j.deadline.map(|d| (j.key, d)))
            .collect()
    }

    /// The local part of the last key this engine issued: where its key
    /// allocator stands. Pure read.
    pub fn last_local_key(&self) -> u64 {
        self.next_local
    }

    /// The journal form of every soft (leader-local) activation held now, so a
    /// planned handover can make them durable before its fence position
    /// (#4333): the next leader then honours each lock instead of handing the
    /// job out again at once. A lock whose deadline was moved since is its
    /// original grant followed by the move, so replay keeps the activation's
    /// own timeout. Pure read; the locks stay as they are.
    pub fn soft_activation_events(&self) -> Vec<Event> {
        self.activated_leases()
            .into_iter()
            .filter_map(|(key, deadline)| Some((key, deadline, self.state.jobs.get(&key)?)))
            .flat_map(|(key, deadline, job)| {
                let granted = job
                    .activated_at
                    .zip(job.activation_timeout)
                    .map_or(deadline, |(at, timeout)| at.saturating_add(timeout));
                let grant = Event::JobActivated {
                    job_key: key,
                    instance_key: job.instance_key,
                    durable: false,
                    worker: job.attribution_worker().unwrap_or_default(),
                    deadline: granted,
                    activated_at: job.activated_at,
                    fetch_variables: Vec::new(),
                    lease_token: job.lease_token.clone(),
                };
                let moved = (granted != deadline).then_some(Event::JobTimeoutUpdated {
                    job_key: key,
                    instance_key: job.instance_key,
                    deadline,
                    operation_reference: None,
                });
                std::iter::once(grant).chain(moved)
            })
            .collect()
    }

    /// Stamps the authoritative terminal attribution (#963) onto a
    /// `CompleteJob` / `FailJob` / `ThrowJobError` about to be **proposed** for
    /// replication, resolved from THIS (proposing) engine's live state. Every
    /// replica then applies the identical stamped command and persists the same
    /// terminal event, whatever its own replica-local soft-activation state.
    ///
    /// Always overwrites any existing stamp: the proposer is the single
    /// authority (a command forwarded from a non-leader must not keep that
    /// node's view). A job not resident here (unknown, or cold-spilled and
    /// rehydrated only later at apply time) is stamped as *resolved absent*
    /// (`worker: None`), so every replica attributes it identically instead of
    /// falling back to its own live state; an unknown job is still rejected by
    /// the engine's own validation on every replica. Any other command is left
    /// untouched.
    pub fn stamp_terminal_attribution(&self, command: &mut Command) {
        let (job_key, attribution) = match command {
            Command::CompleteJob {
                job_key,
                attribution,
                ..
            }
            | Command::FailJob {
                job_key,
                attribution,
                ..
            }
            | Command::ThrowJobError {
                job_key,
                attribution,
                ..
            } => (*job_key, attribution),
            _ => return,
        };
        let job = self.state.jobs.get(&job_key);
        *attribution = Some(JobAttribution {
            worker: job.and_then(|job| job.attribution_worker()),
            // The proposer's live lock (soft or durable) — or, for an already
            // terminal job, its retained first-terminal deadline (#1494).
            deadline: job.and_then(|job| match job.terminal_end {
                Some(end) => end.deadline,
                None => job.deadline,
            }),
        });
    }

    /// Whether `command` can terminate a soft-activated job on this partition
    /// (directly or by cascade) — the single source of truth for which
    /// commands need the leader-side proposal stamp (#1570). Exhaustive with
    /// no catch-all, so a new `Command` variant must make a deliberate choice.
    pub fn command_may_cascade_soft_jobs(command: &Command) -> bool {
        match command {
            Command::CancelInstance { .. }
            // #2578: a cancel chunk cancels jobs; a signal chunk can
            // interrupt an activity like the broadcast's first chunk.
            | Command::ContinueFanout { .. }
            | Command::ModifyInstance { .. }
            | Command::MigrateInstance { .. }
            | Command::CorrelateMessageSubscription { .. }
            | Command::ActivateAdHocActivities { .. }
            | Command::CompleteJob { .. }
            // #2087: a replayed completion runs the parent onward, which can
            // reach a terminate end event like any other completion.
            | Command::RecoverStrandedCompletions { .. }
            | Command::FailJob { .. }
            | Command::ThrowJobError { .. }
            | Command::CompleteUserTask { .. }
            | Command::AssignUserTask { .. }
            | Command::UnassignUserTask { .. }
            | Command::UpdateUserTask { .. }
            | Command::ResolveIncident { .. }
            | Command::SetVariables { .. }
            | Command::CorrelateMessage { .. }
            | Command::TriggerTimers { .. }
            | Command::BroadcastSignal { .. }
            // #2012: the resume re-offer (#1949) can correlate a LOCAL buffered
            // message, e.g. an interrupting boundary cancelling a soft job.
            | Command::ResumeInstance { .. } => true,
            Command::DeployProcess(_)
            | Command::DeployResources(_)
            | Command::DeployDecisionRequirements(_)
            | Command::DeployForms(_)
            | Command::DeployGenericResources(_)
            | Command::DeployBundle(_)
            | Command::DeleteDecisionInstance { .. }
            | Command::DeleteProcessInstanceHistory { .. }
            | Command::DeleteResource { .. }
            | Command::FenceResourceDeletion { .. }
            | Command::BeginResourceDeletion { .. }
            | Command::ReleaseResourceDeletionFenceThrough { .. }
            | Command::AckResourceDeletionRelease { .. }
            | Command::FinalizeResourceDeletion { .. }
            | Command::CompleteDeferredHistoryCleanup { .. }
            | Command::CreateClusterVariable { .. }
            | Command::UpdateClusterVariable { .. }
            | Command::DeleteClusterVariable { .. }
            | Command::CreateGlobalTaskListener { .. }
            | Command::UpdateGlobalTaskListener { .. }
            | Command::DeleteGlobalTaskListener { .. }
            | Command::AcknowledgeDistribution { .. }
            | Command::EvaluateDecision { .. }
            | Command::CreateInstance { .. }
            | Command::ActivateJobs { .. }
            | Command::ActivateJobsByKey { .. }
            | Command::ExpireJobs { .. }
            | Command::ExpireJobsByDurability { .. }
            | Command::UpdateJobRetries { .. }
            | Command::UpdateJobTimeout { .. }
            | Command::UpdateJob { .. }
            | Command::EvaluateConditionalStartEvents { .. }
            | Command::OpenMessageSubscription { .. }
            | Command::CloseMessageSubscription { .. }
            | Command::AcknowledgeMessageCorrelation { .. }
            | Command::ResumeMessageSubscription { .. }
            | Command::ConfirmMessageSubscriptionResume { .. }
            | Command::SettleMessageCorrelationReceipt { .. }
            | Command::SuspendInstance { .. }
            | Command::SetProcessDefinitionSuspension { .. }
            | Command::InstallDeployment { .. }
            | Command::Identity { .. }
            | Command::DispatchStartInstance { .. }
            | Command::ReleaseMessageStartLock { .. }
            | Command::AcknowledgeStartInstanceDispatch { .. }
            | Command::SettleStartInstanceDispatch { .. }
            | Command::CreateAgentInstance { .. }
            | Command::UpdateAgentInstance { .. }
            | Command::CompleteAgentInstance { .. }
            | Command::QuarantineOffheapOrphan { .. }
            | Command::QuarantineColdOrphan { .. }
            | Command::SetLenientCompletion { .. }
            | Command::SetExportingPhase { .. }
            | Command::ActivateDeploymentInstallStaging {}
            | Command::FenceEnforcementPolicy => false,
        }
    }

    /// Whether applying `command` can start a process instance on the
    /// engine's own initiative (#2277) — a message start event, a timer start
    /// event, or a routed start dispatch — i.e. the commands the host stamps
    /// with the disk-pressure start-admission decision
    /// ([`Engine::set_start_admission_shed`]). Exhaustive with no catch-all,
    /// so a new `Command` variant (or a new start trigger such as signal
    /// start events) must make a deliberate choice.
    ///
    /// Client creates (`CreateInstance`, `EvaluateConditionalStartEvents`) are
    /// shed at the host's request edge instead. Deferred message starts
    /// released when a holder instance ends were admitted at publish time and
    /// are not withheld. `BroadcastSignal` starts nothing: the engine has no
    /// signal start event.
    pub fn command_may_start_instances(command: &Command) -> bool {
        match command {
            Command::CorrelateMessage { .. }
            | Command::TriggerTimers { .. }
            | Command::DispatchStartInstance { .. } => true,
            Command::CancelInstance { .. }
            | Command::ModifyInstance { .. }
            | Command::MigrateInstance { .. }
            | Command::CorrelateMessageSubscription { .. }
            | Command::ActivateAdHocActivities { .. }
            | Command::CompleteJob { .. }
            | Command::RecoverStrandedCompletions { .. }
            | Command::FailJob { .. }
            | Command::ThrowJobError { .. }
            | Command::CompleteUserTask { .. }
            | Command::AssignUserTask { .. }
            | Command::UnassignUserTask { .. }
            | Command::UpdateUserTask { .. }
            | Command::ResolveIncident { .. }
            | Command::SetVariables { .. }
            | Command::BroadcastSignal { .. }
            // Continues a signal broadcast or a cancel (#2578): starts nothing.
            | Command::ContinueFanout { .. }
            | Command::ResumeInstance { .. }
            | Command::DeployProcess(_)
            | Command::DeployResources(_)
            | Command::DeployDecisionRequirements(_)
            | Command::DeployForms(_)
            | Command::DeployGenericResources(_)
            | Command::DeployBundle(_)
            | Command::DeleteDecisionInstance { .. }
            | Command::DeleteProcessInstanceHistory { .. }
            | Command::DeleteResource { .. }
            | Command::FenceResourceDeletion { .. }
            | Command::BeginResourceDeletion { .. }
            | Command::ReleaseResourceDeletionFenceThrough { .. }
            | Command::AckResourceDeletionRelease { .. }
            | Command::FinalizeResourceDeletion { .. }
            | Command::CompleteDeferredHistoryCleanup { .. }
            | Command::CreateClusterVariable { .. }
            | Command::UpdateClusterVariable { .. }
            | Command::DeleteClusterVariable { .. }
            | Command::CreateGlobalTaskListener { .. }
            | Command::UpdateGlobalTaskListener { .. }
            | Command::DeleteGlobalTaskListener { .. }
            | Command::AcknowledgeDistribution { .. }
            | Command::EvaluateDecision { .. }
            | Command::CreateInstance { .. }
            | Command::ActivateJobs { .. }
            | Command::ActivateJobsByKey { .. }
            | Command::ExpireJobs { .. }
            | Command::ExpireJobsByDurability { .. }
            | Command::UpdateJobRetries { .. }
            | Command::UpdateJobTimeout { .. }
            | Command::UpdateJob { .. }
            | Command::EvaluateConditionalStartEvents { .. }
            | Command::OpenMessageSubscription { .. }
            | Command::CloseMessageSubscription { .. }
            | Command::AcknowledgeMessageCorrelation { .. }
            | Command::ResumeMessageSubscription { .. }
            | Command::ConfirmMessageSubscriptionResume { .. }
            | Command::SettleMessageCorrelationReceipt { .. }
            | Command::SuspendInstance { .. }
            | Command::SetProcessDefinitionSuspension { .. }
            | Command::InstallDeployment { .. }
            | Command::Identity { .. }
            | Command::ReleaseMessageStartLock { .. }
            | Command::AcknowledgeStartInstanceDispatch { .. }
            | Command::SettleStartInstanceDispatch { .. }
            | Command::CreateAgentInstance { .. }
            | Command::UpdateAgentInstance { .. }
            | Command::CompleteAgentInstance { .. }
            | Command::QuarantineOffheapOrphan { .. }
            | Command::QuarantineColdOrphan { .. }
            | Command::SetLenientCompletion { .. }
            | Command::SetExportingPhase { .. }
            | Command::ActivateDeploymentInstallStaging {}
            | Command::FenceEnforcementPolicy => false,
        }
    }

    /// Resolves the live soft-activation deadlines of every soft-activated job
    /// on this partition that `command` could terminate by cascade (#1570).
    ///
    /// Called on the PROPOSING leader right before `command` enters the Raft
    /// log (alongside [`Self::stamp_terminal_attribution`]). The returned map
    /// rides the replicated command envelope (`ReplicatedCommand::terminal_deadlines`)
    /// and is supplied to [`Engine::apply_command_records_stamped_at`] on every
    /// replica, so `JobCanceled.deadline` agrees across replicas while
    /// preserving Camunda's "keep the last deadline on CANCELED" for soft jobs.
    ///
    /// Only leader-local (soft) activations with a live deadline are included:
    /// durable activations already replicate their lock and read it from
    /// replicated state at [`Self::job_terminal_deadline`]. Returning an empty
    /// map when no soft jobs are active keeps the wire format byte-identical on
    /// the common path.
    ///
    /// Resolved against the proposer's APPLIED state: a subscription, timer or
    /// terminate path opened by an earlier command that is still queued in the
    /// same propose batch (not yet applied) is not seen, so a soft job it
    /// cancels records `deadline: None` — identically on every replica, since
    /// the stamp is replicated, so this is a precision gap, never a divergence.
    ///
    /// Resident-only: an instance spilled to cold storage hides the call-activity
    /// links through it. A host with a cold tier must use
    /// [`Self::resolve_cascade_terminal_deadlines_with`] and supply its cold
    /// topology, or a soft job above or below a cold intermediate is cancelled
    /// with `deadline: None` (#1856 review).
    pub fn resolve_cascade_terminal_deadlines(&self, command: &Command) -> BTreeMap<Key, u64> {
        self.resolve_cascade_terminal_deadlines_with(command, &NoColdTopology)
    }

    /// [`Self::resolve_cascade_terminal_deadlines`], walking the call-activity
    /// tree through cold (non-resident) instances via `cold` (#1856 review).
    /// Cold instances hold no live activation lock themselves (a locked job
    /// keeps its instance hot), so only the LINKS through them are needed:
    /// the walk ascends through a cold parent and descends through cold
    /// children to reach every resident soft job of the cascade's tree.
    pub fn resolve_cascade_terminal_deadlines_with(
        &self,
        command: &Command,
        cold: &dyn ColdTopology,
    ) -> BTreeMap<Key, u64> {
        // #2578: a continuation chunk cascades like the command it continues.
        if let Command::ContinueFanout { key } = command {
            return self
                .fanout_residency_proxy(*key)
                .map(|proxy| self.resolve_cascade_terminal_deadlines_with(&proxy, cold))
                .unwrap_or_default();
        }
        if self.state.activated_jobs.is_empty() || !Self::command_may_cascade_soft_jobs(command) {
            return BTreeMap::new();
        }
        let mut roots: Vec<Key> = Vec::new();
        match command {
            Command::CancelInstance { instance_key, .. }
            | Command::ModifyInstance { instance_key, .. }
            | Command::MigrateInstance { instance_key, .. }
            | Command::CorrelateMessageSubscription { instance_key, .. }
            | Command::ResumeInstance { instance_key } => {
                roots.push(*instance_key);
            }
            // #2087 review: recovery runs each named instance (and, through
            // the release, its parent) onward, so they are cascade roots.
            Command::RecoverStrandedCompletions {
                instance_keys,
                call_releases,
            } => {
                roots.extend(instance_keys.iter().copied());
                roots.extend(call_releases.iter().map(|(parent, _)| *parent));
            }
            Command::ActivateAdHocActivities {
                ad_hoc_instance_key,
                ..
            } => {
                if let Some(instance_key) = self.resolve_scope(*ad_hoc_instance_key) {
                    roots.push(instance_key);
                }
            }
            Command::CompleteJob { job_key, .. }
            | Command::FailJob { job_key, .. }
            | Command::ThrowJobError { job_key, .. } => {
                if let Some(job) = self.state.jobs.get(job_key) {
                    roots.push(job.instance_key);
                }
            }
            Command::CompleteUserTask { user_task_key, .. }
            | Command::AssignUserTask { user_task_key, .. }
            | Command::UnassignUserTask { user_task_key }
            | Command::UpdateUserTask { user_task_key, .. } => {
                if let Some(task) = self.state.user_tasks.get(user_task_key) {
                    roots.push(task.instance_key);
                }
            }
            Command::ResolveIncident { incident_key } => {
                if let Some(incident) = self.state.incidents.get(incident_key) {
                    roots.push(incident.instance_key);
                }
            }
            Command::SetVariables { scope_key, .. } => {
                if let Some(instance_key) = self.resolve_scope(*scope_key) {
                    roots.push(instance_key);
                }
            }
            Command::CorrelateMessage {
                message_name,
                correlation_key,
                ..
            } => {
                for sub in self.state.message_subscriptions.values() {
                    if sub.state == state::MessageSubscriptionState::Open
                        && sub.message_name == *message_name
                        && sub.correlation_key == *correlation_key
                    {
                        roots.push(sub.instance_key);
                    }
                }
            }
            Command::TriggerTimers { now } => {
                for timer in self.state.timers.values() {
                    if timer.state == state::TimerState::Created && timer.due_at <= *now {
                        roots.push(timer.instance_key);
                    }
                }
            }
            Command::BroadcastSignal { signal_name, .. } => {
                for sub in self.state.signal_subscriptions.values() {
                    if sub.state == state::MessageSubscriptionState::Open
                        && sub.signal_name == *signal_name
                    {
                        roots.push(sub.instance_key);
                    }
                }
            }
            // Non-cascading commands: rejected by the predicate above.
            _ => return BTreeMap::new(),
        }
        // Cold instances the command addresses (paged in on apply): their
        // resident ancestors/descendants are in the cascade too.
        roots.extend(cold.command_roots(command));
        if roots.is_empty() {
            return BTreeMap::new();
        }
        // A cascade propagates UP across call activities too (a child
        // completing/erroring can drive its parent to a terminate end event or
        // an interrupting boundary), so first ascend each root to its
        // top-level ancestor, then walk all call-activity descendants
        // (resident via `children_by_parent`, cold via `cold`), collecting
        // every live soft-activated job's deadline. Both directions pass
        // through cold intermediates (#1856 review).
        let parent_of = |key: Key| match self.state.instances.get(&key) {
            Some(instance) => instance.parent_process_instance_key,
            None => cold.parent_of(key),
        };
        let roots: Vec<Key> = roots
            .into_iter()
            .map(|mut key| {
                let mut hops = BTreeSet::new();
                while hops.insert(key) {
                    match parent_of(key) {
                        Some(parent) => key = parent,
                        None => break,
                    }
                }
                key
            })
            .collect();
        let mut roots = roots;
        let mut seen = BTreeSet::new();
        let mut deadlines = BTreeMap::new();
        while let Some(instance_key) = roots.pop() {
            if !seen.insert(instance_key) {
                continue;
            }
            if let Some(children) = self.state.children_by_parent.get(&instance_key) {
                roots.extend(children.iter().copied());
            }
            roots.extend(cold.children_of(instance_key));
        }
        // Scan only live activations, never each instance's retained job
        // history (completed/canceled jobs stay in `jobs_by_instance` until
        // eviction) nor the engine-wide activation set when the cascade is
        // small: iterate whichever candidate side is smaller, so the cost is
        // bounded by min(reached instances' job lists, live activations) and
        // does not grow with unrelated activated jobs (#1856 review).
        let reached_jobs: usize = seen
            .iter()
            .filter_map(|k| self.state.jobs_by_instance.get(k))
            .map(|jobs| jobs.len())
            .sum();
        let candidates: Vec<Key> = if reached_jobs <= self.state.activated_jobs.len() {
            seen.iter()
                .filter_map(|k| self.state.jobs_by_instance.get(k))
                .flat_map(|jobs| jobs.iter().copied())
                .filter(|k| self.state.activated_jobs.contains(k))
                .collect()
        } else {
            self.state.activated_jobs.iter().copied().collect()
        };
        for job_key in candidates {
            if let Some(job) = self.state.jobs.get(&job_key) {
                if seen.contains(&job.instance_key)
                    && job.state == state::JobState::Activated
                    && !job.has_replicated_lock()
                {
                    if let Some(deadline) = job.deadline {
                        deadlines.insert(job_key, deadline);
                    }
                }
            }
        }
        deadlines
    }

    /// Soft activation leases this engine holds, with the activating worker
    /// for each — broadcast in the lease digest so a promoted leader restores
    /// the real attribution, not a sentinel (#963). Same set as
    /// [`Self::activated_leases`]; jobs without an attributable worker are
    /// omitted.
    pub fn activated_lease_workers(&self) -> Vec<(Key, String)> {
        self.activated_leases()
            .into_iter()
            .filter_map(|(key, _)| {
                self.state
                    .jobs
                    .get(&key)
                    .and_then(|j| j.attribution_worker())
                    .map(|w| (key, w))
            })
            .collect()
    }

    /// When each soft lease this engine holds was activated, broadcast in the
    /// lease digest so a promoted leader can still tell that activation from a
    /// later one (#4902, [`Self::activation_hold`]).
    pub fn activated_lease_instants(&self) -> Vec<(Key, u64)> {
        self.activated_leases()
            .into_iter()
            .filter_map(|(key, _)| Some((key, self.state.jobs.get(&key)?.activated_at?)))
            .collect()
    }

    /// Recovers a soft activation lease from a digest: if `job_key` is currently
    /// [`state::JobState::Created`], requires no durable activation, and `deadline` is still in the future, marks
    /// it [`state::JobState::Activated`] until `deadline` under the digest's
    /// `worker` (or a non-attributable sentinel when the digest has none), with
    /// the original `activated_at` when the digest has it.
    /// Returns `true` if a lease was set.
    ///
    /// This is a pure leader-local soft-state mutation — it emits and journals
    /// **nothing**, because the lease it restores was never replicated (that is
    /// the whole point of leader-local activation). A newly-promoted leader calls
    /// this for each lease in the last digest it received from the previous
    /// leader, so it holds redelivery of in-flight jobs until their original
    /// deadline (the normal leader-local `expire_jobs` tick then reclaims them)
    /// rather than redelivering the instant it takes over. Idempotent: a job that
    /// is already activated (e.g. re-leased by this leader) is left untouched.
    pub fn recover_lease(
        &mut self,
        job_key: Key,
        deadline: u64,
        worker: Option<&str>,
        activated_at: Option<u64>,
        now: u64,
    ) -> bool {
        if self.job_requires_durable_activation(job_key) {
            return false;
        }
        if let Some(job) = self.state.jobs.get_mut(&job_key) {
            if job.state == state::JobState::Created && job.lease_token.is_none() && deadline > now
            {
                job.state = state::JobState::Activated;
                // The digest's real worker when the previous leader sent one;
                // otherwise the sentinel, which `attribution_worker()` never
                // attributes (#963).
                job.worker = Some(
                    worker
                        .filter(|w| !w.is_empty())
                        .unwrap_or(LEASE_DIGEST_WORKER)
                        .to_string(),
                );
                job.deadline = Some(deadline);
                job.activated_at = activated_at;
                job.activated = true;
                self.state.activated_jobs.insert(job_key);
                return true;
            }
        }
        false
    }

    /// Whether `job_key` is still locked by exactly `activation`, and if so how
    /// that lock has to be ended (#4902). A lock that expired, was settled or
    /// was taken by a later activation is [`ActivationHold::Gone`].
    pub fn activation_hold(&self, job_key: Key, activation: &ActivationIdentity) -> ActivationHold {
        let held = self.state.jobs.get(&job_key).filter(|job| {
            job.state == state::JobState::Activated
                && job.activated_at == Some(activation.activated_at)
                && job.lease_token.as_deref().filter(|t| !t.is_empty())
                    == activation.lease_token.as_deref().filter(|t| !t.is_empty())
                // A lock restored from a digest without a worker has none to compare.
                && job
                    .attribution_worker()
                    .is_none_or(|worker| worker == activation.worker)
        });
        // The lock itself decides, not the model: a soft lock stays soft when its
        // job is migrated onto an element that requires durable activation.
        match held {
            None => ActivationHold::Gone,
            Some(job) if job.has_replicated_lock() => ActivationHold::Durable,
            Some(_) => ActivationHold::Soft,
        }
    }

    /// Ends the leader-local lock `activation` holds on `job_key` at `now`; the
    /// next expiry tick makes the job available. Returns whether it did.
    ///
    /// Like [`Self::recover_lease`] this only touches soft state and emits
    /// nothing: no replica but this one knows the lock. A durable lock is left
    /// alone, because it must be ended through the log.
    pub fn end_soft_activation(
        &mut self,
        job_key: Key,
        activation: &ActivationIdentity,
        now: u64,
    ) -> bool {
        if self.activation_hold(job_key, activation) != ActivationHold::Soft {
            return false;
        }
        let Some(job) = self.state.jobs.get_mut(&job_key) else {
            return false;
        };
        job.deadline = Some(job.deadline.map_or(now, |deadline| deadline.min(now)));
        true
    }

    /// Whether this job's element supports agent registration, using the same
    /// model eligibility check as CREATE. Hosts use this to keep agent activation
    /// context durable even when no lease token is requested.
    pub fn job_supports_agent_instance(&self, job_key: Key) -> bool {
        self.state.jobs.get(&job_key).is_some_and(|job| {
            self.agent_type_for_element(job.instance_key, &job.element_id, job.element_instance_key)
                .is_ok()
        })
    }

    /// The shared host routing, expiry and recovery boundary. An authoritative
    /// batch can include ordinary unleased jobs alongside agent jobs.
    pub fn job_requires_durable_activation(&self, job_key: Key) -> bool {
        self.state.jobs.get(&job_key).is_some_and(|job| {
            job.durable_activation
                || job.lease_token.is_some()
                || self.job_supports_agent_instance(job_key)
        })
    }

    /// Side-effect-free activation planning in priority-descending, key-ascending
    /// order. The host must serialize selection through replicated plan commit
    /// against every local activation; followers must apply the planned keys,
    /// never reselect from their potentially different soft-lock state.
    pub fn select_activatable_job_keys(
        &self,
        job_type: &str,
        max_jobs: usize,
        now: u64,
        with_lease: bool,
    ) -> Vec<Key> {
        let eligible = |key: &Key| {
            self.state.jobs.get(key).is_some_and(|job| {
                job.job_type == job_type
                    && super::job_activatable(job, now)
                    && (with_lease || job.lease_token.is_none())
                    // A suspended instance makes no progress: its jobs are
                    // not activatable until it is resumed (Camunda parity).
                    && !self.element_is_halted(job.instance_key, job.element_instance_key)
                    // Interrupted work under a deferred boundary (#3464).
                    && !self.job_frozen_by_deferred_boundary(job)
            })
        };
        // Ready set: already in activation order, so its first `max_jobs`
        // eligible entries are the only ones that can win.
        let mut candidates: Vec<(i64, Key)> = self
            .state
            .activatable_jobs
            .get(job_type)
            .into_iter()
            .flat_map(|set| set.iter().copied())
            .filter(|(_, key)| eligible(key))
            .take(max_jobs)
            .collect();
        // Deferred (`retryBackOff`, #933) jobs whose deadline has been reached
        // are activatable too. They stay in the deadline-ordered deferred index
        // (their durable `retry_backoff_until` is untouched until
        // `JobActivated` clears it, so live state never diverges from replay);
        // only the due prefix is walked, never the still-deferred tail.
        for &(until, key) in &self.state.deferred_jobs {
            if until > now {
                break;
            }
            if eligible(&key) {
                if let Some(job) = self.state.jobs.get(&key) {
                    candidates.push(crate::state::activation_order(job.priority, key));
                }
            }
        }
        candidates.sort_unstable();
        candidates.dedup();
        candidates
            .into_iter()
            .take(max_jobs)
            .map(|(_, key)| key)
            .collect()
    }

    /// Activates up to `max_jobs` activatable jobs of `job_type` for `worker`,
    /// locking each until `now + timeout`, and returns them — the **pull** worker
    /// API for embedded use (no polling, no network). `now` is a caller-supplied
    /// logical instant. Equivalent to applying a [`Command::ActivateJobs`] and
    /// reading back the activated jobs.
    pub fn activate_jobs(
        &mut self,
        job_type: impl Into<String>,
        worker: impl Into<String>,
        max_jobs: usize,
        timeout: u64,
        now: u64,
    ) -> Vec<ActivatedJob> {
        self.activate_jobs_with_fetch(job_type, worker, max_jobs, timeout, now, Vec::new())
    }

    /// Like [`Engine::activate_jobs`] but records the declared read-set
    /// (`fetchVariables`) on each resulting [`Event::JobActivated`] — the
    /// engine-native read provenance for reification. An empty `fetch_variables`
    /// is exactly [`Engine::activate_jobs`] (fetch-all / undeclared reads), and
    /// keeps the activation event byte-identical.
    pub fn activate_jobs_with_fetch(
        &mut self,
        job_type: impl Into<String>,
        worker: impl Into<String>,
        max_jobs: usize,
        timeout: u64,
        now: u64,
        fetch_variables: Vec<String>,
    ) -> Vec<ActivatedJob> {
        self.activate_jobs_with_options(
            job_type,
            worker,
            max_jobs,
            timeout,
            now,
            crate::JobActivationOptions {
                fetch_variables,
                with_lease: false,
            },
        )
    }

    /// Activate any job kind with explicit worker leasing options.
    #[allow(
        clippy::expect_used,
        reason = "ActivateJobs is an internal command that cannot fail"
    )]
    pub fn activate_jobs_with_options(
        &mut self,
        job_type: impl Into<String>,
        worker: impl Into<String>,
        max_jobs: usize,
        timeout: u64,
        now: u64,
        options: crate::JobActivationOptions,
    ) -> Vec<ActivatedJob> {
        let events = self
            .apply_command_at(
                Command::activate_jobs_with_options(
                    job_type, worker, max_jobs, timeout, now, options,
                ),
                now,
            )
            .expect("ActivateJobs never fails");
        events
            .iter()
            .filter_map(|e| match e {
                Event::JobActivated {
                    job_key,
                    worker,
                    deadline,
                    ..
                } => self
                    .job(*job_key)
                    .map(|job| self.project_activated_job(job, worker.clone(), *deadline)),
                _ => None,
            })
            .collect()
    }

    /// Projects an already-activated job into an [`ActivatedJob`] snapshot (job
    /// detail + a shared copy of its instance variables) WITHOUT mutating state.
    /// Returns `None` if the key is unknown. Used by the Raft write path, where
    /// activation is applied through the replicated log (so the lock replicates
    /// to followers) and the projection for the worker happens in a separate read
    /// on the leader. Mirrors the projection inside [`Engine::activate_jobs`].
    pub fn activated_job(&self, job_key: Key) -> Option<ActivatedJob> {
        self.job(job_key).map(|job| {
            self.project_activated_job(
                job,
                job.worker.clone().unwrap_or_default(),
                job.deadline.unwrap_or(0),
            )
        })
    }

    /// Builds the [`ActivatedJob`] worker snapshot for `job`, joining the
    /// immutable process-definition identity (`bpmnProcessId`,
    /// `processDefinitionKey`/`version`) and the owning instance's `tags` /
    /// `businessId`, plus the task's static `zeebe:taskHeaders` — the full Zeebe
    /// `ActivatedJob` contract. All of it is derived from state at projection
    /// time (no journaled fields), so the log stays byte-identical. Custom
    /// headers are surfaced only for ordinary BPMN-element jobs (execution- and
    /// task-listener jobs carry their own, unparsed headers in Zeebe, so nano
    /// leaves them empty rather than borrow the underlying element's).
    fn project_activated_job(
        &self,
        job: &state::Job,
        worker: String,
        deadline: u64,
    ) -> ActivatedJob {
        let instance = self.instance(job.instance_key);
        let bpmn_process_id = instance.map(|i| i.process_id.clone()).unwrap_or_default();
        let (tags, business_id) = instance
            .map(|i| (i.tags.clone(), i.business_id.clone()))
            .unwrap_or_default();
        let deployed = instance.and_then(|i| self.state.definition_for(i));
        let process_definition_key = deployed.map(|d| d.key).unwrap_or(0);
        let process_definition_version = deployed.map(|d| d.version).unwrap_or(0);
        let custom_headers = if matches!(job.kind, state::JobKind::BpmnElement) {
            match self
                .process_of_instance(job.instance_key)
                .and_then(|p| p.element(&job.element_id))
                .map(|e| &e.kind)
            {
                Some(ElementKind::ServiceTask {
                    custom_headers,
                    linked_resources,
                    ..
                }) => {
                    let mut headers = custom_headers.clone();
                    // Resolve each `zeebe:linkedResource` id to a concrete
                    // deployed resource key and deliver the resolved set to the
                    // worker in the `linkedResources` custom header (Zeebe
                    // parity). Resolution happens at activation, so a `latest`
                    // binding always reflects the newest deployed version at the
                    // moment the job is handed out. Unresolvable ids are omitted
                    // (the id has no deployed resource yet). The header is a
                    // reserved, engine-computed key: when at least one id
                    // resolves, the computed value deliberately wins over any
                    // author-supplied `linkedResources` header. If nothing
                    // resolves we insert nothing, so we neither emit a
                    // surprising empty `[]` nor clobber the author's value.
                    // The process definition's `deployment_key` anchors a
                    // `deployment` binding (#1193).
                    let deployment_key = deployed.map(|d| d.deployment_key).unwrap_or(0);
                    if let Some(resolved) =
                        self.resolve_linked_resources(linked_resources, deployment_key)
                    {
                        headers.insert(LINKED_RESOURCES_HEADER.to_string(), resolved);
                    }
                    headers
                }
                _ => std::collections::BTreeMap::new(),
            }
        } else {
            std::collections::BTreeMap::new()
        };
        ActivatedJob {
            key: job.key,
            job_type: job.job_type.clone(),
            instance_key: job.instance_key,
            element_instance_key: job.element_instance_key,
            element_id: job.element_id.clone(),
            bpmn_process_id,
            process_definition_key,
            process_definition_version,
            worker,
            deadline,
            activated_at: job.activated_at,
            lease_token: job.lease_token.clone(),
            retries: job.retries,
            priority: job.priority,
            custom_headers,
            tags,
            business_id,
            variables: self.variables_for_element(job.instance_key, job.element_instance_key),
            kind: job.kind,
        }
    }

    /// Resolves a service task's declared [`crate::model::LinkedResource`]s to the JSON value
    /// of the `linkedResources` custom header: an array of
    /// `{ resourceKey, resourceType, linkName }`, one per resolvable entry.
    ///
    /// Each entry's `resource_id` is looked up against the deployed generic
    /// resources, dispatched on its declared binding (#1193): `latest` binds the
    /// newest deployed version; `deployment` binds the version deployed
    /// alongside the process definition (the same `deployment_key` — `0` for a
    /// definition whose membership is unknown, which matches nothing); and
    /// `versionTag` binds the version carrying the declared tag, falling back to
    /// the latest when no version carries it (a worker-side link must not
    /// strand the job on a missing tag). An id whose binding resolves nothing
    /// is skipped (the resulting header simply omits it), mirroring a worker
    /// that finds no key for that link. JSON is written by
    /// hand to keep engine-core dependency-free and its output deterministic.
    ///
    /// Returns `None` when nothing resolves so the caller emits no header at all
    /// rather than a surprising empty `[]`.
    fn resolve_linked_resources(
        &self,
        linked: &[crate::model::LinkedResource],
        deployment_key: crate::state::Key,
    ) -> Option<String> {
        let mut json = String::from("[");
        let mut first = true;
        for link in linked {
            let resolved = match link.binding_type {
                crate::model::BindingType::Latest => self.state.resources.get(&link.resource_id),
                crate::model::BindingType::Deployment => self
                    .state
                    .resource_versions
                    .values()
                    .filter(|r| r.resource_id == link.resource_id)
                    .filter(|r| deployment_key != 0 && r.deployment_key == deployment_key)
                    .max_by_key(|r| r.version),
                crate::model::BindingType::VersionTag => {
                    let tag = link.version_tag.as_deref().unwrap_or_default();
                    self.state
                        .resource_versions
                        .values()
                        .filter(|r| r.resource_id == link.resource_id)
                        .filter(|r| !tag.is_empty() && r.version_tag.as_deref() == Some(tag))
                        .max_by_key(|r| r.version)
                        // A missing tag degrades to the latest version: the
                        // worker-facing link must not strand the job (unlike a
                        // user-task form, whose miss is an incident).
                        .or_else(|| self.state.resources.get(&link.resource_id))
                }
            };
            let Some(resource) = resolved else {
                continue;
            };
            if !first {
                json.push(',');
            }
            first = false;
            json.push_str("{\"resourceKey\":\"");
            {
                use core::fmt::Write as _;
                let _ = write!(json, "{}", resource.key);
            }
            json.push_str("\",\"resourceType\":");
            write_json_string(&mut json, &link.resource_type);
            json.push_str(",\"linkName\":");
            write_json_string(&mut json, &link.link_name);
            json.push('}');
        }
        if first {
            return None;
        }
        json.push(']');
        Some(json)
    }

    /// making it activatable again. Like [`Engine::trigger_timers`], the host
    /// drives this periodically; the engine never reads a clock. Returns the
    /// [`Event::JobLockExpired`] events produced (empty when nothing was due), so
    /// the host can wake job dispatch immediately rather than waiting for a tick.
    #[allow(
        clippy::expect_used,
        reason = "ExpireJobs is an internal command that cannot fail"
    )]
    pub fn expire_jobs(&mut self, now: u64) -> Vec<Event> {
        self.apply_command_at(Command::ExpireJobs { now }, now)
            .expect("ExpireJobs never fails")
    }

    /// Expire only durable activations, or only leader-local soft locks.
    #[allow(
        clippy::expect_used,
        reason = "ExpireJobsByDurability is an internal command that cannot fail"
    )]
    pub fn expire_jobs_by_durability(&mut self, now: u64, durable: bool) -> Vec<Event> {
        self.apply_command_at(Command::ExpireJobsByDurability { now, durable }, now)
            .expect("ExpireJobsByDurability never fails")
    }

    pub(super) fn expire_job_locks(
        &mut self,
        log: &mut Vec<Event>,
        now: u64,
        durable: Option<bool>,
    ) {
        let expired: Vec<(u64, Key)> = self
            .state
            .activated_jobs
            .iter()
            .filter_map(|key| {
                let job = self.state.jobs.get(key)?;
                let deadline = job.deadline.filter(|deadline| *deadline <= now)?;
                (job.state == state::JobState::Activated
                    && durable.is_none_or(|durable| {
                        // The lock, not the model: a replicated expiry of a
                        // soft lock would diverge the replicas.
                        durable == job.has_replicated_lock()
                    }))
                .then_some((deadline, job.key))
            })
            .collect();
        // #2578: at most the fan-out cap expire per tick, oldest deadline
        // first; the rest stays expired-but-locked for the next tick.
        for job_key in self.earliest_first_within_cap(expired) {
            let Some(instance_key) = self.state.jobs.get(&job_key).map(|j| j.instance_key) else {
                continue;
            };
            self.emit(
                log,
                Event::JobLockExpired {
                    job_key,
                    instance_key,
                },
            );
        }
    }

    /// Fires every armed timer whose due instant is at or before `now`, resuming
    /// the token parked on each. Like [`Engine::expire_jobs`], the host drives
    /// this periodically; the engine never reads a clock. Returns the events the
    /// tick produced (empty when nothing was due).
    #[allow(
        clippy::expect_used,
        reason = "TriggerTimers is an internal command that cannot fail"
    )]
    pub fn trigger_timers(&mut self, now: u64) -> Vec<Event> {
        self.apply_command_at(Command::TriggerTimers { now }, now)
            .expect("TriggerTimers never fails")
    }

    /// Holds the due timers of `instances` out of the NEXT `TriggerTimers`
    /// (they stay armed and fire on a later tick). For a host that cannot
    /// safely fire them yet, e.g. because part of the instance's call-activity
    /// tree is unreadable in off-heap storage (#2104): the impaired instance is
    /// skipped and retried while every other instance's timers still fire.
    /// Transient and per-tick: the next `TriggerTimers` consumes the set, and
    /// replaces any earlier unconsumed one.
    pub fn hold_timers_for_next_tick(&mut self, instances: BTreeSet<Key>) {
        self.timer_holds = instances;
    }

    /// Drops any unconsumed [`Self::hold_timers_for_next_tick`] set.
    pub fn clear_timer_holds(&mut self) {
        self.timer_holds.clear();
    }

    /// All armed and fired timers (fired ones are retained so they never
    /// re-fire). Filter by [`state::Timer::state`] for only-pending timers.
    pub fn timers(&self) -> Vec<&state::Timer> {
        self.state.timers.values().collect()
    }

    /// Publishes a message and correlates it to every open subscription whose
    /// name and correlation key match, merging the message `variables` into each
    /// correlated instance. Like [`Engine::trigger_timers`], the host drives
    /// this; the engine never reads a clock. Returns the events produced — the
    /// heading [`Event::MessagePublished`] (always) plus an
    /// [`Event::MessageCorrelated`] per correlated subscription. Mirrors applying
    /// a [`Command::CorrelateMessage`].
    #[allow(
        clippy::expect_used,
        reason = "CorrelateMessage is an internal command that cannot fail"
    )]
    pub fn correlate_message(
        &mut self,
        message_name: impl Into<String>,
        correlation_key: impl Into<String>,
        variables: BTreeMap<String, Value>,
        now: u64,
    ) -> Vec<Event> {
        self.apply_command_at(
            Command::correlate_message_with(message_name, correlation_key, variables),
            now,
        )
        .expect("CorrelateMessage never fails")
    }

    /// Broadcasts a signal, correlating it to **every** open subscription whose
    /// signal name matches (name-only correlation). The host drives this; the
    /// engine never reads a clock. Returns the events produced — the heading
    /// [`Event::SignalBroadcast`] (always) plus an [`Event::SignalCorrelated`]
    /// per correlated subscription. Mirrors applying a
    /// [`Command::BroadcastSignal`].
    #[allow(
        clippy::expect_used,
        reason = "BroadcastSignal is an internal command that cannot fail"
    )]
    pub fn broadcast_signal(
        &mut self,
        signal_name: impl Into<String>,
        variables: BTreeMap<String, Value>,
        now: u64,
    ) -> Vec<Event> {
        self.apply_command_at(
            Command::BroadcastSignal {
                signal_key: None,
                signal_name: signal_name.into(),
                variables,
            },
            now,
        )
        .expect("BroadcastSignal never fails")
    }

    /// All open and settled message subscriptions (correlated/cancelled ones are
    /// retained). Filter by [`state::MessageSubscription::state`] for only-open
    /// subscriptions.
    pub fn message_subscriptions(&self) -> Vec<&state::MessageSubscription> {
        self.state.message_subscriptions.values().collect()
    }

    /// Looks up a message subscription by key, whether open or settled.
    pub fn message_subscription(&self, key: Key) -> Option<&state::MessageSubscription> {
        self.state.message_subscriptions.get(&key)
    }

    /// All open and settled signal subscriptions (correlated/cancelled ones are
    /// retained). Filter by [`state::SignalSubscription::state`] for only-open
    /// subscriptions.
    pub fn signal_subscriptions(&self) -> Vec<&state::SignalSubscription> {
        self.state.signal_subscriptions.values().collect()
    }

    /// All open and settled conditional-event subscriptions (fired/cancelled ones
    /// are retained). Filter by [`state::ConditionalSubscription::state`] for
    /// only-open subscriptions.
    pub fn conditional_subscriptions(&self) -> Vec<&state::ConditionalSubscription> {
        self.state.conditional_subscriptions.values().collect()
    }

    /// Activates jobs of `job_type` and dispatches each to `handler` — the
    /// **callback** worker API for embedded use. Whatever variables the handler
    /// returns complete the job (by key); returning `None` leaves the job locked.
    /// Returns the number of jobs the handler completed. Runs entirely on the
    /// single-writer thread, so there is no concurrency to reason about.
    ///
    /// Completing one batch entry can still cancel a later one — a terminate end
    /// or a parallel multi-instance completion condition kills sibling tokens and
    /// cancels their jobs — so an activated entry is **not** guaranteed to remain
    /// completable. Each entry is re-validated before dispatch and its completion
    /// is handled (not asserted): a no-longer-active entry is skipped, never
    /// panicked on, and is not counted as completed.
    pub fn poll_jobs<F>(
        &mut self,
        job_type: impl Into<String>,
        worker: impl Into<String>,
        max_jobs: usize,
        timeout: u64,
        now: u64,
        mut handler: F,
    ) -> usize
    where
        F: FnMut(&ActivatedJob) -> Option<BTreeMap<String, Value>>,
    {
        let jobs = self.activate_jobs(job_type, worker, max_jobs, timeout, now);
        let mut completed = 0;
        for job in jobs {
            // A prior completion in this same batch may have cancelled this entry
            // (terminate end / MI completion condition), so re-check it is still
            // activated before dispatching the handler.
            if !self
                .job(job.key)
                .is_some_and(|j| j.state == state::JobState::Activated)
            {
                continue;
            }
            if let Some(variables) = handler(&job) {
                // Completion is runtime-fallible within a batch; skip (don't
                // count, don't panic) an entry that is no longer completable.
                if self
                    .apply_command(Command::complete_job_with(job.key, variables))
                    .is_ok()
                {
                    completed += 1;
                }
            }
        }
        completed
    }
}

impl Engine {
    /// The deadline stamped onto a job's terminal `JobCompleted`/`JobCanceled`
    /// event (#1440) — `Some` ONLY for a DURABLE (journaled) activation, one
    /// whose lock is replicated and therefore identical on every replica. A
    /// leader-local (soft) activation is unreplicated by design (ADR 0002): its
    /// deadline is replica-local, so a soft job records NO terminal deadline
    /// (`None`) — UNLESS the command terminating it carries the proposer's
    /// stamp ([`crate::JobAttribution::deadline`], #1494), which is replicated
    /// and therefore authoritative on every replica.
    ///
    /// The retained first-terminal record is checked BEFORE the live lease:
    /// `JobCompleted` clears `job.deadline` but leaves `job.lease_token`
    /// populated (the settlement fence, #1181), so a lease-first check would
    /// read the cleared lock and return `None` even when `terminal_end.deadline`
    /// holds the retained deadline. First-terminal-wins on every replica — a
    /// cascade re-cancel of an ALREADY-terminal job must restate the deadline
    /// its first terminal transition recorded, not `None`.
    ///
    /// The CURRENT live durable activation is checked BEFORE the proposer's
    /// stamp: the stamp is taken at proposal time, so a journaled
    /// `UpdateJobTimeout` landing between stamping and completion advances the
    /// replicated deadline past it — the terminal record must restate the
    /// deadline the job actually held at completion, not the proposal-time
    /// one. Durability, not the fencing token, is what makes the deadline
    /// authoritative: an `ActivateJobsByKey` plan with `with_lease: false`
    /// still journals its activation (`durable: true`, no token), so its
    /// deadline — and any journaled update to it — is identical on every
    /// replica.
    pub fn job_terminal_deadline(&self, job_key: Key) -> Option<u64> {
        let job = self.state.jobs.get(&job_key)?;
        if let Some(terminal_end) = job.terminal_end {
            // Already terminal: only the retained first-terminal record (itself
            // replicated) is authoritative — the live lock is cleared, and
            // first-terminal-wins over any stamp.
            return terminal_end.deadline;
        }
        if job.has_replicated_lock() {
            // A durable (journaled) activation: the lock is replicated, so its
            // CURRENT deadline is identical on every replica — including any
            // `UpdateJobTimeout` applied after the proposer stamped. The
            // fencing token is orthogonal (ADR 0005-810-job-lease): a durable
            // activation without one still journals its deadline.
            job.deadline
        } else {
            // The current command's proposer-stamped deadline (#1494, #1570):
            // carried on the replicated command (either via `JobAttribution` or
            // `ReplicatedCommand::terminal_deadlines`), so identical on every
            // replica even for a soft lock this replica never saw. An unstamped
            // soft (leader-local) activation has nothing replicated to restate.
            self.terminal_deadline_stamps.get(&job_key).copied()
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

/// What tells one activation of a job from another, with or without a lease
/// token: when it was granted. Unlike the lock's deadline, which `UpdateJob` can
/// move, that never changes while the lock lasts.
/// Two locks of one worker granted within the same millisecond look alike; ending
/// the later one instead costs a redelivery, never a lost job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActivationIdentity {
    pub worker: String,
    /// The leader's clock when it granted the lock (epoch ms).
    pub activated_at: u64,
    pub lease_token: Option<String>,
}

/// How an activation still holds its job (see [`Engine::activation_hold`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActivationHold {
    /// It does not: the lock ended, or a later activation has the job.
    Gone,
    /// By a lock only this engine knows; it must never be ended through the log.
    Soft,
    /// By a lock every replica applied; it must be ended through the log.
    Durable,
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
    /// When the lock was granted. Unlike `deadline` it never moves while the lock
    /// lasts, so it tells this activation from any other ([`ActivationIdentity`]).
    /// `None` when the lock had already ended at projection time.
    pub activated_at: Option<u64>,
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
pub(super) fn job_activatable(job: &state::Job, now: u64) -> bool {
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
