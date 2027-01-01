//! The propose batcher.

use nano_server_runtime::command_admission::{
    CommandAdmission, QueueClaim, admit_on_enqueue, await_or_cancel, deadline_passed,
    enqueue_deadline_under,
};
use nano_server_runtime::deepthi::{Admitted, Priority};

use super::*;

/// One queued command awaiting placement into a batched Raft entry, plus the
/// one-shot the batcher fulfils with that command's [`ReplicatedItem`] (or a
/// propose error) once the entry commits and applies.
pub(super) struct Submission {
    resp: tokio::sync::oneshot::Sender<Result<ReplicatedItem, ProposeError>>,
    /// When the submission entered its lane (#4020).
    queued: std::time::Instant,
    /// The queue deadline of a client's inbound command (#4020,
    /// `command_admission::enqueue_deadline`): past it, the batcher answers
    /// [`ProposeError::Overloaded`] instead of proposing it. `None` for
    /// engine-generated work, which is never shed.
    deadline: Option<std::time::Instant>,
    /// The leadership term the caller made its decision in, if the command is
    /// only valid in that term (#4902): the batcher refuses it in any other.
    term: Option<u64>,
    /// Holds the queued command and settles, exactly once, whether the batcher
    /// proposes it or its waiter withdraws (and frees) it at the deadline
    /// (#4043).
    claim: Arc<QueueClaim<ReplicatedCommand>>,
    /// The submission's slot on its lane, whose depth and observed wait the
    /// batcher keeps current for the admission gate.
    lane: Option<LaneReservation>,
}

/// Depth and observed queue wait of one propose-batcher lane, read by the
/// bounded command admission gate (#4020, `command_admission`).
#[derive(Default)]
pub(crate) struct LaneStats {
    pub(crate) depth: std::sync::atomic::AtomicUsize,
    pub(crate) last_wait_ms: AtomicU64,
}

/// One command's slot on a lane (#4020), released when dropped: on dequeue, or
/// when the submitting task gives up before the enqueue (#4043).
pub(super) struct LaneReservation(Arc<LaneStats>);

impl LaneReservation {
    /// Reserves a slot. A client command passes the admission gate, the depth
    /// check and the reservation being ONE compare-and-update, so concurrent
    /// submits cannot both pass at `max_depth - 1` (#4020 review). `None`:
    /// admission refused it. Engine-generated work always gets a slot.
    fn acquire(lane: &Arc<LaneStats>, admission: Option<CommandAdmission>) -> Option<Self> {
        let last_wait = lane.last_wait_ms.load(Ordering::Relaxed);
        lane.depth
            .try_update(Ordering::AcqRel, Ordering::Acquire, |d| {
                admission
                    .is_none_or(|policy| admit_on_enqueue(d, last_wait, policy))
                    .then(|| d.saturating_add(1))
            })
            .ok()
            .map(|_| Self(Arc::clone(lane)))
    }
}

impl Drop for LaneReservation {
    fn drop(&mut self) {
        let _ = self
            .0
            .depth
            .try_update(Ordering::AcqRel, Ordering::Acquire, |d| {
                Some(d.saturating_sub(1))
            });
    }
}

impl Submission {
    /// Pairs a queued command with the one-shot its caller awaits.
    #[cfg(test)]
    pub(crate) fn new(
        item: ReplicatedCommand,
        resp: tokio::sync::oneshot::Sender<Result<ReplicatedItem, ProposeError>>,
    ) -> Self {
        Self::with_admission(item, resp, std::time::Instant::now(), None, None)
    }

    /// A submission with explicit admission metadata (#4020).
    #[cfg(test)]
    pub(crate) fn with_admission(
        item: ReplicatedCommand,
        resp: tokio::sync::oneshot::Sender<Result<ReplicatedItem, ProposeError>>,
        queued: std::time::Instant,
        deadline: Option<std::time::Instant>,
        lane: Option<Arc<LaneStats>>,
    ) -> Self {
        Self {
            resp,
            queued,
            deadline,
            term: None,
            claim: Arc::new(QueueClaim::new(item)),
            lane: lane.map(LaneReservation),
        }
    }

    /// The claim the submission's waiter withdraws it through.
    #[cfg(test)]
    pub(crate) fn claim(&self) -> Arc<QueueClaim<ReplicatedCommand>> {
        Arc::clone(&self.claim)
    }

    /// Leaves its lane (#4020): keeps the lane's depth and observed wait
    /// current for the admission gate, and reports whether a client
    /// command outlived its queue deadline (it must then be shed, never
    /// proposed).
    pub(crate) fn dequeue_past_deadline(&mut self) -> bool {
        if let Some(lane) = self.lane.take() {
            lane.0
                .last_wait_ms
                .store(self.queued.elapsed().as_millis() as u64, Ordering::Relaxed);
        }
        deadline_passed(self.deadline, std::time::Instant::now())
    }

    /// The command's size for entry accounting ([`submission_bytes`]), or
    /// `None` once its waiter withdrew it.
    pub(crate) fn bytes(&self) -> Option<u64> {
        self.claim.peek(submission_bytes)
    }

    /// Whether the command must be alone in its entry ([`needs_own_entry`]);
    /// a withdrawn one takes no place in any.
    fn needs_own_entry(&self) -> bool {
        self.claim.peek(needs_own_entry).unwrap_or(false)
    }

    /// Rejects the submission to its caller, consuming it so a rejected
    /// command can never also be appended to a batch.
    pub(crate) fn reject(self, err: ProposeError) {
        let _ = self.resp.send(Err(err));
    }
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
pub(super) struct Batcher {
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
    gate_raft: crate::oraft::Raft,
    gate_transport: Arc<dyn RaftTransport>,
    /// Whether every submission is refused (#3590, #3772). It lives here, at
    /// the one boundary every proposer shares, so an internal proposer (the
    /// orphan drainer) cannot bypass it.
    held: Arc<tokio::sync::watch::Sender<bool>>,
}

/// The cluster-wide rolling-upgrade gate for a replicated capability envelope
/// (ADR 0066): every member of this group AND every cluster member advertises
/// `feature`. The single predicate the batcher stamps envelopes with and the
/// idle-activation tick asks through
/// [`RaftPartition::capability_gate_open`] (#1986), so the two never disagree.
pub(super) async fn cluster_capability_gate(
    raft: &crate::oraft::Raft,
    transport: &dyn RaftTransport,
    feature: &'static str,
) -> bool {
    all_members_support(raft, transport, feature).await && transport.cluster_supports(feature).await
}

/// The capability whose cluster-wide presence admits replicated sequence-flow
/// ids (#4128): `resource-deletion-drain-v1`, first advertised by v0.24.0, the
/// release that started writing the ids (#3369). Every release from v0.24.0
/// on writes them, so the gate is a capability those releases already
/// advertise, never a new one.
pub(crate) const SEQUENCE_FLOW_IDS_FEATURE: &str =
    nano_falcon_protocol::cluster_join::FEATURE_RESOURCE_DELETION_DRAIN;

/// The capabilities among [`LATCHABLE_FEATURES`] whose gate asks only this
/// group's members (the gate guards a record only this partition's replicas
/// journal); every other latchable gate is cluster-wide (ADR 0066).
const GROUP_SCOPED_LATCHABLE: [&str; 3] = [
    nano_falcon_protocol::cluster_join::FEATURE_TERMINAL_DEADLINES,
    nano_falcon_protocol::cluster_join::FEATURE_CANCEL_SUSPENDED_INSTANCE,
    nano_falcon_protocol::cluster_join::FEATURE_CALLER_ATTRIBUTION,
];

/// The live, per-entry verdict of a latchable capability's gate: what the
/// batcher asked before #4237, and still asks until the partition latches it.
pub(super) async fn live_latchable_gate(
    raft: &crate::oraft::Raft,
    transport: &dyn RaftTransport,
    feature: &'static str,
) -> bool {
    if GROUP_SCOPED_LATCHABLE.contains(&feature) {
        all_members_support(raft, transport, feature).await
    } else {
        cluster_capability_gate(raft, transport, feature).await
    }
}

/// Waits until this leader applied an entry of its own term (#4237
/// review), so the latch state read next reflects every activation an
/// earlier leader committed: a newly elected leader whose apply lags its
/// log would otherwise see the latch unset while a member is down, and
/// strip or downgrade its first batch irreversibly. Returns at once on a
/// non-leader (its proposal is refused) or once Raft shuts down.
///
/// Returns the leadership term the gates are gathered for: `Some(term)`
/// only when this node is leader of `term` and applied its entry.
async fn wait_for_current_term_applied(raft: &crate::oraft::Raft) -> Option<u64> {
    let mut rx = raft.metrics();
    loop {
        let (ready, term) = {
            let m = rx.borrow_and_update();
            let leader = m.state == openraft::ServerState::Leader;
            let ready = super::capability_activation::latch_state_current(
                leader,
                m.current_term,
                m.last_applied.map(|l| l.leader_id.term),
            );
            (ready, leader.then_some(m.current_term))
        };
        if ready {
            return term;
        }
        if rx.changed().await.is_err() {
            return None;
        }
    }
}

/// Whether gates gathered for `gathered_term` may still gate a proposal
/// from this node now (#4237 review): see
/// [`super::capability_activation::gates_bound_to_term`].
pub(super) fn latchable_gates_bound(raft: &crate::oraft::Raft, gathered_term: Option<u64>) -> bool {
    let m = raft.metrics().borrow_watched().clone();
    super::capability_activation::gates_bound_to_term(
        gathered_term,
        m.state == openraft::ServerState::Leader,
        m.current_term,
    )
}

/// Refuses, retryably, a batch whose gates are no longer bound to this node's
/// leadership term ([`latchable_gates_bound`]).
fn refuse_unbound(subs: Vec<Submission>) {
    for s in subs {
        s.reject(ProposeError::Leader);
    }
}

/// Refuses, retryably, every submission fenced to another leadership term than
/// `term`, the one the batch's gates were gathered for (#4902). The rest is
/// proposed only while still bound to `term` ([`LatchableGates::bound`]), so
/// this one check fences a submission up to the write.
fn refuse_other_terms(subs: Vec<Submission>, term: Option<u64>) -> Vec<Submission> {
    let mut kept = Vec::with_capacity(subs.len());
    for s in subs {
        if s.term.is_some() && s.term != term {
            s.reject(ProposeError::Leader);
        } else {
            kept.push(s);
        }
    }
    kept
}

/// Whether any still pending command of the batch satisfies `test`.
fn any_command(subs: &[Submission], test: impl Fn(&ReplicatedCommand) -> bool) -> bool {
    subs.iter().any(|s| s.claim.peek(&test).unwrap_or(false))
}

/// Applies one gate's decision to every still pending command of the batch.
///
/// In place: until [`claim_for_proposal`] the claims hold the ONLY copy of each
/// command, so a deadline that passes while a gate is stalled frees the command
/// before its caller releases the byte accounting (#4043). Never keep a copy
/// across a gate's `await`.
fn stamp_commands(subs: &[Submission], stamp: impl Fn(&mut ReplicatedCommand)) {
    for s in subs {
        let _ = s.claim.update(&stamp);
    }
}

/// The final proposal boundary (#4043): takes every command out of its claim
/// for the entry about to be written. A client command that outlived its queue
/// deadline while the batch was being gated, or that its waiter already
/// withdrew, is answered [`ProposeError::Overloaded`] and left out. The returned
/// commands and submissions are paired by index.
pub(super) fn claim_for_proposal(
    subs: Vec<Submission>,
) -> (Vec<ReplicatedCommand>, Vec<Submission>) {
    let now = std::time::Instant::now();
    let mut items = Vec::with_capacity(subs.len());
    let mut claimed = Vec::with_capacity(subs.len());
    for s in subs {
        match s.claim.try_start_before(s.deadline, now) {
            Some(item) => {
                items.push(item);
                claimed.push(s);
            }
            None => s.reject(ProposeError::Overloaded),
        }
    }
    (items, claimed)
}

/// One batch's verdict for every [`LATCHABLE_FEATURES`] gate (#4237): open
/// when the partition durably activated the capability (from this replica's
/// APPLIED engine state, which every replica holds), else the live gate.
/// `due` lists the capabilities the batch must activate.
pub(super) struct LatchableGates {
    open: [bool; LATCHABLE_FEATURES.len()],
    due: Vec<&'static str>,
    /// Whether this partition has staged a signal output (#4052): one-way, in
    /// the applied state, and refused by members that cannot decode it.
    signal_output_staging_latched: bool,
    /// The leadership term the verdicts were gathered for (`None`: not
    /// leader at gather time); a proposal is refused unless still bound.
    term: Option<u64>,
}

impl LatchableGates {
    /// Gathers the verdicts: the impure collector around
    /// [`due_activations`], the pure decision kernel.
    pub(super) async fn gather(
        raft: &crate::oraft::Raft,
        transport: &dyn RaftTransport,
        engine: &DeepthiHandle,
    ) -> Self {
        let term = wait_for_current_term_applied(raft).await;
        let (latched, signal_output_staging_latched) = engine
            .with(|journal| {
                (
                    LATCHABLE_FEATURES.map(|f| journal.capability_activated(f)),
                    journal.engine().signal_output_staging_required(),
                )
            })
            .await;
        let mut live = [false; LATCHABLE_FEATURES.len()];
        for (i, feature) in LATCHABLE_FEATURES.iter().enumerate() {
            if !latched[i] {
                live[i] = live_latchable_gate(raft, transport, feature).await;
            }
        }
        // A dependent opens only alongside its prerequisite in this same
        // verdict (latched or live), so v2 never activates without v1.
        let mut either = [false; LATCHABLE_FEATURES.len()];
        for i in 0..either.len() {
            either[i] = latched[i] || live[i];
        }
        super::capability_activation::close_unmet_dependencies(
            &mut either,
            &super::capability_activation::latchable_requirements(),
        );
        for i in 0..live.len() {
            live[i] = live[i] && either[i];
        }
        let latch_gate = live.iter().any(|open| *open)
            && cluster_capability_gate(raft, transport, FEATURE_CAPABILITY_ACTIVATION_LATCH).await;
        let due = due_activations(latch_gate, &latched, &live)
            .into_iter()
            .filter_map(|i| LATCHABLE_FEATURES.get(i).copied())
            .collect();
        let mut open = [false; LATCHABLE_FEATURES.len()];
        for i in 0..open.len() {
            open[i] = latched[i] || live[i];
        }
        Self {
            open,
            due,
            signal_output_staging_latched,
            term,
        }
    }

    /// Whether these verdicts may still gate a proposal from this node.
    pub(super) fn bound(&self, raft: &crate::oraft::Raft) -> bool {
        latchable_gates_bound(raft, self.term)
    }

    /// Whether `feature`'s gate is open for this batch. A feature outside
    /// the table is never open here (its gate is asked live elsewhere).
    pub(super) fn open(&self, feature: &str) -> bool {
        LATCHABLE_FEATURES
            .iter()
            .position(|f| *f == feature)
            .is_some_and(|i| self.open[i])
    }

    /// Whether this batch must activate any capability.
    pub(super) fn activation_due(&self) -> bool {
        !self.due.is_empty()
    }

    /// Names the due capabilities in the first item that can carry them.
    pub(super) fn activate_in(&self, items: &mut [ReplicatedCommand]) {
        if self.due.is_empty() {
            return;
        }
        for item in items {
            if item.activate_capabilities(&self.due) {
                return;
            }
        }
    }
}

/// The disk-pressure start-admission shed decision (#2277): this leader's own
/// disk is degraded and every member honours the stamp. The single predicate
/// for both the batcher stamp and the tick's held-start-timer gate.
pub(super) async fn start_admission_shed_gate(
    raft: &crate::oraft::Raft,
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

/// How long the caller gate waits for this leader to apply everything
/// committed and read the policy before it refuses an attributed command
/// (#3519 review).
const CALLER_GATE_APPLY_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

/// Whether the enforcement policy is in force on this partition, read after
/// this leader confirmed leadership and applied everything committed
/// (`ensure_linearizable`), so a committed but unapplied policy entry is
/// seen. `None` when that cannot be established (#3519 review).
pub(super) async fn applied_policy_in_force(
    read_index: &super::read_index::ReadIndexGate,
    engine: &DeepthiHandle,
) -> Option<bool> {
    // The whole read is bounded, barrier AND mailbox read, and uses the
    // fallible actor API: a stalled actor times out and a dead one answers
    // `None`, so the batcher refuses the attributed commands instead of
    // waiting forever or panicking (#3519 review).
    tokio::time::timeout(CALLER_GATE_APPLY_WAIT, async {
        read_index.ensure_linearizable().await.ok()?;
        engine
            .try_with(|journal| !journal.engine().state().identity.enforcement.is_off())
            .await
    })
    .await
    .ok()
    .flatten()
}

/// Whether every member of `raft`'s current membership — itself included
/// (#2585) — is known (via `transport`) to support `feature` (#1664).
/// Unknown counts as unsupported.
pub(super) async fn all_members_support(
    raft: &crate::oraft::Raft,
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
pub(super) async fn checked_members_support(
    raft: &crate::oraft::Raft,
    transport: &dyn RaftTransport,
    feature: &'static str,
) -> (bool, BTreeSet<NodeId>) {
    let (me, members): (NodeId, Vec<NodeId>) = {
        let m = raft.metrics();
        let m = m.borrow_watched();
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
pub(super) fn next_cutover_latch(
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
pub(super) fn rearm_on_membership_change(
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
    /// The Raft handle and transport the capability gates read — the exact
    /// pair the batcher stamps entries with, so a caller's gate check can
    /// never disagree with the batcher's.
    pub(crate) fn gate(&self) -> (&crate::oraft::Raft, &dyn RaftTransport) {
        (&self.gate_raft, self.gate_transport.as_ref())
    }

    pub(super) fn spawn(
        raft: crate::oraft::Raft,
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
        let held = Arc::new(tokio::sync::watch::Sender::new(false));
        let batch_held = held.clone();
        // #3597 review: the policy stamp is derived from the replicated fence
        // state, read from this replica's engine.
        let fence_engine = engine.clone();
        // Its own cap, so a burst of reads never refuses a command (#4706).
        let read_index = super::read_index::ReadIndexGate::new(raft.clone());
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
            let my_id = metrics.borrow_watched().id;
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
                let solo = first.needs_own_entry();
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
                        Ok(s) if s.needs_own_entry() => {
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
                        Ok(s) if s.needs_own_entry() => {
                            carried = Some(s);
                            open = false;
                        }
                        Ok(s) => {
                            batch_bytes += admit_submission(s, command_limit, &mut subs);
                        }
                        Err(_) => break,
                    }
                }
                // #4237: the latchable gates, open for good once the
                // partition activated the capability, so a member that
                // restarts or is down no longer switches it back off.
                let latchable =
                    LatchableGates::gather(&raft, transport.as_ref(), &fence_engine).await;
                let mut subs = refuse_other_terms(subs, latchable.term);
                if subs.is_empty() {
                    continue;
                }
                // Rolling-upgrade gate for envelope deadline stamps (#1856
                // review): a member that does not advertise the capability
                // would ignore them and diverge, so strip until every member
                // does (the pre-#1570 behaviour: `deadline: None` everywhere).
                if any_command(&subs, |i| !i.terminal_deadlines.is_empty())
                    && !latchable
                        .open(nano_falcon_protocol::cluster_join::FEATURE_TERMINAL_DEADLINES)
                {
                    stamp_commands(&subs, ReplicatedCommand::strip_terminal_deadlines);
                }
                // Rolling-upgrade gate for cancelling a SUSPENDED root (#1863):
                // an older member rejects it, so keep the old behaviour on
                // every replica until every member advertises the capability.
                if any_command(&subs, ReplicatedCommand::terminates_suspended)
                    && !latchable
                        .open(nano_falcon_protocol::cluster_join::FEATURE_CANCEL_SUSPENDED_INSTANCE)
                {
                    stamp_commands(&subs, ReplicatedCommand::strip_terminate_suspended);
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
                    stamp_commands(&subs, ReplicatedCommand::enable_remote_buffered_delivery);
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
                    stamp_commands(&subs, ReplicatedCommand::enable_event_gateway_runtime);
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
                    stamp_commands(
                        &subs,
                        ReplicatedCommand::enable_boundary_canceling_listeners,
                    );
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
                    stamp_commands(&subs, ReplicatedCommand::enable_subscription_process_id);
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
                    stamp_commands(&subs, ReplicatedCommand::enable_message_correlation_ack_v2);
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
                    stamp_commands(&subs, ReplicatedCommand::enable_start_dispatch_ack);
                }
                // Rolling-upgrade boundary of the #2390 input bounds: an
                // entry is applied under them only once every member, of this
                // group and of the cluster, enforces them too. Until then
                // every replica applies the previous release's limits.
                if latchable.open(nano_falcon_protocol::cluster_join::FEATURE_STORED_VALUE_BOUNDS) {
                    stamp_commands(&subs, ReplicatedCommand::enable_stored_value_bounds);
                }
                // Rolling-upgrade boundary of the #2608 shared DMN evaluation
                // budget: v0.18.0 already applies `stored_value_bounds`
                // entries, so the new limits need their own cluster-wide
                // decision. Until every member advertises v2, every replica
                // evaluates with the v1 semantics.
                if latchable
                    .open(nano_falcon_protocol::cluster_join::FEATURE_STORED_VALUE_BOUNDS_V2)
                {
                    stamp_commands(&subs, ReplicatedCommand::enable_stored_value_bounds_v2);
                }
                // #4237 audit: not latched. A false close (a member down) runs
                // the entry unbounded, as the previous release did; no data or
                // request outcome changes, only the resource bound.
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
                    stamp_commands(&subs, ReplicatedCommand::enable_fanout_bounds);
                }
                // Rolling-upgrade boundary of the #632 ad-hoc tool-boundary
                // semantics (`CLUSTER_VERSION` 8): an entry runs the new
                // routing only once every member runs it too. Until then
                // every replica applies the previous release's routing.
                if latchable.open(nano_falcon_protocol::cluster_join::FEATURE_ADHOC_TOOL_BOUNDARIES)
                {
                    stamp_commands(&subs, ReplicatedCommand::enable_adhoc_tool_boundaries);
                }
                // #4237 audit: a false close delivers count-capped chunks only
                // (and, below, the recipient output whole); the delivered
                // result is the same. Not so once an output is staged: an
                // unbounded chunk would deliver its recipient whole and orphan
                // the staging, which halts the instance for good. So the
                // staging latch keeps the bound on. Every member that decodes
                // a staged record (`CLUSTER_VERSION` 21) splits by bytes.
                // Rolling-upgrade boundary of the #2584 fan-out emitted-bytes
                // bound (`CLUSTER_VERSION` 9): a broadcast is split by bytes
                // only once every member splits it too. Until then every
                // replica delivers it in count-capped chunks only.
                if latchable.signal_output_staging_latched
                    || cluster_capability_gate(
                        &raft,
                        transport.as_ref(),
                        nano_falcon_protocol::cluster_join::FEATURE_FANOUT_BYTE_BOUNDS,
                    )
                    .await
                {
                    stamp_commands(&subs, ReplicatedCommand::enable_fanout_byte_bounds);
                    // Rolling-upgrade boundary of the #3611 staged signal
                    // recipient output (`CLUSTER_VERSION` 21, #4052): a
                    // broadcast journals `SignalOutputStaged` records only
                    // once every member decodes them. Until then every
                    // replica delivers the recipient whole.
                    if cluster_capability_gate(
                        &raft,
                        transport.as_ref(),
                        nano_falcon_protocol::cluster_join::FEATURE_SIGNAL_OUTPUT_STAGING,
                    )
                    .await
                    {
                        stamp_commands(&subs, ReplicatedCommand::enable_signal_output_staging);
                    }
                }
                // Rolling-upgrade boundary of the #2906 ad-hoc script-tool
                // semantics (`CLUSTER_VERSION` 11): an entry routes a tool's
                // job result into the tool's scope, and may deploy a
                // script-task tool, only once every member does too. Until
                // then every replica applies the previous release's routing
                // and an entry carrying a script tool is refused pre-log.
                if latchable.open(nano_falcon_protocol::cluster_join::FEATURE_ADHOC_SCRIPT_TOOLS) {
                    stamp_commands(&subs, ReplicatedCommand::enable_adhoc_script_tools);
                }
                // Rolling-upgrade boundary of the #3080 reused-definition
                // record (`CLUSTER_VERSION` 13): an identical redeployment
                // names the definition it reused only once every member does
                // too. Until then every replica journals the previous
                // release's `DeploymentCreated`, so the digest chains agree.
                if latchable
                    .open(nano_falcon_protocol::cluster_join::FEATURE_DEPLOYMENT_REUSED_DEFINITION)
                {
                    stamp_commands(
                        &subs,
                        ReplicatedCommand::enable_deployment_reused_definition,
                    );
                }
                // Rolling-upgrade boundary of the #4222 ad-hoc container
                // output mappings (`CLUSTER_VERSION` 22): a completing ad-hoc
                // sub-process applies its own `zeebe:output` mappings only
                // once every member does too. Until then every replica
                // completes it as the previous release did.
                if cluster_capability_gate(
                    &raft,
                    transport.as_ref(),
                    nano_falcon_protocol::cluster_join::FEATURE_ADHOC_CONTAINER_OUTPUTS,
                )
                .await
                {
                    stamp_commands(&subs, ReplicatedCommand::enable_adhoc_container_outputs);
                }
                // Rolling-upgrade boundary of the #3606 ordered configuration
                // distribution (#3733, `CLUSTER_VERSION` 19): a
                // cluster-variable / global-listener write is revisioned (and
                // a copy ordered) only once every member does too. Until then
                // every replica journals the previous release's records, so
                // an older follower's digest chain agrees.
                if any_command(&subs, |item| item.command.is_config_lifecycle())
                    && latchable
                        .open(nano_falcon_protocol::cluster_join::FEATURE_CONFIG_DISTRIBUTION)
                {
                    stamp_commands(&subs, ReplicatedCommand::enable_config_distribution);
                }
                // #4237 audit: not latched. A false close tears down inline (and,
                // below, announces at once); the outcome is the same.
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
                    stamp_commands(
                        &subs,
                        ReplicatedCommand::enable_fanout_teardown_continuations,
                    );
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
                        stamp_commands(&subs, ReplicatedCommand::enable_scope_teardown_stages);
                    }
                }
                // #3278: an assignment journals its `assigned_at` only once
                // every member of this group and of the cluster journals it
                // too. An older replica would omit it, so its entry digest
                // chain would diverge and fail-stop it; until then every
                // replica journals the legacy timestamp-free assignment.
                if latchable.open(nano_falcon_protocol::cluster_join::FEATURE_USAGE_METRICS) {
                    stamp_commands(&subs, ReplicatedCommand::enable_usage_assigned_at);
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
                if any_command(&subs, |item| item.command.carries_enforcement_policy())
                    && fence_engine
                        .with(|journal| journal.engine().enforcement_policy_fenced())
                        .await
                {
                    stamp_commands(&subs, ReplicatedCommand::enable_enforcement_policy_fenced);
                }
                // #2700: a caller is replicated only once every member of
                // this group journals its `CallerAttributed` lead record. An
                // older replica would ignore it and journal none, so its
                // entry digest chain would diverge and fail-stop it; until
                // then every replica journals the command unattributed.
                //
                // #3519 review: never strip under an in-force enforcement
                // policy (the engine would then skip the check the gateway
                // left to it). The policy is read after this leader applied
                // everything committed, so a committed but not yet applied
                // policy entry counts; when that cannot be established the
                // attributed commands are refused (retryable), not stripped.
                if any_command(&subs, |item| item.caller.is_some())
                    && !latchable
                        .open(nano_falcon_protocol::cluster_join::FEATURE_CALLER_ATTRIBUTION)
                {
                    let policy = applied_policy_in_force(&read_index, &fence_engine).await;
                    match super::caller_gate::caller_decision(true, false, policy) {
                        super::caller_gate::CallerDecision::Strip => {
                            stamp_commands(&subs, ReplicatedCommand::strip_caller);
                        }
                        super::caller_gate::CallerDecision::Keep => {}
                        super::caller_gate::CallerDecision::Refuse => {
                            let mut kept = Vec::with_capacity(subs.len());
                            for s in subs {
                                if s.claim.peek(|i| i.caller.is_some()).unwrap_or(false) {
                                    s.reject(ProposeError::Leader);
                                } else {
                                    kept.push(s);
                                }
                            }
                            subs = kept;
                        }
                    }
                }
                // #4128: a deployment replicates its sequence-flow ids
                // (#3241) only while every member of this group and of the
                // cluster is v0.24.0 or later. An older replica drops the
                // unknown `flow_id` on decode, so its journal (and entry
                // digest) would diverge; until then the leader strips them
                // and every replica deploys the definition without them.
                // Gated on a capability v0.24.0 already advertises, NOT a new
                // one: v0.24.0 to v0.27.0 write the ids unconditionally and
                // must keep matching. The entry carries the decision, so it is
                // the same on every replica and on replay, and an older
                // leader's entry needs no flag.
                if !latchable.open(SEQUENCE_FLOW_IDS_FEATURE) {
                    stamp_commands(&subs, ReplicatedCommand::strip_sequence_flow_ids);
                }
                // #4237 audit: not latched. A false close admits starts under disk
                // pressure, as the previous release did; an operational guard only.
                // #2277: the disk-pressure start admission, decided HERE —
                // once, before the log — from this leader's own disk, and
                // applied as written on every replica. Only while every
                // member honours the stamp; an older peer would ignore it.
                if any_command(&subs, |item| {
                    nanobpmn_engine_core::Engine::command_may_start_instances(&item.command)
                }) && start_admission_shed_gate(&raft, transport.as_ref()).await
                {
                    stamp_commands(&subs, ReplicatedCommand::shed_engine_starts);
                }
                // #4295: a pre-log rejection is permanent for its caller, so it
                // needs current verdicts as much as a proposal does.
                if !latchable.bound(&raft) {
                    refuse_unbound(subs);
                    continue;
                }
                // Refuse a too-deep payload BEFORE it reaches the log (#2390
                // review): its tagged Raft encoding nests deeper than the
                // decoder's recursion limit, so once persisted it would wedge
                // replication and log recovery before the engine's apply-time
                // guard ever ran. Pre-log, so no replica sees the entry.
                let mut kept = Vec::with_capacity(subs.len());
                for s in subs {
                    match s.claim.peek(pre_log_rejection).flatten() {
                        Some(rejected) => {
                            let _ = s.resp.send(Ok(rejected));
                        }
                        None => kept.push(s),
                    }
                }
                let subs = kept;
                if subs.is_empty() {
                    continue;
                }
                // #4237 audit: not latched. A false close pauses the divergence
                // comparison (and re-arms the cutover); no user-visible effect.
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
                let is_leader =
                    super::live_leader::named_leader(&metrics.borrow_and_update()) == Some(my_id);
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
                // #4237 review: the latchable verdicts are only valid for
                // the leadership term they were gathered in. A node promoted
                // (or re-elected) since may hold a stale latch view, so
                // refuse the batch retryably rather than propose it.
                // Asked again here: the digest gates above await peers.
                if !latchable.bound(&raft) {
                    refuse_unbound(subs);
                    continue;
                }
                // A hold taken after these submissions were queued still
                // refuses them (#4312).
                if *batch_held.borrow() {
                    for s in subs {
                        let _ = s.resp.send(Err(ProposeError::Leader));
                    }
                    continue;
                }
                // #4043: the gates above await peers and the engine, so a
                // command may have expired since it was dequeued. Nothing
                // awaits between this claim and the write.
                let (mut items, subs) = claim_for_proposal(subs);
                let n = items.len();
                if n == 0 {
                    continue;
                }
                // #4237: activate, through the log, every latchable
                // capability whose live gate is open and which the partition
                // has not latched yet (only once every member also runs the
                // latch). Every replica journals the latch on applying this
                // entry, so later entries keep the capability on whatever a
                // member's reachability. After the claim, so the activation is
                // never carried by a command that is then shed.
                latchable.activate_in(&mut items);
                let batch = ReplicatedBatch::new(items)
                    .with_digest(claim)
                    .with_digest_cutover(cutover);
                let mut written = raft.client_write(batch.clone()).await;
                let mut lease_retries = 0;
                while lease_retries < LEASE_RETRY_LIMIT
                    && written.as_ref().is_err_and(is_lease_expired)
                {
                    lease_retries += 1;
                    tokio::time::sleep(std::time::Duration::from_millis(LEASE_RETRY_STEP_MS)).await;
                    written = raft.client_write(batch.clone()).await;
                }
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
                        let discarded = is_discarded(&e);
                        let err = ProposeError::from_client_write(e);
                        let refuse = |subs: Vec<Submission>, err: ProposeError| {
                            for s in subs {
                                let _ = s.resp.send(Err(err.clone()));
                            }
                        };
                        if discarded {
                            // Off the serial loop: it may wait for a commit.
                            let raft = raft.clone();
                            tokio::spawn(async move {
                                refuse(subs, discarded_write::settle(raft, batch, err).await);
                            });
                        } else {
                            refuse(subs, err);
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
            held,
        }
    }

    /// Holds (or releases) every submission.
    pub(super) fn set_held(&self, held: bool) {
        self.held.send_replace(held);
    }

    /// Whether submissions are currently refused.
    pub(super) fn held(&self) -> bool {
        *self.held.borrow()
    }

    /// Resolves once submissions are not held.
    pub(super) async fn released(&self) {
        // Errs only when the sender is gone, and `self` owns it.
        let _ = self.held.subscribe().wait_for(|held| !*held).await;
    }

    /// Commands holding a slot on either lane (#4020).
    #[cfg(test)]
    pub(super) fn queued(&self) -> usize {
        self.hi_lane.depth.load(Ordering::Relaxed) + self.lo_lane.depth.load(Ordering::Relaxed)
    }

    /// The single submission boundary of the partition: every proposal,
    /// public or internal, enters the log through it, so the proposal hold is
    /// enforced here ([`ProposeError::Leader`], retryable). So is a `term`: the
    /// command is refused the same way unless proposed in that leadership term.
    pub(super) async fn submit(
        &self,
        command: Command,
        now: u64,
        operation_reference: Option<i64>,
        caller: Option<nanobpmn_engine_core::CallerClaims>,
        term: Option<u64>,
    ) -> Result<ReplicatedItem, ProposeError> {
        // Checked before stamping, so a held member refuses a cascading
        // command without awaiting the engine actor (a stalled or dead actor
        // must not delay or replace the retryable refusal).
        if self.held() {
            return Err(ProposeError::Leader);
        }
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
        // the client may retry), and carries a queue deadline past which it is
        // shed. Engine-generated work has no deadline. Admission is gated on
        // the client-work marker: a zero wait budget disables shedding, not
        // the hard depth cap.
        //
        // #4043: both start BEFORE stamping, which waits on the engine actor,
        // so one budget covers the stamp, the lane and the batch's gates.
        let queued = std::time::Instant::now();
        let policy = CommandAdmission::get();
        let deadline = enqueue_deadline_under(policy, queued);
        let client = nano_server_storage::caller_scope::is_client_command();
        let Some(reservation) = LaneReservation::acquire(lane, client.then_some(policy)) else {
            return Err(ProposeError::Overloaded);
        };
        let (command, terminal_deadlines) =
            stamp_for_proposal(&self.engine, command, policy, deadline).await?;
        // Re-checked after the last await before the enqueue, so a hold taken
        // while the command was being stamped still refuses it.
        if self.held() {
            return Err(ProposeError::Leader);
        }
        let (resp, rx) = tokio::sync::oneshot::channel();
        let claim = Arc::new(QueueClaim::new(ReplicatedCommand {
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
            // Decided by the batcher at proposal time (#4052).
            signal_output_staging: false,
            // Decided by the batcher at proposal time (#4222).
            adhoc_container_outputs: false,
            activate_capabilities: Vec::new(),
            // Decided by the batcher at proposal time (#3597).
            enforcement_policy_fenced: false,
            budget_semantics: BUDGET_SEMANTICS_CURRENT,
        }));
        tx.send(Submission {
            queued,
            deadline,
            term,
            claim: Arc::clone(&claim),
            lane: Some(reservation),
            resp,
        })
        .map_err(|_| ProposeError::Other("raft propose batcher stopped".to_string()))?;
        // #4043: answered at the deadline while still unproposed, even when
        // the batcher is stuck in an earlier `client_write`. Once claimed for
        // an entry the outcome is the write's, however late.
        await_or_cancel(deadline, &claim, rx)
            .await
            .ok_or(ProposeError::Overloaded)?
            .map_err(|_| {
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
pub(super) fn config_distribution_semantics(command: &Command, marked: bool) -> bool {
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
pub(super) fn pre_log_rejection(item: &ReplicatedCommand) -> Option<ReplicatedItem> {
    if !item.config_distribution && item.command.is_authoritative_config_write() {
        // #3733: unmarked, the write would commit without a revision or a
        // pending distribution, so nothing would ever fan it out to the other
        // partitions. Refuse it retryably until the cluster runs the ordered
        // semantics.
        return Some(ReplicatedItem {
            events: Arc::default(),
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
            job_error: None,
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
pub(super) fn adhoc_script_tool_process_id(command: &Command) -> String {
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
///
/// The engine read is bounded by the command's queue `deadline` (#4043): past
/// it the command is refused [`ProposeError::Overloaded`]. The read changes
/// nothing, so it is abandoned even if it already started. A dead engine is the
/// retryable [`ProposeError::Leader`].
pub(super) async fn stamp_for_proposal(
    engine: &DeepthiHandle,
    command: Command,
    policy: CommandAdmission,
    deadline: Option<std::time::Instant>,
) -> Result<
    (
        Command,
        std::collections::BTreeMap<nanobpmn_engine_core::Key, u64>,
    ),
    ProposeError,
> {
    if !nanobpmn_engine_core::Engine::command_may_cascade_soft_jobs(&command) {
        return Ok((command, std::collections::BTreeMap::new()));
    }
    let read = engine.try_with_admitted_by(Priority::High, policy, deadline, move |journal| {
        let mut command = command;
        journal.engine().stamp_terminal_attribution(&mut command);
        let deadlines = journal.resolve_cascade_terminal_deadlines(&command);
        (command, deadlines)
    });
    let stamped = match deadline {
        Some(deadline) => tokio::time::timeout_at(deadline.into(), read)
            .await
            .unwrap_or(Admitted::Overloaded),
        None => read.await,
    };
    match stamped {
        Admitted::Ran(stamped) => Ok(stamped),
        Admitted::Overloaded => Err(ProposeError::Overloaded),
        // The stamp only reads, so even a started one applied nothing.
        Admitted::Dead | Admitted::DiedRunning => Err(ProposeError::Leader),
    }
}
