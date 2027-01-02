//! A hosted Raft partition.

use super::*;

/// Upper bound a single-voter bootstrap waits for its own election
/// before returning (#4590): ten times the maximum election timeout.
const SINGLE_VOTER_ELECTION_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

/// How a member bootstrap treats the partition's divergence marker (#1691).
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum BootGate {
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
    /// As [`RefuseDiverged`](Self::RefuseDiverged), for a FRESH lineage formed
    /// on an empty durable log (#3703,
    /// [`RaftPartition::bootstrap_fresh_durable_member`]): the engine's state
    /// is the baseline, and an applied-entry record in its (volatile) journal
    /// belongs to the lost lineage, so it is never adopted.
    RefuseDivergedFreshLog,
    /// As [`RefuseDiverged`](Self::RefuseDiverged), resuming a hand-off
    /// target's durable log whose published snapshot is of the TRANSFERRED
    /// lineage (#4303, [`RaftPartition::bootstrap_handoff_target_member`]):
    /// the engine journal may still name the superseded lineage (a crash
    /// between the snapshot pointer's publication and the engine's adoption),
    /// and its `LogId` is not comparable with the new lineage's, so the
    /// snapshot always wins and openraft replays the durable log after it.
    /// Outbound replication is held until the member is published (#4673).
    RefuseDivergedSnapshotLineage,
}

/// The effective membership of a partition, and the log entry that set it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MembershipEntry {
    /// `None` before the group was formed.
    pub log_id: Option<LogId>,
    /// One set, or two while the membership is joint.
    pub voters: Vec<BTreeSet<NodeId>>,
    pub learners: BTreeSet<NodeId>,
}

impl MembershipEntry {
    fn of(stored: &StoredMembership) -> Self {
        let membership = stored.membership();
        Self {
            log_id: *stored.log_id(),
            voters: membership.get_joint_config().clone(),
            learners: membership.non_write_voter_ids().collect(),
        }
    }
}

/// One membership entry of a layout change (ADR 0076 section 3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MembershipStep {
    AddLearner(NodeId, BasicNode),
    /// Makes exactly these the voters. From a uniform membership this appends
    /// the joint one, and from a joint one the final one. With the voters
    /// unchanged it appends the same membership as a newer entry, which closes
    /// the partition to every request that names an older one.
    Voters(BTreeSet<NodeId>),
    /// Refused for a voter.
    RemoveLearner(NodeId),
}

impl MembershipStep {
    /// The one membership that follows `current` in this step. Voters that stop
    /// voting stay as learners, and a known node keeps its address.
    fn apply(self, current: &Membership) -> Result<Membership, String> {
        let mut voters = current.get_joint_config().clone();
        let mut nodes: BTreeMap<NodeId, BasicNode> = current
            .nodes()
            .map(|(id, node)| (*id, node.clone()))
            .collect();
        match self {
            Self::AddLearner(id, node) => {
                nodes.entry(id).or_insert(node);
            }
            Self::RemoveLearner(id) => {
                nodes.remove(&id);
            }
            Self::Voters(target) => {
                voters = match voters.pop() {
                    // Uniform with other voters, or joint without the target.
                    Some(last) if last != target && !voters.contains(&target) => {
                        vec![last, target]
                    }
                    _ => vec![target],
                };
            }
        }
        // Refuses a voter without a node, so also the removal of a voter.
        Membership::new(voters, nodes).map_err(|e| e.to_string())
    }
}

/// Why [`RaftPartition::change_membership_once`] did not confirm its entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MembershipStepError {
    /// Another entry is in effect. Nothing was appended.
    Moved,
    /// Anything else, such as a lost leadership. The entry may still commit, so
    /// the caller reads the membership again.
    Other(String),
}

impl std::fmt::Display for MembershipStepError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Moved => f.write_str("the membership of the partition moved"),
            Self::Other(e) => f.write_str(e),
        }
    }
}

impl std::error::Error for MembershipStepError {}

/// A member that was built but not published, so its outbound replication may
/// still be held (#2241, [`RaftPartition::bootstrap_member_held`]). A held
/// leader acknowledges writes that never reach its learners, so the member
/// cannot be taken out of this type: [`publish`](Self::publish) registers it
/// and settles its replication in one step (#4312 review). Built from a plain
/// member too, for a caller that hosts either.
#[must_use = "an unpublished member replicates nothing"]
pub struct HeldPartition(RaftPartition);

impl From<RaftPartition> for HeldPartition {
    fn from(part: RaftPartition) -> Self {
        Self(part)
    }
}

impl std::ops::Deref for HeldPartition {
    type Target = RaftPartition;

    fn deref(&self) -> &RaftPartition {
        &self.0
    }
}

impl HeldPartition {
    /// Registers the member through `register`, then opens its replication, or
    /// [suspends](RaftPartition::suspend) it when `must_suspend`. That is
    /// asked after the registration: whoever decides later to suspend the
    /// partition's member finds this one registered.
    ///
    /// `Err` when its replication could not be released because its core has
    /// stopped. The dead member stays registered: whether something rebuilds
    /// it, or the node must refuse to start, is the caller's decision.
    pub async fn publish(
        self,
        register: impl FnOnce(Arc<RaftPartition>),
        must_suspend: impl FnOnce() -> bool,
    ) -> Result<Arc<RaftPartition>, String> {
        let part = Arc::new(self.0);
        register(part.clone());
        let suspend = must_suspend();
        part.open_or_suspend(suspend).await?;
        Ok(part)
    }
}

/// A Raft-managed partition: the openraft instance plus handles to its stores.
pub struct RaftPartition {
    pub raft: crate::oraft::Raft,
    elections: super::election::ElectionTrigger,
    pub node_id: NodeId,
    pub partition_id: u64,
    batcher: Batcher,
    /// Live (non-purged) log byte footprint, published by the durable log store.
    /// `0` for the volatile `MemLogStore` (in-memory/test deployments), which the
    /// compaction governor simply never byte-triggers. Read by the governor to
    /// decide byte-based snapshots — see [`snapshot_bytes_threshold`].
    log_bytes: Arc<AtomicI64>,
    /// Per-entry byte probe on the durable log store, so the governor can count
    /// only the bytes a snapshot does not cover. Empty (reports `0`) for the
    /// volatile `MemLogStore`.
    log_probe: crate::raft_logstore::LogBytesProbe,
    /// Cumulative bytes this member (as leader) has streamed to each replication
    /// target during an `InstallSnapshot`. Shared with the partition's
    /// [`PartitionNetwork`]. Read by the hand-off catch-up loop
    /// ([`snapshot_bytes_sent`](Self::snapshot_bytes_sent)) to extend the deadline
    /// while a snapshot install is actively transferring.
    snapshot_progress: Arc<SnapshotSendProgress>,
    /// Shared with this partition's [`PartitionNetwork`]: the members whose
    /// latest RPC failed ([`last_rpc_failed`](Self::last_rpc_failed)).
    failed_targets: Arc<crate::raft_net::FailedTargets>,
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
    /// Aborts this member's snapshot cadence driver on drop (#3403 review):
    /// the driver holds a strong `Raft` clone that would otherwise keep the
    /// core alive after the partition is dropped.
    #[allow(dead_code, reason = "held for its Drop")]
    snapshot_cadence: super::snapshot_cadence::SnapshotCadenceGuard,
    /// The orphan watcher + drainer task handles (#1574 review), kept so tests
    /// can assert they exit on shutdown.
    #[cfg_attr(not(test), allow(dead_code))]
    orphan_tasks: [tokio::task::JoinHandle<()>; 2],
    /// This member's recent chain digests and divergence latch (#1664),
    /// shared with its state machine and batcher.
    digest: DigestLedger,
    /// The applied metadata, shared with the state machine: the applied, so
    /// provably committed, membership ([`applied_membership`](Self::applied_membership)).
    sm_meta: Arc<Mutex<super::state_machine::SmMeta>>,
    /// Shared with the state machine: whether this member is still a
    /// recovery-only receiver waiting for the leader's snapshot (#1701).
    recovering: Arc<AtomicBool>,
    /// The highest leader commit index this member has been told of, plus one
    /// (`0` = none yet), recorded from inbound AppendEntries (#3723).
    leader_commit_seen: AtomicU64,
    /// Latched once this member has applied through a leader-confirmed commit
    /// position (#3723): its live set is then authoritative.
    caught_up_with_leader: AtomicBool,
    /// Whether this member's first copy of the log is complete (#4878).
    first_copy: super::first_copy::FirstCopy,
    /// Outbound replication gate shared with this member's
    /// [`PartitionNetwork`] (#2241): while `false` the member sends no RPC.
    outbound_open: Arc<AtomicBool>,
    /// Latched by [`suspend`](Self::suspend) (#4312). Every release takes this
    /// lock, so none can reopen a suspended member.
    suspended: std::sync::Mutex<bool>,
    /// Count of snapshots this member's state machine BUILT and published as
    /// current (#2241): lets [`compact_to_applied`](Self::compact_to_applied)
    /// wait for a fresh capture, not just a snapshot index an older (possibly
    /// stale) snapshot already covers.
    published_builds: Arc<AtomicU64>,
    /// Test probe: the snapshot builds [`compact_to_applied`](Self::compact_to_applied)
    /// has asked for, each counted once the core has the request.
    #[cfg(test)]
    compaction_triggers: AtomicU64,
    /// The halt seam shared with this member's state machine (#4497).
    sm_halt: Arc<super::halt::SmHalt>,
    /// The capped read-index checks of this group (#4706 review).
    read_index: super::read_index::ReadIndexGate,
    /// The capped inbound RPCs of this member (#4706 review).
    inbound: super::inbound::InboundRpcGate,
    /// Stop-and-join handle of the durable log store's background flusher
    /// (#4497); `None` for an in-memory log.
    log_flusher: Option<Arc<crate::raft_logstore::FlusherStop>>,
}

impl RaftPartition {
    /// Decodes an inbound RPC of this member. A large one is refused at once
    /// while [`MAX_LARGE_INBOUND_RPCS`](crate::codec_gate::MAX_LARGE_INBOUND_RPCS)
    /// are held; hold its slot until the core has answered (#4706 review).
    pub async fn decode_inbound(
        &self,
        rpc: &str,
        compressed: bool,
    ) -> Result<
        (
            crate::raft_net::RaftRpcRequest,
            Option<crate::codec_gate::CodecSlot>,
        ),
        crate::raft_net::DecodeError,
    > {
        crate::raft_net::decode_request_offloaded(rpc, compressed, &self.inbound.large).await
    }

    /// A slot for the inbound `req`, taken before anything is asked of the
    /// Raft core and held until the core has answered it; refused at once while
    /// [`MAX_OUTSTANDING_INBOUND_RPCS`](super::MAX_OUTSTANDING_INBOUND_RPCS)
    /// such RPCs are outstanding (#4706 review).
    pub fn admit_inbound(
        &self,
        req: &crate::raft_net::RaftRpcRequest,
    ) -> Result<tokio::sync::OwnedSemaphorePermit, String> {
        self.inbound.admit(req)
    }

    /// Takes no inbound RPC from now on, so its log is final while node
    /// `candidate` promotes itself (#4684). `false`: an RPC admitted earlier
    /// was not answered within `budget`, so the log may still grow. A member
    /// that replaces this one is not sealed.
    pub async fn seal_inbound(&self, candidate: u64, budget: std::time::Duration) -> bool {
        self.inbound.seal(candidate, budget).await
    }

    /// The nodes this member is sealed for, and since when.
    pub fn sealed_for(&self) -> Vec<(u64, tokio::time::Instant)> {
        self.inbound
            .sealed()
            .iter()
            .map(|(n, t)| (*n, *t))
            .collect()
    }

    /// Ends the seal for `candidate`, unless it was renewed after `since`.
    pub fn unseal_inbound(&self, candidate: u64, since: tokio::time::Instant) {
        self.inbound
            .sealed()
            .retain(|n, at| *n != candidate || *at > since);
    }

    /// This leader's quorum-confirmed `(read_log_id, applied)`, refused at once
    /// while [`MAX_OUTSTANDING_READ_INDEX_CHECKS`](super::MAX_OUTSTANDING_READ_INDEX_CHECKS)
    /// checks are outstanding (#4706 review).
    pub async fn read_log_id(&self) -> Result<(Option<LogId>, Option<LogId>), String> {
        self.read_index.read_log_id().await
    }

    /// [`read_log_id`](Self::read_log_id), then wait until this member applied
    /// through it. The caller bounds the wait.
    pub async fn ensure_linearizable(&self) -> Result<Option<LogId>, String> {
        self.read_index.ensure_linearizable().await
    }

    /// The leader of this group as far as this member knows: `None` when its core
    /// stopped, and when a voter no longer hears from the leader it followed.
    pub fn current_leader(&self) -> Option<NodeId> {
        let silent_after =
            super::live_leader::silent_after(self.raft.config().election_timeout_max);
        super::live_leader::heard_leader(&self.raft.metrics().borrow_watched(), silent_after)
    }

    /// Holds every proposal on this member (#3590), client or internal: each
    /// is refused at the batcher's submission boundary with the retryable
    /// [`ProposeError::Leader`] until
    /// [`release_proposals`](Self::release_proposals). A lineage a manual
    /// observer promotion staged but has not published yet must not commit a
    /// write that a later partition's failure would roll back.
    pub fn hold_proposals(&self) {
        self.batcher.set_held(true);
    }

    /// Lifts [`hold_proposals`](Self::hold_proposals).
    /// No effect on a [suspended](Self::suspend) member.
    pub fn release_proposals(&self) {
        let suspended = self.suspended.lock().unwrap_or_else(|e| e.into_inner());
        if !*suspended {
            self.batcher.set_held(false);
        }
    }

    /// Suspends this member for the rest of its life (#4312): closes its
    /// outbound gate and proposal intake, then STOPS its Raft core and waits
    /// for it to exit. Once this returns `Ok`, nothing the core still had
    /// queued (a client write, a peer's reply, an inbound RPC) can append,
    /// vote or commit. For a member whose lineage this node has already
    /// abandoned but may not replace yet. No release lifts it: only a
    /// replacement member resumes the partition. Nothing on disk is deleted.
    ///
    /// `Err` when the core did not exit within the retirement bound (wedged
    /// storage): the latch and the stop request stand, but the caller must not
    /// yet rely on the core being stopped.
    pub async fn suspend(&self) -> Result<(), String> {
        {
            let mut suspended = self.suspended.lock().unwrap_or_else(|e| e.into_inner());
            *suspended = true;
            self.outbound_open.store(false, Ordering::SeqCst);
            self.batcher.set_held(true);
        }
        match tokio::time::timeout(RETIRE_DRAIN_BOUND, self.raft.shutdown()).await {
            Ok(_) => Ok(()),
            Err(_) => Err(format!(
                "partition {}: the suspended raft core did not stop within {RETIRE_DRAIN_BOUND:?}",
                self.partition_id
            )),
        }
    }

    /// Whether this member is [suspended](Self::suspend).
    pub fn is_suspended(&self) -> bool {
        *self.suspended.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Whether proposals are currently held.
    pub fn proposals_held(&self) -> bool {
        self.batcher.held()
    }

    /// Test hook: the orphan-proposer task handles.
    #[cfg(test)]
    pub(crate) fn orphan_tasks_mut(&mut self) -> &mut [tokio::task::JoinHandle<()>; 2] {
        &mut self.orphan_tasks
    }

    /// Test hook: the propose batcher internal proposers submit to.
    #[cfg(test)]
    pub(super) fn batcher(&self) -> &Batcher {
        &self.batcher
    }

    /// Test hook: the count of published snapshot builds.
    #[cfg(test)]
    pub(crate) fn published_build_count(&self) -> u64 {
        self.published_builds.load(Ordering::SeqCst)
    }

    /// Test hook: parks this member's next snapshot build once it is published,
    /// before the core hears that it finished.
    #[cfg(test)]
    pub(super) fn arm_build_publish_barrier(&self, barrier: super::halt::BuildPublishBarrier) {
        self.sm_halt.arm_build_publish_barrier(barrier);
    }

    /// Test hook: how many builds compactions have asked for. Once it moves, the
    /// running compaction has read the published count it compares against.
    #[cfg(test)]
    pub(crate) fn compaction_trigger_count(&self) -> u64 {
        self.compaction_triggers.load(Ordering::SeqCst)
    }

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
        let retention = partition_log_retention(partition_id, LogBacking::Memory);
        let level_purge = retention.level_purge;
        let config = Arc::new(partition_raft_config(retention).validate()?);
        let state_machine = Arc::new(PartitionStateMachine::new(
            engine,
            partition_id,
            snapshot_dir,
            journal_durable_dir,
            0,
        )?);
        // Volatile log, but the engine journal may be durable: the same
        // boot-time divergence gate as every other constructor (#1691).
        state_machine.refuse_diverged_boot().await?;
        let (sm_engine, sm_epoch, sm_snapshot_dir) = state_machine.retirement_handles();
        let digest = state_machine.digest_ledger();
        let recovering_flag = state_machine.recovering_flag();
        let snapshot_progress = Arc::new(SnapshotSendProgress::default());
        let transport: Arc<dyn RaftTransport> = Arc::new(NullTransport);
        let outbound_open = Arc::new(AtomicBool::new(true));
        let published_builds = state_machine.published_builds();
        let sm_halt = state_machine.halt_handle();
        let sm_meta = state_machine.meta_handle();
        let network = PartitionNetwork::with_outbound_gate(
            transport.clone(),
            partition_id,
            snapshot_progress.clone(),
            outbound_open.clone(),
        );
        let failed_targets = network.failed_targets();
        let raft = start_raft(node_id, config, network, log_store, None, state_machine).await?;
        let snapshot_cadence = spawn_snapshot_cadence(
            &raft,
            snapshot_logs_for_partition(partition_id),
            level_purge,
        );

        let mut members = BTreeMap::new();
        members.insert(node_id, BasicNode::new(addr));
        raft.initialize(members).await?;

        let read_index = super::read_index::ReadIndexGate::new(raft.clone());
        let batcher = Batcher::spawn(raft.clone(), stamp_engine, digest.clone(), transport);
        let (orphan_stop, orphan_watcher, orphan_drainer) =
            wire_orphan_propose(&raft, &batcher, &engine_for_orphans, sm_epoch);
        let part = Self {
            elections: super::election::ElectionTrigger::new(raft.clone()),
            raft,
            node_id,
            partition_id,
            batcher,
            log_bytes: Arc::new(AtomicI64::new(0)),
            log_probe: Default::default(),
            log_flusher: None,
            snapshot_progress,
            failed_targets,
            sm_engine,
            sm_epoch,
            sm_snapshot_dir,
            // A single in-memory voter anchors its snapshots in a temp dir.
            sm_volatile_snap: true,
            orphan_stop,
            snapshot_cadence,
            orphan_tasks: [orphan_watcher, orphan_drainer],
            digest,
            sm_meta,
            recovering: recovering_flag,
            leader_commit_seen: AtomicU64::new(0),
            caught_up_with_leader: AtomicBool::new(false),
            first_copy: super::first_copy::FirstCopy::default(),
            outbound_open,
            suspended: std::sync::Mutex::new(false),
            published_builds,
            #[cfg(test)]
            compaction_triggers: AtomicU64::new(0),
            sm_halt,
            read_index,
            inbound: super::inbound::InboundRpcGate::default(),
        };
        // `initialize` answers while the sole voter's election is still in
        // flight: wait as `bootstrap_single_durable` does, or the first
        // proposal can be refused as leaderless (#4781).
        part.wait_for_self_leadership(SINGLE_VOTER_ELECTION_WAIT)
            .await?;
        Ok(part)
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
        let retention = partition_log_retention(partition_id, LogBacking::Disk);
        let level_purge = retention.level_purge;
        let config = Arc::new(partition_raft_config(retention).validate()?);
        let log_store = crate::raft_logstore::RaftLogStore::open(&log_dir)?;
        refuse_unreplicable_retained_log(&log_store)?;
        log_store.gate_purge_on_snapshot(snapshot_dir.clone())?;
        let log_bytes = log_store.bytes_handle();
        let log_probe = log_store.bytes_probe();
        let log_flusher = Some(log_store.flusher_handle());
        let copy = Some(log_store.copy_evidence());
        let stamp_engine = engine.clone();
        let engine_for_orphans = engine.clone();
        let state_machine = Arc::new(PartitionStateMachine::new(
            engine,
            partition_id,
            snapshot_dir,
            journal_durable_dir,
            node_id,
        )?);
        state_machine.bind_log_store(&log_store);
        let (sm_engine, sm_epoch, sm_snapshot_dir) = state_machine.retirement_handles();
        let digest = state_machine.digest_ledger();
        let recovering_flag = state_machine.recovering_flag();
        // A durable journal-backed engine already holds every entry its journal
        // recorded: boot from the newer of journal and snapshot so openraft
        // re-applies neither's entries (#1405).
        state_machine.restore_newest_boot_state().await?;
        let snapshot_progress = Arc::new(SnapshotSendProgress::default());
        let transport: Arc<dyn RaftTransport> = Arc::new(NullTransport);
        let outbound_open = Arc::new(AtomicBool::new(true));
        let published_builds = state_machine.published_builds();
        let sm_halt = state_machine.halt_handle();
        let sm_meta = state_machine.meta_handle();
        let network = PartitionNetwork::with_outbound_gate(
            transport.clone(),
            partition_id,
            snapshot_progress.clone(),
            outbound_open.clone(),
        )
        .silent_when_log_hangs(
            log_store.io_watch(),
            crate::log_io_watch::hung_after(config.election_timeout_max),
        );
        let failed_targets = network.failed_targets();
        let raft = start_raft(node_id, config, network, log_store, copy, state_machine).await?;
        let snapshot_cadence = spawn_snapshot_cadence(
            &raft,
            snapshot_logs_for_partition(partition_id),
            level_purge,
        );

        // A fresh log needs the one-shot membership bootstrap; a recovered log
        // already carries it, so initializing again would be an error.
        if !raft.is_initialized().await? {
            let mut members = BTreeMap::new();
            members.insert(node_id, BasicNode::new(addr));
            raft.initialize(members).await?;
        }

        let read_index = super::read_index::ReadIndexGate::new(raft.clone());
        let batcher = Batcher::spawn(raft.clone(), stamp_engine, digest.clone(), transport);
        let (orphan_stop, orphan_watcher, orphan_drainer) =
            wire_orphan_propose(&raft, &batcher, &engine_for_orphans, sm_epoch);
        let part = Self {
            elections: super::election::ElectionTrigger::new(raft.clone()),
            raft,
            node_id,
            partition_id,
            batcher,
            log_bytes,
            log_probe,
            log_flusher,
            snapshot_progress,
            failed_targets,
            sm_engine,
            sm_epoch,
            sm_snapshot_dir,
            // Snapshots anchor next to the durable log — never reclaimed on retire.
            sm_volatile_snap: false,
            orphan_stop,
            snapshot_cadence,
            orphan_tasks: [orphan_watcher, orphan_drainer],
            digest,
            sm_meta,
            recovering: recovering_flag,
            leader_commit_seen: AtomicU64::new(0),
            caught_up_with_leader: AtomicBool::new(false),
            first_copy: super::first_copy::FirstCopy::default(),
            outbound_open,
            suspended: std::sync::Mutex::new(false),
            published_builds,
            #[cfg(test)]
            compaction_triggers: AtomicU64::new(0),
            sm_halt,
            read_index,
            inbound: super::inbound::InboundRpcGate::default(),
        };
        // The durable log append runs on the blocking pool (#4590), so the
        // sole voter's self-election may still be in flight here. Wait for it
        // (bounded, best effort) so the caller's first proposal is not refused
        // as leaderless; a group that is still electing stays retryable.
        // A fatal core (e.g. a storage error) is a startup failure, not a
        // slow election: propagate it instead of returning a dead partition.
        part.wait_for_self_leadership(SINGLE_VOTER_ELECTION_WAIT)
            .await?;
        Ok(part)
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
    ) -> anyhow::Result<Self> {
        Self::bootstrap_member_inner(
            node_id,
            partition_id,
            engine,
            transport,
            log_dir,
            BootGate::RefuseDiverged,
        )
        .await
    }

    /// Boots a member that forms a FRESH lineage on an EMPTY durable log in
    /// `log_dir` (#3703): a manually promoted observer switching from its
    /// volatile replica log to a durable one. The engine already holds the
    /// recovered baseline; its journal's applied-entry record names the lost
    /// lineage's log, so it is ignored (as on the volatile path) rather than
    /// seeded as `last_applied` of the new log. Fails when `log_dir` already
    /// holds anything: resuming an existing log is
    /// [`bootstrap_member`](Self::bootstrap_member)'s job.
    pub async fn bootstrap_fresh_durable_member(
        node_id: NodeId,
        partition_id: u64,
        engine: DeepthiHandle,
        transport: Arc<dyn RaftTransport>,
        log_dir: std::path::PathBuf,
    ) -> anyhow::Result<Self> {
        let occupied = match std::fs::read_dir(&log_dir) {
            Ok(mut entries) => entries.next().is_some(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
            Err(e) => return Err(e.into()),
        };
        anyhow::ensure!(
            !occupied,
            "partition {partition_id}: a fresh durable lineage needs an empty log directory, \
             but {} is not empty",
            log_dir.display()
        );
        Self::bootstrap_member_inner(
            node_id,
            partition_id,
            engine,
            transport,
            Some(log_dir),
            BootGate::RefuseDivergedFreshLog,
        )
        .await
    }

    /// Resumes a hand-off target's durable log in `log_dir` (#4303) from its
    /// published snapshot of the transferred lineage, never from the engine
    /// journal: a crash after the snapshot pointer was published but before
    /// the engine adopted it leaves the journal on the superseded lineage,
    /// whose `LogId`s (an old, higher term) would otherwise outrank the new
    /// lineage's snapshot. Fails when `log_dir` has no published snapshot.
    ///
    /// Outbound replication is HELD until the member is published (#4673): the
    /// restored snapshot may require features that nothing scanned yet, and an
    /// `InstallSnapshot` names none.
    pub async fn bootstrap_handoff_target_member(
        node_id: NodeId,
        partition_id: u64,
        engine: DeepthiHandle,
        transport: Arc<dyn RaftTransport>,
        log_dir: std::path::PathBuf,
    ) -> anyhow::Result<HeldPartition> {
        anyhow::ensure!(
            durable_snapshot_index(&log_dir).is_some(),
            "partition {partition_id}: a hand-off target resumes only from a published \
             snapshot of the transferred lineage, and {} has none",
            log_dir.display()
        );
        Self::bootstrap_member_inner(
            node_id,
            partition_id,
            engine,
            transport,
            Some(log_dir),
            BootGate::RefuseDivergedSnapshotLineage,
        )
        .await
        .map(HeldPartition)
    }

    /// [`bootstrap_member`](Self::bootstrap_member) with outbound replication
    /// HELD (#2241): the member runs (re-applies its log, can be snapshotted
    /// and purged) but sends no RPC to any peer until
    /// [`release_outbound`](Self::release_outbound). Used for a legacy
    /// partition-0 owner, whose restored leader would otherwise start shipping
    /// its legacy log to a resyncing replica before it is compacted. The
    /// result is a [`HeldPartition`]: only publishing it yields a member the
    /// node can register.
    pub async fn bootstrap_member_held(
        node_id: NodeId,
        partition_id: u64,
        engine: DeepthiHandle,
        transport: Arc<dyn RaftTransport>,
        log_dir: Option<std::path::PathBuf>,
    ) -> anyhow::Result<HeldPartition> {
        Self::bootstrap_member_inner(
            node_id,
            partition_id,
            engine,
            transport,
            log_dir,
            BootGate::RefuseDivergedHeld,
        )
        .await
        .map(HeldPartition)
    }

    /// Settles a member that has just been registered (#4312): suspends it
    /// when `suspend`, else opens its replication. A failed suspension is only
    /// logged, because the member stays latched. A failed release is returned.
    pub async fn open_or_suspend(&self, suspend: bool) -> Result<(), String> {
        if !suspend {
            return self.release_outbound().await;
        }
        if let Err(e) = self.suspend().await {
            tracing::error!(partition = self.partition_id, "raft: {e} (#4312)");
        }
        Ok(())
    }

    /// Opens a member booted by
    /// [`bootstrap_member_held`](Self::bootstrap_member_held) for replication.
    ///
    /// Replication streams that ran while held are backing off from their failed
    /// RPCs, so the backoff is reset. A target behind the compaction's log purge
    /// is then sent the snapshot. A non-leader has no streams to reset, and
    /// openraft ignores the request there. No effect on a
    /// [suspended](Self::suspend) member. Fails when a held member's core has
    /// stopped, unless a suspension stopped it.
    pub async fn release_outbound(&self) -> Result<(), String> {
        let was_held = {
            let suspended = self.suspended.lock().unwrap_or_else(|e| e.into_inner());
            if *suspended {
                return Ok(());
            }
            !self.outbound_open.swap(true, Ordering::SeqCst)
        };
        if !was_held {
            return Ok(());
        }
        let released = if self.is_shutdown() {
            Err("its raft core has stopped".to_string())
        } else {
            let reset = self.raft.trigger().reset_backoff([]).await;
            reset.map_err(|e| format!("reset the replication backoff: {e}"))
        };
        match released {
            Err(e) if !self.is_suspended() => Err(format!(
                "partition {}: cannot release replication: {e}",
                self.partition_id
            )),
            _ => Ok(()),
        }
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
        gate: BootGate,
    ) -> anyhow::Result<Self> {
        let outbound_held = matches!(
            gate,
            BootGate::RefuseDivergedHeld | BootGate::RefuseDivergedSnapshotLineage
        );
        let journal_durable_dir = journal_durable_dir(&engine).await;
        // Anchor snapshots next to the durable log when there is one, else a temp
        // dir for the volatile (in-memory-log) deployments.
        let volatile_snap = log_dir.is_none();
        let snapshot_dir = match log_dir.as_ref() {
            Some(dir) => snapshot_dir_of(dir),
            None => PartitionStateMachine::temp_snapshot_dir(partition_id),
        };
        let stamp_engine = engine.clone();
        let engine_for_orphans = engine.clone();
        // The divergence gate runs BEFORE the fallible state-machine
        // construction below: a snapshot-setup failure must not abort the boot
        // before a known-diverged journal is fenced (#1691). A recovery-only
        // boot (#1701) was gated (marker present, engine fenced) by its caller.
        let recovering = match gate {
            BootGate::RefuseDiverged
            | BootGate::RefuseDivergedHeld
            | BootGate::RefuseDivergedFreshLog
            | BootGate::RefuseDivergedSnapshotLineage => {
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
        let backing = if log_dir.is_some() {
            LogBacking::Disk
        } else {
            LogBacking::Memory
        };
        let retention = partition_log_retention(partition_id, backing);
        let level_purge = retention.level_purge;
        let config = Arc::new(partition_raft_config(retention).validate()?);
        let state_machine = Arc::new(PartitionStateMachine::new(
            engine,
            partition_id,
            snapshot_dir,
            journal_durable_dir,
            node_id,
        )?);
        // Armed BEFORE openraft can call `apply` (#1701).
        state_machine.set_recovering(recovering);
        let (sm_engine, sm_epoch, sm_snapshot_dir) = state_machine.retirement_handles();
        let digest = state_machine.digest_ledger();
        let recovering_flag = state_machine.recovering_flag();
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
        } else if log_dir.is_some()
            && gate != BootGate::RefuseDivergedFreshLog
            && gate != BootGate::RefuseDivergedSnapshotLineage
        {
            state_machine.restore_newest_boot_state().await?;
        } else {
            state_machine.restore_from_current_snapshot().await?;
        }
        let snapshot_progress = Arc::new(SnapshotSendProgress::default());
        let outbound_open = Arc::new(AtomicBool::new(!outbound_held));
        let published_builds = state_machine.published_builds();
        let sm_halt = state_machine.halt_handle();
        let sm_meta = state_machine.meta_handle();
        let network = PartitionNetwork::with_outbound_gate(
            transport.clone(),
            partition_id,
            snapshot_progress.clone(),
            outbound_open.clone(),
        );
        let failed_targets = network.failed_targets();
        // One `Raft` handle, two possible log stores. The handle erases the log
        // storage type, so both arms yield the same `RaftPartition`; building the
        // `Raft` inside each arm avoids needing a common concrete store type. The
        // durable arm also captures the store's live-byte handle for the governor;
        // the volatile arm has none (never byte-triggered).
        let (raft, log_bytes, log_probe, log_flusher, snapshot_cadence) = match log_dir {
            Some(dir) => {
                let log_store = crate::raft_logstore::RaftLogStore::open(&dir)?;
                refuse_unreplicable_retained_log(&log_store)?;
                log_store.gate_purge_on_snapshot(snapshot_dir_of(&dir))?;
                state_machine.bind_log_store(&log_store);
                let log_bytes = log_store.bytes_handle();
                let log_probe = log_store.bytes_probe();
                let log_flusher = Some(log_store.flusher_handle());
                let copy = Some(log_store.copy_evidence());
                let network = network.silent_when_log_hangs(
                    log_store.io_watch(),
                    crate::log_io_watch::hung_after(config.election_timeout_max),
                );
                let raft =
                    start_raft(node_id, config, network, log_store, copy, state_machine).await?;
                let snapshot_cadence = spawn_snapshot_cadence(
                    &raft,
                    snapshot_logs_for_partition(partition_id),
                    level_purge,
                );
                (raft, log_bytes, log_probe, log_flusher, snapshot_cadence)
            }
            None => {
                let log_store = MemLogStore::default();
                let raft =
                    start_raft(node_id, config, network, log_store, None, state_machine).await?;
                let snapshot_cadence = spawn_snapshot_cadence(
                    &raft,
                    snapshot_logs_for_partition(partition_id),
                    level_purge,
                );
                (
                    raft,
                    Arc::new(AtomicI64::new(0)),
                    Default::default(),
                    None,
                    snapshot_cadence,
                )
            }
        };
        let read_index = super::read_index::ReadIndexGate::new(raft.clone());
        let batcher = Batcher::spawn(raft.clone(), stamp_engine, digest.clone(), transport);
        let (orphan_stop, orphan_watcher, orphan_drainer) =
            wire_orphan_propose(&raft, &batcher, &engine_for_orphans, sm_epoch);
        Ok(Self {
            elections: super::election::ElectionTrigger::new(raft.clone()),
            raft,
            node_id,
            partition_id,
            batcher,
            log_bytes,
            log_probe,
            log_flusher,
            snapshot_progress,
            failed_targets,
            sm_engine,
            sm_epoch,
            sm_snapshot_dir,
            sm_volatile_snap: volatile_snap,
            orphan_stop,
            snapshot_cadence,
            orphan_tasks: [orphan_watcher, orphan_drainer],
            digest,
            sm_meta,
            recovering: recovering_flag,
            leader_commit_seen: AtomicU64::new(0),
            caught_up_with_leader: AtomicBool::new(false),
            first_copy: super::first_copy::FirstCopy::default(),
            outbound_open,
            suspended: std::sync::Mutex::new(false),
            published_builds,
            #[cfg(test)]
            compaction_triggers: AtomicU64::new(0),
            sm_halt,
            read_index,
            inbound: super::inbound::InboundRpcGate::default(),
        })
    }

    /// Asks this member to campaign now, without waiting for it. Repeating it
    /// until the member leads is safe (#5052).
    pub fn trigger_election(&self) {
        self.elections.trigger();
    }

    /// Forms the Raft group from `members` (node id → address). Call once, on one
    /// member, after every voter has been booted and registered with the shared
    /// transport. A no-op (skipped) if the group is already initialized.
    ///
    /// It returns before the core publishes the new membership in `metrics()`:
    /// read it with [`effective_voter_ids`](Self::effective_voter_ids) (#5007).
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
    ) -> anyhow::Result<Self> {
        // No durable log dir: a receiver never resumes an on-disk lineage, and a
        // volatile member anchors its snapshots in a fresh per-boot temp dir, so
        // no prior snapshot can seed its applied state either.
        // The divergence marker (#1691) is still resolved at the ENGINE
        // journal's stable durable dir (`bootstrap_member`), so a marked
        // journal refuses this receiver too ([`DivergedBootRefused`]).
        let part = Self::bootstrap_member(node_id, partition_id, engine, transport, None).await?;
        if let Err(e) = part.ensure_fresh_receiver_state().await {
            part.raft.shutdown().await.ok();
            return Err(e);
        }
        Ok(part)
    }

    /// Boots a fresh receiver on an EMPTY **durable** log in `log_dir` (#4303):
    /// the hand-off target of a leader-durable partition. Like
    /// [`bootstrap_fresh_receiver`](Self::bootstrap_fresh_receiver) it starts
    /// provably empty (no log, default vote, nothing committed, applied or
    /// snapshotted), but whatever the incumbent then replicates to it, the vote
    /// it is handed and every write it acknowledges as the sole voter are
    /// crash-durable, so a restart resumes the lineage from `log_dir`. Fails
    /// when `log_dir` already holds anything (the caller discards the
    /// superseded member directory first) or the partition is
    /// divergence-marked.
    pub async fn bootstrap_fresh_durable_receiver(
        node_id: NodeId,
        partition_id: u64,
        engine: DeepthiHandle,
        transport: Arc<dyn RaftTransport>,
        log_dir: std::path::PathBuf,
    ) -> anyhow::Result<Self> {
        let part = Self::bootstrap_fresh_durable_member(
            node_id,
            partition_id,
            engine,
            transport,
            log_dir.clone(),
        )
        .await?;
        if let Err(e) = part.ensure_fresh_receiver_state().await {
            // Close its log too: the caller's retry discards `log_dir`.
            part.retire().await.ok();
            return Err(e);
        }
        // The member directory was (re)created by the log and snapshot setup,
        // which sync only the files inside it. Make the directory entry itself
        // durable (the directory and its parent) before the receiver can be
        // confirmed as a durable hand-off target; fail closed otherwise.
        if let Err(e) = sync_member_dir_barrier(&log_dir) {
            // Close its log too: the caller's retry discards `log_dir`.
            part.retire().await.ok();
            return Err(e.into());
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
            BootGate::RecoveryOnly,
        )
        .await?;
        if let Err(e) = part.ensure_fresh_receiver_state().await {
            part.raft.shutdown().await.ok();
            return Err(e);
        }
        tracing::warn!(
            target: super::LOG_TARGET,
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
    ) -> anyhow::Result<Self> {
        match Self::bootstrap_fresh_receiver(
            node_id,
            partition_id,
            engine.clone(),
            transport.clone(),
        )
        .await
        {
            Err(e) if e.downcast_ref::<DivergedBootRefused>().is_some() => {
                Self::bootstrap_recovery_receiver(node_id, partition_id, engine, transport).await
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
    pub fn leader_commit_of(req: &crate::raft_net::RaftRpcRequest) -> Option<LeaderCommit> {
        match req {
            crate::raft_net::RaftRpcRequest::AppendEntries(r) => r.leader_commit.map(|c| {
                let leader = r.vote.leader_id();
                LeaderCommit {
                    entries: c.index.saturating_add(1),
                    own_term: c.leader_id.term == leader.term
                        && c.leader_id.node_id == leader.node_id,
                }
            }),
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
        leader_commit: Option<LeaderCommit>,
        resp: &crate::raft_net::RaftRpcResponse,
    ) {
        if let Some(c) = accepted_leader_commit(leader_commit, resp) {
            self.leader_commit_seen
                .fetch_max(c.entries, Ordering::SeqCst);
            self.first_copy.announced(c);
            // The entries this request carried are in the log by now.
            let logged = self.raft.data_metrics().borrow_watched().last_log;
            self.first_copy.holds(
                self.is_recovering(),
                super::first_copy::entries_through(logged),
            );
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
            let m = self.raft.metrics().borrow_watched().clone();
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

    /// Whether this member is the only voter by an old membership from the part
    /// of a leader's log it was sent so far (#5040). Such a member is still
    /// copying: it does not lead, and follows the leader. An error means its
    /// core did not answer within `budget`.
    pub async fn replays_old_membership(
        &self,
        budget: std::time::Duration,
    ) -> anyhow::Result<bool> {
        let replayed = super::replayed_vote::ReplayedVote::of(&self.raft);
        tokio::time::timeout(budget, replayed.replays(&self.raft)).await?
    }

    /// The last entry this member holds of its group's log, applied or not
    /// (#4684). An error means its core did not answer within `budget`: how
    /// much it holds is unknown, which is not the same as nothing.
    ///
    /// Entries past the commit position count only while the leader they came
    /// from is a sole voter: it never truncates its log and may have
    /// acknowledged them before it could tell this member so. Any other group
    /// can still drop them. A stopped core can no longer apply what it only
    /// received, so it holds what it applied.
    ///
    /// With it, how far this member's first copy got (#4878): `None` once it
    /// held everything its leader had committed when it joined, or led the
    /// group itself. Never forgotten for this member, unless it stopped before
    /// it applied that much; a restart or another lineage hosts a new one.
    pub async fn received_copy(
        &self,
        budget: std::time::Duration,
    ) -> anyhow::Result<(Option<LogId>, Option<PartialCopy>)> {
        let (last, _) = self.received(budget).await?;
        let entries = super::first_copy::entries_through(last);
        self.first_copy.holds(self.is_recovering(), entries);
        let leader = self
            .raft
            .metrics()
            .borrow_watched()
            .vote
            .leader_id()
            .node_id;
        Ok((last, self.first_copy.partial(leader, entries)))
    }

    /// [`received_copy`](Self::received_copy), and the vote of the leader
    /// whose entries past the commit position count, unless this member is
    /// that leader and commits them itself.
    async fn received(
        &self,
        budget: std::time::Duration,
    ) -> anyhow::Result<(Option<LogId>, Option<crate::oraft::Vote>)> {
        let applied = || self.raft.metrics().borrow_watched().last_applied;
        if self.is_shutdown() {
            return Ok((applied(), None));
        }
        let me = self.raft.metrics().borrow_watched().id;
        let read = self.raft.with_raft_state(move |s| {
            let vote = *s.vote_ref();
            let ms = &s.membership_state;
            let sole_voter = |node: NodeId| {
                [ms.committed(), ms.effective()].into_iter().any(|m| {
                    m.membership()
                        .get_joint_config()
                        .iter()
                        .any(|voters| voters.len() == 1 && voters.contains(&node))
                })
            };
            let leader = vote.leader_id().node_id;
            let follows = leader != me && vote.is_committed() && sole_voter(leader);
            let whole_log = follows || sole_voter(me);
            // Stricter than `sole_voter`: during a hand-off this member may be
            // only one half of a joint membership, and still be copying from
            // the leader that is the other half (#4878). While it follows
            // another leader, a membership that names only this member may be
            // an old one from the part of the log it was sent so far.
            let halves = ms.effective().membership().get_joint_config();
            let own_group = leader == me
                && !halves.is_empty()
                && halves
                    .iter()
                    .all(|voters| voters.len() == 1 && voters.contains(&me));
            (
                s.local_committed().copied(),
                whole_log,
                follows.then_some(vote),
                own_group,
            )
        });
        let (committed, whole_log, vote, own_group) = match tokio::time::timeout(budget, read).await
        {
            Ok(Ok(read)) => read,
            // It stopped while it was asked.
            Ok(Err(_)) => (None, false, None, false),
            Err(_) => anyhow::bail!(
                "partition {}: the raft core did not report its log within {budget:?}",
                self.partition_id
            ),
        };
        if own_group {
            self.first_copy.led();
        }
        // The core publishes its log position before it takes a request, so
        // this is at least what it held when it was asked.
        let logged = self.raft.data_metrics().borrow_watched().last_log;
        Ok((
            committed.max(logged.filter(|_| whole_log)).max(applied()),
            vote,
        ))
    }

    /// Applies everything this member received
    /// ([`received_copy`](Self::received_copy)) to its engine, within
    /// `budget` (#4684). For a member about to seed a new lineage from its
    /// engine after its leader died: the last commit position a sole voter
    /// reached is lost with it, so this member commits what it holds itself,
    /// as the leader's next heartbeat would have.
    pub async fn apply_received(&self, budget: std::time::Duration) -> anyhow::Result<()> {
        let deadline = tokio::time::Instant::now() + budget;
        let (Some(target), vote) = self.received(budget).await? else {
            return Ok(());
        };
        let mut metrics = self.raft.metrics();
        if metrics.borrow_watched().last_applied >= Some(target) {
            return Ok(());
        }
        let apply = async {
            if let Some(vote) = vote {
                let answer = self
                    .raft
                    .append_entries(openraft::raft::AppendEntriesRequest {
                        vote,
                        prev_log_id: Some(target),
                        entries: Vec::new(),
                        leader_commit: Some(target),
                    })
                    .await?;
                anyhow::ensure!(
                    answer.is_ok(),
                    "partition {}: its log changed while it was applied: {answer:?}",
                    self.partition_id
                );
            }
            metrics
                .wait_until(|m| m.last_applied >= Some(target) || m.running_state.is_err())
                .await?
                .running_state
                .clone()?;
            Ok(())
        };
        tokio::time::timeout_at(deadline, apply)
            .await
            .map_err(|_| {
                anyhow::anyhow!(
                    "partition {}: the entries up to {target} are received but not applied yet",
                    self.partition_id
                )
            })?
    }

    /// Fails unless this member's Raft state is that of a fresh receiver: no log,
    /// a default vote, and nothing committed, applied or snapshotted.
    pub async fn ensure_fresh_receiver_state(&self) -> anyhow::Result<()> {
        let committed = self
            .raft
            .with_raft_state(|s| s.local_committed().copied())
            .await?;
        let m = self.raft.metrics().borrow_watched().clone();
        anyhow::ensure!(
            m.last_log_index.is_none()
                // openraft 0.10 seeds a fresh vote with this node's own id
                // (`term 0, node <self>`), not 0.9's all-zero default: fresh
                // means term 0 and uncommitted, whatever the node id.
                && m.vote.leader_id.term == 0
                && !m.vote.committed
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
    ///
    /// A Raft core that stopped (fatal `running_state`, or its metrics channel
    /// closed) can never become leader, so that is an `Err`, not a slow
    /// election that waits out the budget.
    pub async fn wait_for_self_leadership(
        &self,
        timeout: std::time::Duration,
    ) -> anyhow::Result<bool> {
        let mut metrics = self.raft.metrics();
        let deadline = std::time::Instant::now() + timeout;
        loop {
            {
                let m = metrics.borrow_watched();
                if let Err(fatal) = &m.running_state {
                    anyhow::bail!(
                        "raft core of partition {} stopped before self-election: {fatal}",
                        self.partition_id
                    );
                }
                if super::live_leader::named_leader(&m) == Some(self.node_id) {
                    return Ok(true);
                }
            }
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                return Ok(false);
            }
            // Wake on the next metrics change or when the budget lapses, whichever
            // comes first — no busy-poll.
            match tokio::time::timeout(remaining, metrics.changed()).await {
                Ok(Ok(())) => {}
                Ok(Err(_closed)) => anyhow::bail!(
                    "raft core of partition {} stopped before self-election",
                    self.partition_id
                ),
                Err(_elapsed) => {
                    return Ok(super::live_leader::named_leader(&metrics.borrow_watched())
                        == Some(self.node_id));
                }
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
        let r = retry_while_leader_log_uncommitted(|| {
            self.raft.add_learner(node_id, node.clone(), false)
        })
        .await;
        match r {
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
        let r = retry_while_leader_log_uncommitted(|| {
            self.raft.add_learner(node_id, node.clone(), true)
        })
        .await;
        match r {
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
        retry_while_leader_log_uncommitted(|| self.raft.change_membership(voters.clone(), true))
            .await
            .map(|_| ())
            .map_err(|e| anyhow::anyhow!("change_voters_to: {e}"))
    }

    /// The effective membership entry of this member: its log id, the voter sets
    /// (two while it is joint) and the learners. The log id is what a layout
    /// change names in [`change_membership_once`](Self::change_membership_once).
    /// It comes from the Raft core: the metrics can lack the entry of a change
    /// that has already answered. `None` once the core has stopped.
    pub async fn membership_entry(&self) -> Option<MembershipEntry> {
        self.raft
            .with_raft_state(|state| MembershipEntry::of(state.membership_state.effective()))
            .await
            .ok()
    }

    /// [`membership_entry`](Self::membership_entry), or `None` while that entry is
    /// not committed: another leader can still remove it.
    pub async fn committed_membership_entry(&self) -> Option<MembershipEntry> {
        // Both in one turn of the Raft core. The metrics do not have the second.
        self.raft
            .with_raft_state(|state| {
                let (now, committed) = (
                    state.membership_state.effective(),
                    state.membership_state.committed(),
                );
                (now.log_id() == committed.log_id()).then(|| {
                    MembershipEntry::of(&StoredMembership::new(
                        *now.log_id(),
                        now.membership().clone(),
                    ))
                })
            })
            .await
            .ok()
            .flatten()
    }

    /// Appends **one** membership entry, and only while `expected` is the
    /// effective one (ADR 0076 section 3). A layout change runs the joint and
    /// the final phase as two of these, never as
    /// [`change_voters_to`](Self::change_voters_to) or openraft's
    /// `change_membership_if`: both append the final entry in the same call, so a
    /// caller stopped between the two phases could go on after the change was
    /// cancelled. Returns the new entry once it is committed.
    pub async fn change_membership_once(
        &self,
        change: MembershipStep,
        expected: LogId,
    ) -> Result<LogId, MembershipStepError> {
        use openraft::error::{ClientWriteError, RaftError};
        use openraft::errors::PreconditionFailed;
        use openraft::raft::Precondition;
        let other = |e: String| MembershipStepError::Other(e);
        let effective = self
            .raft
            .with_raft_state(|state| StoredMembership::clone(state.membership_state.effective()))
            .await
            .map_err(|e| other(e.to_string()))?;
        if *effective.log_id() != Some(expected) {
            return Err(MembershipStepError::Moved);
        }
        let next = change.apply(effective.membership()).map_err(other)?;
        // The core compares `expected` again in the turn that appends the entry.
        let appended = retry_while_leader_log_uncommitted(|| {
            let expected = Precondition::LastMembershipLogId {
                last_membership_log_id: Some(expected),
            };
            self.raft
                .append_membership(next.clone(), EntryPayload::Blank, [expected])
        });
        match appended.await {
            Ok(done) => Ok(done.log_id),
            Err(RaftError::APIError(ClientWriteError::PreconditionFailed(
                PreconditionFailed::LastMembershipLogIdMismatch { .. },
            ))) => Err(MembershipStepError::Moved),
            Err(e) => Err(other(e.to_string())),
        }
    }

    /// The replication lag (in log entries) of learner/voter `node_id` behind
    /// this leader's last log index, or `None` if we are not the leader or have
    /// no replication record for `node_id` yet. Used by the hand-off to poll a
    /// learner toward zero lag before promoting it to voter. Cheap: reads the
    /// openraft metrics watch.
    pub fn replication_lag(&self, node_id: NodeId) -> Option<u64> {
        let metrics = self.raft.metrics();
        let m = metrics.borrow_watched();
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
        let m = metrics.borrow_watched();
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

    /// Whether the latest Raft RPC this member sent to `node_id` failed: the
    /// target is unreachable or refuses this lineage. Unlike the matched log
    /// id in the metrics, it does not outlive the target's agreement (#4104).
    pub fn last_rpc_failed(&self, node_id: NodeId) -> bool {
        self.failed_targets.contains(node_id)
    }

    /// Replicates `command` (stamped with `now`) through the Raft log and applies
    /// it once committed, returning the events it produced. At RF=1 this commits
    /// as soon as the local log write lands. Routed through the per-partition
    /// [`Batcher`], so a flood of concurrent proposes coalesces into batched
    /// entries; a lone proposer forms a batch of one.
    pub async fn propose(&self, command: Command, now: u64) -> anyhow::Result<Arc<Vec<Event>>> {
        Ok(self.propose_result_ref(command, now, None).await?.events)
    }

    /// Whether the batcher would stamp the disk-pressure start-admission
    /// shed (#2277) on an engine-start entry proposed now — the exact
    /// predicate it uses ([`start_admission_shed_gate`]), so the tick can skip
    /// proposing `TriggerTimers` whose only due work is held start timers.
    pub async fn start_admission_shed_active(&self) -> bool {
        let (raft, transport) = self.batcher.gate();
        start_admission_shed_gate(raft, transport).await
    }

    /// Whether the batcher would stamp `feature`'s capability envelope on an
    /// entry proposed now — the exact predicate it uses (#1986), so a caller
    /// proposing an entry only to activate a capability never proposes one the
    /// batcher then leaves unstamped (a perpetual no-op proposal loop).
    pub async fn capability_gate_open(&self, feature: &'static str) -> bool {
        let (raft, transport) = self.batcher.gate();
        cluster_capability_gate(raft, transport, feature).await
    }

    /// Whether an entry proposed now would activate a capability through
    /// the generic one-way latch (#4237): the exact decision the batcher
    /// makes for the entry, so an idle partition proposing one only to
    /// record the latch never loops on an entry that records nothing.
    pub async fn capability_activation_pending(&self) -> bool {
        let (raft, transport) = self.batcher.gate();
        LatchableGates::gather(raft, transport, &self.sm_engine)
            .await
            .activation_due()
    }

    /// The LIVE verdict of `feature`'s latchable gate (#4237): what the
    /// batcher asks until the partition latches the capability.
    pub async fn live_latchable_gate_open(&self, feature: &'static str) -> bool {
        let (raft, transport) = self.batcher.gate();
        live_latchable_gate(raft, transport, feature).await
    }

    /// The verdict the batcher would give `feature`'s latchable gate for an
    /// entry proposed now (#4237): open once the partition latched it, else
    /// the live gate.
    pub async fn latchable_gate_open(&self, feature: &str) -> bool {
        let (raft, transport) = self.batcher.gate();
        LatchableGates::gather(raft, transport, &self.sm_engine)
            .await
            .open(feature)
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
            .submit(command, now, operation_reference, caller, None)
            .await
    }

    /// [`propose_result`](Self::propose_result) for a command decided on state
    /// read in leadership term `term` (#4902). Refused with the retryable
    /// [`ProposeError::Leader`] once that term ended, even when this node leads
    /// again: another leader may have changed the state in between.
    pub async fn propose_result_in_term(
        &self,
        command: Command,
        now: u64,
        term: u64,
    ) -> Result<ReplicatedItem, ProposeError> {
        self.batcher
            .submit(command, now, None, crate::caller::current(), Some(term))
            .await
    }

    /// Whether this partition's Raft core has entered `Shutdown` — it has
    /// terminated (e.g. on an unrecoverable storage error) and no longer applies
    /// committed entries, so every instance/job routed here is stranded. A healthy
    /// partition is `Learner`/`Follower`/`Candidate`/`Leader`; only a dead one is
    /// `Shutdown`. Read on-demand from the openraft metrics watch (cheap borrow).
    pub fn is_shutdown(&self) -> bool {
        self.raft.metrics().borrow_watched().state == openraft::ServerState::Shutdown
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

    /// TEST-ONLY: asks for an election as the partition itself does, whoever
    /// leads.
    #[cfg(test)]
    pub(crate) fn request_election_for_test(&self) {
        self.elections.trigger();
    }

    /// TEST-ONLY: takes the leadership from this member with a higher vote of
    /// member `by`. The lease of a sole voter never runs out, so the vote says
    /// that this leader hands over to it. The caller keeps the member from
    /// electing itself again (`runtime_config().elect(false)`).
    #[cfg(any(test, feature = "test-hooks"))]
    pub async fn depose_for_test(&self, by: u64) -> anyhow::Result<()> {
        let (vote, last) = {
            let metrics = self.raft.metrics();
            let m = metrics.borrow_watched();
            (m.vote, m.last_log_index.unwrap_or(0))
        };
        let term = vote.leader_id.term + 1;
        let ahead = openraft::LogId::new(crate::oraft::leader_id(term, by), last + 1_000);
        let mut request =
            openraft::raft::VoteRequest::new(openraft::Vote::new(term, by), Some(ahead));
        request.leadership_transfer_from = Some(vote);
        self.raft.vote(request).await?;
        self.raft
            .wait(Some(std::time::Duration::from_secs(10)))
            .metrics(|m| super::live_leader::named_leader(m).is_none(), "deposed")
            .await?;
        Ok(())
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
    /// 2. Close the member's snapshot files (#4497, #4828): openraft receives and
    ///    sends snapshots on tasks it does not join, outside the lifecycle lock,
    ///    so a started read or write is drained and every later one is refused.
    /// 3. Take the engine's lifecycle lock EXCLUSIVE (steps 2 and 3 share the
    ///    [`RETIRE_DRAIN_BOUND`]). Acquiring it retires this member's epoch and
    ///    waits until no shared holder is in flight; any operation that starts
    ///    later is refused before it touches the engine or the snapshot dir.
    /// 4. For a VOLATILE member (no durable log dir), remove its temp snapshot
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
    ///
    /// Also closes the durable log (#4684): what it still deferred is flushed
    /// and its background flusher joined. No file in the member directory is open
    /// afterwards (#4828), so the caller may move, replace or reopen it.
    pub async fn retire_within(
        &self,
        bound: std::time::Duration,
    ) -> std::io::Result<LifecycleExclusive> {
        let exclusive = self.shut_down_and_drain(bound).await?;
        if let Some(flusher) = self.log_flusher.clone() {
            tokio::task::spawn_blocking(move || flusher.flush_and_close())
                .await
                .map_err(std::io::Error::other)??;
        }
        Ok(exclusive)
    }

    /// Shuts the core down and joins its state-machine work; the durable log
    /// stays open.
    async fn shut_down_and_drain(
        &self,
        bound: std::time::Duration,
    ) -> std::io::Result<LifecycleExclusive> {
        self.orphan_stop.stop();
        self.raft.shutdown().await.ok();
        let gate = self.sm_halt.snapshot_gate();
        let drain = async {
            // Snapshots are received and sent on openraft's own tasks, outside
            // the lifecycle lock: drain and close their files first.
            tokio::task::spawn_blocking(move || gate.close())
                .await
                .map_err(std::io::Error::other)?;
            Ok::<_, std::io::Error>(self.sm_engine.lifecycle_exclusive().await)
        };
        let Ok(exclusive) = tokio::time::timeout(bound, drain).await else {
            if self.sm_volatile_snap {
                tracing::warn!(
                    target: super::LOG_TARGET,
                    partition = self.partition_id,
                    dir = ?self.sm_snapshot_dir,
                    "raft: retiring a member with state-machine work still in flight past the \
                     drain bound; leaving its volatile snapshot dir for the next boot's \
                     orphan sweep (#1473)"
                );
            }
            return Err(std::io::Error::other(format!(
                "raft: partition {} still has state-machine work (apply / snapshot build / \
                 install / snapshot receive) in flight {}ms after retirement; refusing \
                 to rebuild over it yet (#1473)",
                self.partition_id,
                bound.as_millis(),
            )));
        };
        let exclusive = exclusive?;
        if self.sm_volatile_snap {
            let _ = std::fs::remove_dir_all(&self.sm_snapshot_dir);
        }
        Ok(exclusive)
    }

    /// Crashes this member with a JOINED shutdown (#4497): nothing it started
    /// can publish into its directory after this returns.
    ///
    /// Halts the state machine first, so an install that has not published
    /// yet (including one parked on an [`InstallBarrier`](super::InstallBarrier))
    /// refuses to publish, then drains the member like
    /// [`retire`](Self::retire), which shuts the core down, drains and refuses
    /// received snapshot chunk writes, and joins every apply, detached snapshot build and install through the
    /// engine lifecycle lock. A durable directory is left
    /// exactly as the crash found it.
    pub async fn crash(&self) -> std::io::Result<()> {
        // Halt under the snapshot publication lock: an install already inside
        // the publication critical section finishes first, and every later one
        // observes the halt once it takes the lock.
        {
            let _publish = self.sm_engine.snapshot_publish_lock().await;
            self.sm_halt.halt();
        }
        let retired = self.shut_down_and_drain(RETIRE_DRAIN_BOUND).await.map(drop);
        // Unlike a retirement, a crash flushes nothing. Stop and join the
        // durable log flusher, so it can never persist this member's
        // `state.json` over a successor's reopened directory.
        if let Some(flusher) = self.log_flusher.clone() {
            tokio::task::spawn_blocking(move || flusher.stop_and_join())
                .await
                .map_err(std::io::Error::other)?;
        }
        retired
    }

    /// TEST-ONLY (#4684): whether the durable log is fenced against writes.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn log_is_closed(&self) -> bool {
        self.log_flusher.as_ref().is_some_and(|f| f.is_stopped())
    }

    /// TEST-ONLY (#4828): one more owner of the durable log, as a replication
    /// task that outlives the shutdown is.
    #[cfg(test)]
    pub(super) fn log_owner_for_test(&self) -> Option<Arc<dyn std::any::Any + Send + Sync>> {
        self.log_flusher.as_ref()?.owner_for_test()
    }

    /// TEST-ONLY (#4497): arms a one-shot barrier this member's next snapshot
    /// install reaches after deserializing the body and before publishing it.
    /// [`crash`](Self::crash) releases a parked install into a refusal.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn arm_install_barrier_for_test(&self, barrier: super::InstallBarrier) {
        self.sm_halt.arm_install_barrier(barrier);
    }

    /// The engine actor this member's state machine drives (#1473).
    pub fn sm_engine(&self) -> &DeepthiHandle {
        &self.sm_engine
    }

    /// Whether this member's lifecycle epoch has been retired.
    pub fn is_retired(&self) -> bool {
        self.sm_engine.lifecycle_epoch() != self.sm_epoch
    }

    /// Test-only: the gate that owns this member's open snapshot files.
    #[cfg(test)]
    pub(crate) fn snapshot_gate(&self) -> Arc<super::halt::SnapshotGate> {
        self.sm_halt.snapshot_gate()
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

    /// Whether this member's log (and snapshot) are crash-durable, i.e. it
    /// was built over a log directory. A fresh receiver is volatile: a
    /// shutdown loses its log, so a recovery has nothing of it to resume.
    pub fn has_durable_log(&self) -> bool {
        !self.sm_volatile_snap
    }

    /// This partition's live (non-purged) Raft log byte footprint. `0` for a
    /// volatile (in-memory-log) partition. Read by the compaction governor.
    pub fn log_bytes(&self) -> i64 {
        self.log_bytes.load(Ordering::Relaxed)
    }

    /// The membership this member last APPLIED. Applied implies committed, so
    /// unlike the metrics' `membership_config` (the EFFECTIVE one) it is never
    /// a merely appended entry, and a later uncommitted one does not hide it.
    /// Readable after a core shutdown.
    pub fn applied_membership(&self) -> StoredMembership {
        self.sm_meta
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .last_membership()
            .clone()
    }

    /// Whether this group's committed membership is a JOINT config (more than one
    /// voter set) — the transient two-config state openraft passes through during
    /// `change_membership`. A hand-off that fails while joint means the transfer
    /// may be half-applied (needs a quorum of BOTH sets), so the requester must not
    /// fall back to forming a competing group. Read from the metrics watch.
    pub fn in_joint_config(&self) -> bool {
        let metrics = self.raft.metrics();
        let m = metrics.borrow_watched();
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
        //
        // A sole voter that leads is the exception: nothing can keep its log
        // from committing, and openraft reports it leader before its first
        // entry commits. Taking the committed index then would find nothing to
        // compact, and a promotion would be stamped without the snapshot that
        // alone holds its baseline (#4156).
        let me = self.node_id;
        let committed = self
            .raft
            .with_raft_state(move |st| {
                let vote = st.vote_ref();
                let leads = vote.committed && vote.leader_id.node_id == me;
                let membership = st.membership_state.effective().membership();
                let alone = membership.voter_ids().eq([me]);
                let target = if leads && alone {
                    st.log_ids.last()
                } else {
                    st.local_committed()
                };
                target.map(|l| l.index).unwrap_or(0)
            })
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
        //
        // Trigger again on every pass (#5061): the core ignores a trigger while
        // it is building, and a build counts as published before the core hears
        // that it finished. A single trigger sent in between is lost, and the
        // build waited for here would never start. Nor is a new build enough to
        // stop: one that was already running can have captured an index below
        // `applied`.
        let builds_before = self.published_builds.load(Ordering::SeqCst);
        while self.published_builds.load(Ordering::SeqCst) <= builds_before
            || self.compaction_indices().1 < applied
        {
            if std::time::Instant::now() >= deadline {
                return Err(format!(
                    "a fresh snapshot at index {applied} was not published in time"
                ));
            }
            self.raft
                .trigger()
                .snapshot()
                .await
                .map_err(|e| format!("trigger snapshot: {e}"))?;
            #[cfg(test)]
            self.compaction_triggers.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        self.raft
            .trigger()
            .purge_log(applied)
            .await
            .map_err(|e| format!("purge log: {e}"))?;
        loop {
            let purged = self.raft.metrics().borrow_watched().purged.map(|l| l.index);
            if purged.is_some_and(|p| p >= applied) {
                return Ok(applied);
            }
            if std::time::Instant::now() >= deadline {
                return Err(format!("log purge did not reach index {applied} in time"));
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    /// Starts a new snapshot when the newest one names other voters than the
    /// committed membership, i.e. predates the hand-off that made this node the
    /// leader (#4854): the previous leader refuses it
    /// ([`crate::lineage_guard`]). Only queues the build, so it is cheap to
    /// call on every recovery tick. Best effort: it gives up when the raft core
    /// does not answer within `budget`, and the next tick asks again.
    pub async fn refresh_superseded_snapshot(&self, budget: std::time::Duration) {
        let read = self.raft.with_raft_state(|st| {
            let carried: Vec<NodeId> = st
                .snapshot_meta
                .last_membership
                .membership()
                .voter_ids()
                .collect();
            let committed: Vec<NodeId> = st
                .membership_state
                .committed()
                .membership()
                .voter_ids()
                .collect();
            crate::lineage_guard::snapshot_is_superseded(&carried, &committed)
        });
        let superseded = matches!(tokio::time::timeout(budget, read).await, Ok(Ok(true)));
        if superseded && let Err(e) = self.raft.trigger().snapshot().await {
            tracing::warn!("cannot replace a snapshot from before a hand-off: {e}");
        }
    }

    /// Applied-log index and the index the last local snapshot covers, for the
    /// compaction governor. `unsnapshotted = last_applied − snapshot` is the log
    /// tail a snapshot would compact away.
    /// Live log bytes above the current snapshot: the part of the retained log
    /// a snapshot would compact. The compaction governor's byte trigger reads
    /// this, not [`log_bytes`](Self::log_bytes), so the retained,
    /// already-snapshotted window never re-triggers a snapshot (#3404).
    pub(super) fn unsnapshotted_log_bytes(&self) -> i64 {
        let snapshot = self
            .raft
            .metrics()
            .borrow_watched()
            .snapshot
            .map(|l| l.index);
        self.log_probe.bytes_after(snapshot)
    }

    pub(super) fn compaction_indices(&self) -> (u64, u64) {
        let metrics = self.raft.metrics();
        let m = metrics.borrow_watched();
        let last_applied = m.last_applied.map(|l| l.index).unwrap_or(0);
        let snapshot = m.snapshot.map(|l| l.index).unwrap_or(0);
        (last_applied, snapshot)
    }
}

/// Starts the Raft core on the heap. `openraft::Raft::new` keeps the network,
/// the log store and the state machine inline in its future, about 100 KiB in a
/// debug build, and it runs at the end of the promotion and hand-off call
/// chains, where a worker thread's 2 MiB stack is already deep.
/// `copy`: where a log on disk keeps the evidence of an unfinished copy (#5131).
async fn start_raft<LS>(
    node_id: NodeId,
    mut config: Arc<openraft::Config>,
    network: PartitionNetwork,
    mut log_store: LS,
    copy: Option<crate::raft_logstore::CopyEvidenceFile>,
    mut state_machine: Arc<PartitionStateMachine>,
) -> anyhow::Result<openraft::Raft<RaftConfig, Arc<PartitionStateMachine>>>
where
    LS: openraft::storage::RaftLogStorage<RaftConfig>,
{
    let vote = log_store.get_log_reader().await.read_vote().await?;
    let (applied, _) = state_machine.applied_state().await?;
    if let Some(floor) = vote_covering_applied(vote, applied) {
        log_store.save_vote(&floor).await?;
    }
    // The core may elect as soon as it runs, so a member whose log may be an
    // unfinished copy starts with its elections off.
    let hold_elections = config.enable_elect && copy.as_ref().is_some_and(|c| c.read().is_some());
    if hold_elections {
        Arc::make_mut(&mut config).enable_elect = false;
    }
    let voters = network.voter_probe();
    let raft = Box::pin(openraft::Raft::new(
        node_id,
        config,
        network,
        log_store,
        state_machine,
    ))
    .await?;
    if let Some(copy) = copy {
        super::replayed_vote::ReplayedVote::of(&raft)
            .resume(&raft, copy, hold_elections)
            .await?;
    }
    super::resume_leadership::spawn(&raft, vote, voters);
    Ok(raft)
}

/// The vote to save before a member starts, when the stored one is older than
/// the leader of the last entry it applied (#4156). The engine journal outlives
/// a lost log directory, and the vote is lost with the log. Without this the
/// member could campaign in a term whose entries it already applied, and give
/// their log ids to other commands. The vote is not committed: the member knows
/// that this leader existed, not that it still leads.
pub(super) fn vote_covering_applied(vote: Option<Vote>, applied: Option<LogId>) -> Option<Vote> {
    let leader = *applied?.committed_leader_id();
    let covered = vote
        .is_some_and(|v| (v.leader_id.term, v.leader_id.node_id) >= (leader.term, leader.node_id));
    (!covered).then(|| Vote::new(leader.term, leader.node_id))
}

/// The partition's log retention: [`log_retention_for`], or the test override.
fn partition_log_retention(partition_id: u64, backing: LogBacking) -> LogRetention {
    #[cfg(test)]
    if let Some(retention) = test_log_retention(partition_id) {
        return retention;
    }
    #[cfg(not(test))]
    let _ = partition_id;
    log_retention_for(backing)
}

/// The partition's openraft config: [`raft_config`], plus the test-only
/// election switch.
fn partition_raft_config(retention: LogRetention) -> openraft::Config {
    #[allow(unused_mut, reason = "mutated only by the test-only election switch")]
    let mut config = raft_config(retention);
    #[cfg(test)]
    if TEST_DISABLE_ELECTIONS.with(std::cell::Cell::get) {
        config.enable_elect = false;
    }
    config
}

/// Test-only per-partition log-retention override, keyed by partition id so a
/// test that shrinks the window cannot leak it into a concurrently running test
/// on another partition id.
#[cfg(test)]
static TEST_LOG_RETENTION: std::sync::Mutex<BTreeMap<u64, LogRetention>> =
    std::sync::Mutex::new(BTreeMap::new());

#[cfg(test)]
pub(crate) fn set_test_log_retention(partition_id: u64, retention: Option<LogRetention>) {
    let mut map = TEST_LOG_RETENTION.lock().unwrap_or_else(|e| e.into_inner());
    match retention {
        Some(r) => {
            map.insert(partition_id, r);
        }
        None => {
            map.remove(&partition_id);
        }
    }
}

#[cfg(test)]
fn test_log_retention(partition_id: u64) -> Option<LogRetention> {
    TEST_LOG_RETENTION
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&partition_id)
        .copied()
}

#[cfg(test)]
thread_local! {
    /// Test-only switch: a partition bootstrapped on this thread while it is set
    /// gets `enable_elect = false` from construction, so a sole effective voter
    /// cannot elect itself (openraft elects a sole voter at once) and commit an
    /// entry a test means to keep uncommitted.
    pub(crate) static TEST_DISABLE_ELECTIONS: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}
