//! `ServerImpl` glue of the leader-durable lineage gate (#4684): what this
//! node holds, what its peers say they hold, and what it does about it. The
//! decision is [`crate::lineage_gate`], the directory protocol
//! [`crate::self_promotion`].

use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use nano_falcon_protocol::LineageSeal;
use openraft::async_runtime::WatchReceiver as _;
use serde::{Deserialize, Serialize};

use crate::deepthi::DeepthiHandle;
use crate::lineage_gate::{History, LineageVerdict, PeerLineage, decide, may_lack_work};
use crate::observer_hand_back_durable::{ObserverCopy, decide_observer_copy};
use crate::raft::{HeldPartition, PartialCopy, RaftPartition};
use crate::self_promotion::{self, GaveUp, LocalKind, LocalLineage};
use crate::{P0Hosting, RebuildEngineMode, ReplicationMode, ServerImpl};

/// How long one peer may take to report. A slower one counts as silent.
const REPORT_BUDGET: Duration = Duration::from_secs(1);
/// How long boot waits for peers that are still reading their disks before it
/// leaves the rest to the recovery tick.
const BOOT_WAIT: Duration = Duration::from_secs(10);
/// How long a hosted member's raft core may take to answer, e.g. how much of the
/// log it received. Shorter than [`REPORT_BUDGET`], so the report still arrives
/// without it.
pub(crate) const RECEIVED_BUDGET: Duration = Duration::from_millis(500);
/// How long one attempt to apply the received log before a promotion may take.
/// The recovery tick tries again.
const APPLY_BUDGET: Duration = Duration::from_secs(5);
/// How long a peer that is connected but does not answer, or does not know how
/// much it holds, is waited for. After
/// that it counts as dead, so a hung node does not keep a partition down.
const SILENCE_BUDGET: Duration = Duration::from_secs(10);

/// The gate's state on this node.
#[derive(Default)]
pub(crate) struct LineageState {
    /// What the disk held at boot, kept current by later promotions.
    disk: Mutex<HashMap<u64, LocalLineage>>,
    /// Partitions this node does not host yet, and why.
    held: Mutex<HashMap<u64, String>>,
    /// Leaderless partitions this node hosts but does not take over, and why.
    declined: Mutex<HashMap<u64, String>>,
    /// The epoch of the lineage this node follows, as its leader reported it.
    followed: Mutex<HashMap<u64, u64>>,
    /// Whose lineage each receiver holds, as first reported for that member.
    received_from: Mutex<HashMap<u64, ReceivedFrom>>,
    /// The epoch at which a hand-off gave this node each partition's log, and
    /// the lineage that log continues (#4734).
    pub(crate) handed_over: Mutex<HashMap<u64, (u64, nano_falcon_protocol::PromotionLineage)>>,
    /// What the lineage gave up that this node's receiver was built for: a
    /// promotion of this node continues it.
    followed_gave_up: Mutex<HashMap<u64, FollowedLoss>>,
    /// The last epoch a returning voter reserved for each partition this
    /// promoted observer hands back (#5244).
    pub(crate) hand_back_reservations:
        Mutex<HashMap<u64, crate::observer_hand_back::HandBackReservation>>,
    /// The promotion epoch this observer gave up for each partition whose
    /// committed membership showed that the vote moved to a voter (#5244).
    /// Written and read with the promotion register's lock held, taken first.
    pub(crate) moved_votes: Mutex<HashMap<u64, u64>>,
    /// Promotions from their reservation until their lineage is durable.
    promotions: Mutex<HashMap<u64, Promotion>>,
    /// The epoch each led lineage is durably stamped with.
    stamped: Mutex<HashMap<u64, u64>>,
    /// Partitions whose disk was read before their first member was hosted.
    read: Mutex<HashSet<u64>>,
    /// Per partition, what the leader asked last said
    /// ([`ServerImpl::learn_what_was_given_up`]). Without an answer about the
    /// lineage to follow, the copy is kept whatever the epochs are (#5109).
    answered: Mutex<HashMap<u64, Answer>>,
    /// Connected peers that do not say how much they hold, and since when.
    unanswered: Mutex<HashMap<u32, tokio::time::Instant>>,
    disk_read: AtomicBool,
    peers_settled: AtomicBool,
}

/// A promotion of one partition on this node, from the moment it is reserved
/// until its seed snapshot and its stamp are committed
/// ([`ServerImpl::settle_durable_lineage`]). Everything that must not happen
/// in between is derived from it: proposals stay held, on every member that is
/// installed meanwhile ([`ServerImpl::install_member`]) and on every path that
/// ends another hold ([`ServerImpl::release_proposals_unless_forming`]), peers
/// are told that a lineage is forming
/// ([`ServerImpl::replica_lineage_report`]), and none is announced. On disk it is the intent [`self_promotion::begin`] writes.
#[derive(Clone, Copy, Debug, Default)]
struct Promotion {
    /// `false`: the attempt was aborted; only `carried` is still of use.
    attempting: bool,
    /// Its new member is installed, so it goes on, whoever triggers the
    /// election.
    installed: bool,
    /// The history the new lineage carries over, once the predecessor that
    /// held it is being retired: the engine still has it.
    carried: Option<History>,
    /// The promotion register when the attempt was reserved.
    register: Option<(u64, u64)>,
    /// The copy it starts from may lack work ([`may_lack_work`]). Stays set
    /// while the attempt is retried from what it carries.
    gives_up: bool,
}

/// This node wins the ranking for a partition.
struct Outranks {
    /// With a copy that may lack work a returning node holds.
    gives_up: bool,
}

/// The lineage `member` receives. A leader that starts another one announces it,
/// and that installs another member.
struct ReceivedFrom {
    member: std::sync::Weak<RaftPartition>,
    leader: u64,
    epoch: u64,
}

/// What the lineage a receiver follows gave up.
#[derive(Clone, Copy, Debug)]
struct FollowedLoss {
    gave_up: GaveUp,
    /// When the receiver was installed: what a leader reported before that is
    /// about whatever this node followed then.
    since: tokio::time::Instant,
}

/// A lineage as the promotion register names it: the epoch, and who leads it.
/// The epoch alone does not tell: of two leaders that claim the same one, the
/// lower id replaces the other ([`crate::fence::wins`]).
pub(crate) type LedLineage = (u64, u64);

/// The [`LedLineage`] nobody can speak for.
const NO_LINEAGE: LedLineage = (u64::MAX, crate::fence::NO_LEADER);

/// What the leader of `lineage` said that it gave up. Not whether the copy here
/// may go: entries can still arrive in it after the answer.
#[derive(Clone, Copy, Debug)]
struct Answer {
    lineage: LedLineage,
    gave_up: GaveUp,
}

/// The one lineage that a recovery installs an empty receiver of. Each of
/// `named` says whom this node follows, and at which epoch if it knows it; the
/// first known epoch counts. [`NO_LINEAGE`] when none names another node or an
/// epoch, or when they name different leaders: then nobody can say that the
/// copy here may go (#5109).
fn followed_lineage(named: &[(Option<u64>, Option<u64>)], me: u64) -> LedLineage {
    let mut leader = None;
    let mut epoch = None;
    for &(names, at) in named {
        let Some(names) = names.filter(|&n| n != me && n != crate::fence::NO_LEADER) else {
            continue;
        };
        if *leader.get_or_insert(names) != names {
            return NO_LINEAGE;
        }
        epoch = epoch.or(at);
    }
    epoch.zip(leader).unwrap_or(NO_LINEAGE)
}

/// Whether `copy` holds, or may hold, entries that a lineage which `gave_up`
/// began without (#5100): then it is kept, whatever the epochs are.
fn left_out(copy: &LocalLineage, gave_up: GaveUp) -> bool {
    copy.history.entries > 0
        && match gave_up {
            GaveUp::Nothing => false,
            GaveUp::Unknown => true,
            GaveUp::Lost(_) => copy.gave_up != gave_up,
        }
}

fn locked<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// One partition in a peer's report.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
struct ReportedReplica {
    leads: bool,
    /// It is promoting itself, and a restart would still undo that: nobody may
    /// follow it yet, and nobody may lead beside it.
    #[serde(default)]
    forming: bool,
    /// What it received, applied or not. Absent while it does not know.
    history: Option<History>,
    /// It led that history, or held everything its leader had committed when
    /// it joined (#4878). A peer that predates this does not say.
    #[serde(default)]
    caught_up: bool,
    /// The operator told it to give up what only a silent peer holds. That
    /// takes a restart, which drops a partial copy, so a node that still has
    /// one acts on this instead of a restart of its own (#4878).
    #[serde(default)]
    gives_up_silent: bool,
    /// What the lineage it holds gave up, so the peer that held it keeps its
    /// own copy (#5100). A peer that predates this does not say.
    #[serde(default)]
    gave_up: GaveUp,
}

/// What this node holds of a partition.
#[derive(Clone, Copy, Debug)]
struct LocalCopy {
    history: History,
    /// How far its first copy got, while that is not complete (#4878).
    partial: Option<PartialCopy>,
}

/// The body of a `ReplicaLineage` answer. `partitions` is absent until the
/// peer has read its disk.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct Report {
    partitions: Option<HashMap<u64, ReportedReplica>>,
}

/// What every peer reported in one pass.
#[derive(Default)]
pub(crate) struct LineageView {
    reports: HashMap<u32, Report>,
    /// Peers that answer but predate the report.
    legacy: Vec<u32>,
    /// Peers that are connected and may still report.
    unanswered: Vec<u32>,
    /// When the peers were asked.
    asked: Option<tokio::time::Instant>,
}

impl Report {
    /// What the lineage at `epoch` gave up, which the peer is said to lead.
    /// Unknown when it does not lead exactly that one (any more).
    fn loss_of(&self, p: u64, epoch: u64) -> GaveUp {
        self.partitions
            .as_ref()
            .and_then(|parts| parts.get(&p))
            .filter(|r| r.leads && !r.forming)
            .filter(|r| r.history.is_some_and(|h| h.epoch == epoch))
            .map_or(GaveUp::Unknown, |r| r.gave_up)
    }

    /// Whether the peer does not know how much it holds of some partition.
    fn unsure(&self) -> bool {
        self.partitions
            .iter()
            .flat_map(HashMap::values)
            .any(|r| r.history.is_none())
    }

    /// Counts what it does not know as unknown for good: no longer waited for.
    fn forget_unsure(&mut self) {
        if let Some(partitions) = &mut self.partitions {
            partitions.retain(|_, r| r.history.is_some());
        }
    }
}

/// One peer's answer to a `ReplicaLineage` request.
enum LineageAnswer {
    Report(Report),
    /// It predates the request.
    Legacy,
    /// It is connected, but gave no usable answer.
    Unanswered,
    Unreachable,
}

impl LineageView {
    fn of(&self, node: u32, p: u64) -> PeerLineage {
        let Some(report) = self.reports.get(&node) else {
            return if self.unanswered.contains(&node) {
                PeerLineage::Pending
            } else {
                PeerLineage::Unknown
            };
        };
        let Some(partitions) = &report.partitions else {
            return PeerLineage::Pending;
        };
        // It could not read its own copy.
        let Some(replica) = partitions.get(&p) else {
            return PeerLineage::Unknown;
        };
        match replica.history {
            _ if replica.forming => PeerLineage::Pending,
            None => PeerLineage::Pending,
            Some(history) if replica.leads => PeerLineage::Leads(history),
            Some(history) if history.entries == 0 => PeerLineage::Empty,
            Some(history) if replica.caught_up => PeerLineage::Holds(history),
            Some(history) => PeerLineage::HoldsPart(history),
        }
    }

    /// Whether a replica of `p` that answers was told by the operator to give
    /// up what only a silent peer holds.
    fn silent_given_up(&self, p: u64) -> bool {
        self.reports
            .values()
            .filter_map(|r| r.partitions.as_ref()?.get(&p))
            .any(|r| r.gives_up_silent)
    }

    /// [`Report::loss_of`] of `node`'s report.
    fn loss_of(&self, node: u32, p: u64, epoch: u64) -> GaveUp {
        self.reports
            .get(&node)
            .map_or(GaveUp::Unknown, |r| r.loss_of(p, epoch))
    }

    /// Whether `node` may still be promoting itself for `p`.
    fn may_be_forming(&self, node: u32, p: u64) -> bool {
        match self.reports.get(&node) {
            Some(report) => report
                .partitions
                .as_ref()
                .and_then(|parts| parts.get(&p))
                .is_some_and(|r| r.forming),
            None => self.unanswered.contains(&node),
        }
    }

    /// Whether `node`, which this node believes leads `p`, still does. A peer
    /// that predates the report is taken at its word, and so is one that did
    /// not answer: whether it is reachable decides then.
    pub(crate) fn still_leads(&self, node: u32, p: u64) -> bool {
        self.reports
            .get(&node)
            .and_then(|r| r.partitions.as_ref())
            .is_none_or(|parts| parts.get(&p).is_some_and(|r| r.leads))
    }
}

#[cfg(test)]
impl LineageView {
    /// The view after `node` answered with `report` (the JSON it serves).
    pub(crate) fn with_report(mut self, node: u32, report: serde_json::Value) -> Self {
        let report = serde_json::from_value(report).expect("a report");
        self.reports.insert(node, report);
        self
    }
}

/// Closes a member that was built but never installed: no later rebuild finds
/// it to retire, and whoever holds the rebuild lock next replaces its
/// directory (#4684).
pub(crate) async fn retire_uninstalled_member(part: &RaftPartition) {
    if let Err(e) = part.retire().await {
        tracing::error!(
            partition = part.partition_id,
            "raft: retiring a member that was never installed: {e}"
        );
    }
}

#[cfg(test)]
impl ServerImpl {
    /// As after a boot from an empty directory, once a leader sent its copy and
    /// before it said what its lineage gave up.
    pub(crate) fn received_onto_an_empty_disk(&self, p: u64) {
        let empty = LocalLineage {
            history: History::default(),
            kind: LocalKind::Original,
            gave_up: GaveUp::Nothing,
        };
        locked(&self.lineage.disk).insert(p, empty);
        locked(&self.lineage.followed_gave_up).remove(&p);
    }

    /// Forgets what a process restart forgets of the lineage gate.
    pub(crate) fn restart_lineage_gate(&self) {
        let l = &self.lineage;
        locked(&l.disk).clear();
        locked(&l.held).clear();
        locked(&l.declined).clear();
        locked(&l.followed).clear();
        locked(&l.received_from).clear();
        locked(&l.followed_gave_up).clear();
        locked(&l.promotions).clear();
        locked(&l.stamped).clear();
        locked(&l.answered).clear();
        locked(&l.read).clear();
        l.disk_read.store(false, Ordering::SeqCst);
    }

    /// Lets the gate decide, as if every peer had answered at boot.
    pub(crate) fn settle_lineage_peers(&self) {
        self.lineage.peers_settled.store(true, Ordering::SeqCst);
    }

    /// Hosts the copy of `p` on record as the gate does once it decided that
    /// this node leads, without its checks: whatever a peer announces after
    /// them reaches the publication of the core.
    pub(crate) async fn host_local_copy_for_test(&self, p: u64) -> anyhow::Result<bool> {
        let _guard = self.partition_rebuild_lock(p).lock_owned().await;
        let local = locked(&self.lineage.disk).get(&p).copied();
        let local = local.ok_or_else(|| anyhow::anyhow!("no copy on record"))?;
        self.host_local_lineage(p, local).await
    }

    /// The epoch and length of the copy of `p` the gate knows of.
    pub(crate) fn known_disk_copy(&self, p: u64) -> Option<(u64, u64)> {
        locked(&self.lineage.disk)
            .get(&p)
            .map(|l| (l.history.epoch, l.history.entries))
    }
}

/// What a peer said about a partition, for a node that holds part of lineage
/// `epoch` of it.
fn said(peer: PeerLineage, epoch: u64) -> String {
    let holds = |h: History| {
        let lineage = if h.epoch == epoch {
            "the same lineage".to_string()
        } else {
            format!("the lineage of epoch {}", h.epoch)
        };
        format!("holds {} log entries of {lineage}", h.entries)
    };
    match peer {
        PeerLineage::Unknown => "does not answer".to_string(),
        PeerLineage::Pending => "is still starting".to_string(),
        PeerLineage::Empty => "holds nothing".to_string(),
        PeerLineage::Holds(h) => holds(h),
        PeerLineage::HoldsPart(h) => format!("{}, maybe only a part", holds(h)),
        PeerLineage::Leads(h) => format!("leads and {}", holds(h)),
    }
}

/// The replicas of `p` in the order in which they win a tie: the owner first,
/// then the others, rotated so that one dead node's partitions spread over the
/// survivors. Every node computes the same order.
fn succession(owner: u32, replicas: &[u32], num_nodes: u32, p: u64) -> Vec<u32> {
    let mut order: Vec<u32> = replicas.iter().copied().filter(|&n| n != owner).collect();
    if !order.is_empty() {
        let turn = (p / u64::from(num_nodes).max(1)) % order.len() as u64;
        order.rotate_left(turn as usize);
    }
    order.insert(0, owner);
    order
}

impl ServerImpl {
    /// Whether the operator gave up what only a silent peer holds.
    fn leads_from_empty(&self) -> bool {
        #[cfg(test)]
        if self
            .rebuild_depth_probe
            .lead_from_empty
            .load(Ordering::SeqCst)
        {
            return true;
        }
        lead_from_empty()
    }

    /// Whether the gate applies: leader-durable members with a data directory.
    /// `quorum` elections compare logs themselves, and an observer never leads
    /// on its own.
    pub(crate) fn lineage_gated(&self) -> bool {
        self.losses_tracked() && !self.engine.topology().is_local_observer()
    }

    /// Whether this node keeps track of what the lineages it holds gave up. An
    /// observer does too: the operator can make it lead one.
    fn losses_tracked(&self) -> bool {
        self.replication_mode == ReplicationMode::LeaderDurable
            && self.observer_promotion_root().is_some()
    }

    pub(crate) fn lineage_held(&self, p: u64) -> bool {
        locked(&self.lineage.held).contains_key(&p)
    }

    fn hold_lineage(&self, p: u64, reason: String) {
        // Nothing releases an observer's partition: whoever announces a
        // lineage to it tries again.
        if !self.lineage_gated() {
            tracing::error!(
                partition = p,
                "leader-durable: not following another lineage yet: {reason} (#5100)"
            );
            return;
        }
        let mut held = locked(&self.lineage.held);
        if held.get(&p) != Some(&reason) {
            tracing::warn!(
                partition = p,
                "leader-durable: not leading this partition: {reason} (#4684)"
            );
            held.insert(p, reason);
        }
    }

    fn unhold_lineage(&self, p: u64) {
        locked(&self.lineage.held).remove(&p);
    }

    /// The `/debug/raft` lines of the partitions this node refuses to lead.
    pub(crate) fn held_lineage_debug(&self) -> String {
        let me = self.engine.topology().node_id;
        let lines = |state: &str, map: &Mutex<HashMap<u64, String>>| -> Vec<(u64, String)> {
            locked(map)
                .iter()
                .map(|(p, reason)| {
                    let line = format!(
                        "lineage_gate={state} partition={p} node={me} reason=\"{reason}\"\n"
                    );
                    (*p, line)
                })
                .collect()
        };
        let mut all = lines("held", &self.lineage.held);
        all.extend(lines("declined", &self.lineage.declined));
        all.sort();
        all.into_iter().map(|(_, line)| line).collect()
    }

    /// The epoch at which this node ranks what it hosts of `p`. `None`: it does
    /// not know yet whose lineage that is, and ranks it below every other.
    pub(crate) fn lineage_epoch(&self, p: u64) -> Option<u64> {
        let followed = locked(&self.lineage.followed).get(&p).copied();
        // While an adoption is pending the register names the next lineage,
        // not the one this member still holds.
        let registered = if self.promotion_adoption_pending(p) {
            None
        } else {
            self.promotion_register(p).map(|(epoch, _)| epoch)
        };
        registered.max(followed)
    }

    /// The history that ends at entry `last` of the hosted member of `p`.
    fn history_through(&self, p: u64, last: crate::oraft::LogId) -> History {
        History {
            epoch: self.lineage_epoch(p).unwrap_or(0),
            term: last.leader_id.term,
            entries: last.index.saturating_add(1),
        }
    }

    /// What the hosted member's engine holds; `None` when it is blank. Only
    /// for a member that leads or applied its log: any other one may have
    /// received more ([`Self::received_history`]).
    fn applied_history(&self, p: u64) -> Option<History> {
        let applied = self
            .raft
            .get(p)?
            .raft
            .metrics()
            .borrow_watched()
            .last_applied?;
        Some(self.history_through(p, applied))
    }

    /// What the hosted member received, applied or not; `None` when it is
    /// blank. An error: it does not say, so nothing may be decided on it.
    async fn received_history(&self, p: u64) -> anyhow::Result<Option<LocalCopy>> {
        let Some(part) = self.raft.get(p) else {
            return Ok(None);
        };
        let (received, partial) = part.received_copy(RECEIVED_BUDGET).await?;
        Ok(received.map(|last| LocalCopy {
            history: self.history_through(p, last),
            partial,
        }))
    }

    /// What the disk held of `p`.
    fn stored_history(&self, p: u64) -> History {
        locked(&self.lineage.disk)
            .get(&p)
            .map(|l| l.history)
            .unwrap_or_default()
    }

    /// The copy `history` that the disk held of `p`. This node led it, unless
    /// it is what a hand-off that never moved the vote had sent so far.
    fn stored_copy(&self, p: u64, history: History) -> std::io::Result<LocalCopy> {
        let partial = self
            .reserved_handoff(p)?
            .filter(|entry| history.epoch < entry.offered_handoff_epoch())
            .map(|entry| PartialCopy {
                of: None,
                from: entry.leader,
            });
        Ok(LocalCopy { history, partial })
    }

    fn carried_history(&self, p: u64) -> Option<History> {
        locked(&self.lineage.promotions).get(&p)?.carried
    }

    /// What this node holds of `p`: what a promotion in progress carries, else
    /// everything its live member received, else its disk. The one measure
    /// every comparison uses, for this node and in its report to peers.
    async fn local_copy(&self, p: u64) -> anyhow::Result<LocalCopy> {
        if let Some(history) = self.carried_history(p) {
            return Ok(LocalCopy {
                history,
                partial: None,
            });
        }
        match self.received_history(p).await? {
            Some(received) => Ok(received),
            None => Ok(self.stored_copy(p, self.stored_history(p))?),
        }
    }

    /// What a promotion of `p` seeds its lineage from: this node's engine,
    /// once [`Self::apply_received_log`] brought it up to date.
    fn seed_history(&self, p: u64) -> History {
        if let Some(from) = self.carried_history(p) {
            return from;
        }
        self.applied_history(p)
            .unwrap_or_else(|| self.stored_history(p))
    }

    /// Before this node claims an epoch for `p` or seeds a lineage from its
    /// engine: applies what its member received. The announcement makes every
    /// other replica replace its copy, so entries left out here are lost.
    /// `false`: not all applied yet, so do not promote; ask again.
    pub(crate) async fn apply_received_log(&self, p: u64) -> bool {
        let Some(part) = self.raft.get(p) else {
            return true;
        };
        match part.apply_received(APPLY_BUDGET).await {
            Ok(()) => true,
            Err(e) => {
                tracing::warn!(
                    partition = p,
                    "not promoting this node yet: {e:#}; it is retried (#4684)"
                );
                false
            }
        }
    }

    /// Answers a peer's `ReplicaLineage` request. With `seal`, this node's
    /// member first stops taking replication, so its answer is final for the
    /// promotion that asks; the recovery tick ends that
    /// ([`Self::unseal_finished_promotions`]).
    pub(crate) async fn replica_lineage_report(
        &self,
        seal: Option<LineageSeal>,
    ) -> serde_json::Value {
        // What it holds is not final yet: say that it does not know.
        let mut growing = None;
        if let Some(LineageSeal {
            partition,
            candidate,
        }) = seal
            && let Some(part) = self.raft.get(partition)
            && !part
                .seal_inbound(u64::from(candidate), RECEIVED_BUDGET / 2)
                .await
        {
            growing = Some(partition);
        }
        let ready = !self.lineage_gated() || self.lineage.disk_read.load(Ordering::SeqCst);
        let unreadable =
            |p: u64| self.lineage_held(p) && !locked(&self.lineage.disk).contains_key(&p);
        let partitions = if ready {
            let held = self
                .engine
                .topology()
                .hosted_partitions()
                .into_iter()
                .filter(|&p| !unreadable(p))
                .map(|p| async move {
                    let before = self.lineage_identity(p);
                    let leads = self.i_lead_raft(p) && !self.promotion_adoption_pending(p);
                    let forming = self.lineage_forming(p) && !self.adopting_a_peer(p);
                    let gave_up = self.lineage_gave_up(p);
                    let copy = self.local_copy(p).await.ok().filter(|_| growing != Some(p));
                    #[cfg(test)]
                    if *locked(&self.rebuild_depth_probe.adopt_during_report) == Some(p) {
                        self.follow_loss(p, GaveUp::Nothing);
                    }
                    // Another lineage took its place meanwhile: the parts read
                    // here are not of one copy, so say nothing about it.
                    let same = self.lineage_identity(p) == before;
                    let copy = copy.filter(|_| same);
                    let replica = ReportedReplica {
                        leads: leads && !forming,
                        forming,
                        history: copy.map(|c| c.history),
                        caught_up: copy.is_some_and(|c| c.partial.is_none()),
                        gives_up_silent: self.leads_from_empty(),
                        gave_up: if same { gave_up } else { GaveUp::Unknown },
                    };
                    (p, replica)
                });
            let held = futures_util::future::join_all(held).await;
            Some(held.into_iter().collect())
        } else {
            None
        };
        let report = Report { partitions };
        serde_json::to_value(report).unwrap_or(serde_json::Value::Null)
    }

    /// Asks every co-replica what it holds. `None` when the gate is off.
    pub(crate) async fn lineage_view(&self) -> Option<LineageView> {
        if !self.lineage_gated() {
            return None;
        }
        Some(self.ask_lineages(None).await)
    }

    /// Asks the replicas of every partition, or with `seal` those of its
    /// partition.
    async fn ask_lineages(&self, seal: Option<LineageSeal>) -> LineageView {
        let asked = Some(tokio::time::Instant::now());
        let topology = self.engine.topology().clone();
        let mut peers: Vec<u32> = topology
            .replica_partitions()
            .into_iter()
            .filter(|&p| seal.is_none_or(|s| s.partition == p))
            .flat_map(|p| topology.replicas_of(p))
            .filter(|&n| n != topology.node_id)
            .collect();
        peers.sort_unstable();
        peers.dedup();
        let answers = futures_util::future::join_all(
            peers
                .into_iter()
                .map(|n| async move { (n, self.ask_lineage(n, seal).await) }),
        )
        .await;
        let mut view = LineageView {
            asked,
            ..LineageView::default()
        };
        let mut unanswered = locked(&self.lineage.unanswered);
        for (node, answer) in answers {
            let unsure = match &answer {
                LineageAnswer::Report(report) => report.unsure(),
                LineageAnswer::Unanswered => true,
                LineageAnswer::Legacy | LineageAnswer::Unreachable => false,
            };
            let waited_out = if unsure {
                let since = unanswered
                    .entry(node)
                    .or_insert_with(tokio::time::Instant::now);
                since.elapsed() >= SILENCE_BUDGET
            } else {
                unanswered.remove(&node);
                false
            };
            match answer {
                LineageAnswer::Report(mut report) => {
                    if waited_out {
                        report.forget_unsure();
                    }
                    view.reports.insert(node, report);
                }
                LineageAnswer::Legacy => view.legacy.push(node),
                LineageAnswer::Unanswered if !waited_out => view.unanswered.push(node),
                LineageAnswer::Unanswered | LineageAnswer::Unreachable => {}
            }
        }
        view
    }

    async fn ask_lineage(&self, node: u32, seal: Option<LineageSeal>) -> LineageAnswer {
        let Ok(Ok(link)) =
            crate::store_read::within(REPORT_BUDGET, self.peers.raft_link(node)).await
        else {
            return LineageAnswer::Unreachable;
        };
        if !link.supports(nano_falcon_protocol::cluster_join::FEATURE_REPLICA_LINEAGE) {
            return LineageAnswer::Legacy;
        }
        let answer =
            crate::store_read::within(REPORT_BUDGET, link.replica_lineage(REPORT_BUDGET, seal))
                .await;
        let report = match answer {
            Ok(Ok(answer)) if answer.status == 200 => answer
                .body
                .and_then(|body| serde_json::from_value(body).ok()),
            _ => None,
        };
        match report {
            Some(report) => LineageAnswer::Report(report),
            None if link.is_raft_connected() => LineageAnswer::Unanswered,
            // The connection dropped: the peer is gone.
            None => LineageAnswer::Unreachable,
        }
    }

    /// The other replicas of `p`, best successor first, and how many of them
    /// outrank this node on equal histories. The owner outranks everyone.
    fn lineage_peers(&self, p: u64) -> (Vec<u32>, usize) {
        let topology = self.engine.topology();
        let mut order = succession(
            topology.leader_of(p),
            &topology.replicas_of(p),
            topology.num_nodes(),
            p,
        );
        let rank = order
            .iter()
            .position(|&n| n == topology.node_id)
            .unwrap_or(order.len());
        order.retain(|&n| n != topology.node_id);
        (order, rank)
    }

    /// What each of `nodes` says about `p`, in their order.
    fn lineage_answers(
        &self,
        p: u64,
        nodes: &[u32],
        view: &LineageView,
        reclaim_from_leader: bool,
    ) -> Vec<PeerLineage> {
        let register = self.promotion_register(p);
        nodes
            .iter()
            .map(|&n| match view.of(n, p) {
                // A peer that predates the report announced that it leads.
                PeerLineage::Unknown if view.legacy.contains(&n) => match register {
                    Some((epoch, leader)) if leader == u64::from(n) => {
                        PeerLineage::Leads(History {
                            epoch,
                            ..History::default()
                        })
                    }
                    _ => PeerLineage::Unknown,
                },
                PeerLineage::Leads(h) if reclaim_from_leader => PeerLineage::Holds(h),
                other => other,
            })
            .collect()
    }

    /// Runs the gate for `p`: the verdict, the peer it is about, the reason
    /// not to lead, and whether it leads from a copy that may lack work.
    fn lineage_verdict(
        &self,
        p: u64,
        copy: LocalCopy,
        view: &LineageView,
        reclaim_from_leader: bool,
    ) -> (LineageVerdict, Option<PeerLineage>, String, bool) {
        let local = copy.history;
        let (nodes, rank) = self.lineage_peers(p);
        let peers = self.lineage_answers(p, &nodes, view, reclaim_from_leader);
        let mut verdict = decide(local, copy.partial.is_none(), &peers, rank);
        // Nobody holds anything: the owner, which answers, forms the partition.
        if verdict == LineageVerdict::Lead
            && local.entries == 0
            && rank > 0
            && peers.first() == Some(&PeerLineage::Empty)
        {
            let reason = "every replica is empty, and its owner forms it".to_string();
            return (LineageVerdict::Wait, None, reason, false);
        }
        // Without a data directory a silent peer has nothing to come back with.
        // A peer's override counts only for a node that holds something: that
        // peer yields to it, while two empty nodes would both lead.
        let given_up = self.leads_from_empty() || (local.entries > 0 && view.silent_given_up(p));
        if matches!(verdict, LineageVerdict::Refuse(_)) && (given_up || !self.lineage_gated()) {
            verdict = LineageVerdict::Lead;
        }
        let gives_up =
            verdict == LineageVerdict::Lead && may_lack_work(local, copy.partial.is_none(), &peers);
        let node = |i: usize| nodes.get(i).copied().unwrap_or_default();
        let have = local.entries;
        let (peer, reason) = match verdict {
            LineageVerdict::Lead => (None, String::new()),
            LineageVerdict::Wait => (
                None,
                "a peer it can reach has not said yet how much it holds".to_string(),
            ),
            LineageVerdict::Yield(i) => (
                peers.get(i).copied(),
                format!(
                    "node {} leads it or holds more than this node ({have} log entries, epoch {})",
                    node(i),
                    local.epoch
                ),
            ),
            LineageVerdict::Refuse(i) if have > 0 => {
                let copied = copy.partial;
                // The leader it copied from, if that is a silent one.
                let from = copied
                    .and_then(|c| nodes.iter().position(|&n| u64::from(n) == c.from))
                    .filter(|&j| peers.get(j) == Some(&PeerLineage::Unknown))
                    .unwrap_or(i);
                let of = copied
                    .and_then(|c| c.of)
                    .map_or("an unknown number".to_string(), |of| of.to_string());
                (
                    None,
                    format!(
                        "this node's first copy of it is not complete ({have} of {of} log \
                         entries) and node {}, which may hold the rest, does not answer; start \
                         that node, or give the rest up: put an empty node at its address (with \
                         NANOBPMN_LEAD_FROM_EMPTY=1 if another replica is down too), or \
                         restart another replica with NANOBPMN_LEAD_FROM_EMPTY=1 (restarting \
                         this node drops its part); the other replicas: {}",
                        node(from),
                        nodes
                            .iter()
                            .zip(&peers)
                            .map(|(n, peer)| format!("node {n} {}", said(*peer, local.epoch)))
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                )
            }
            LineageVerdict::Refuse(i) => (
                None,
                format!(
                    "this node holds no data for it and node {}, which may, does not answer; \
                     start that node, or set NANOBPMN_LEAD_FROM_EMPTY=1 to give its data up",
                    node(i)
                ),
            ),
        };
        (verdict, peer, reason, gives_up)
    }

    /// Boot, before anything is hosted: reads what this node holds and defers
    /// every partition it might lead until the peers have answered. `skip`
    /// names the partitions another recovery path hosts.
    pub(crate) async fn read_lineages_at_boot(&self, skip: impl Fn(u64) -> bool) {
        if !self.lineage_gated() {
            return;
        }
        for p in self.engine.topology().clone().replica_partitions() {
            if skip(p) {
                continue;
            }
            // An inbound promotion may already be rebuilding `p`: it reads the
            // disk itself, under the same lock, before it installs a member.
            let _guard = self.partition_rebuild_lock(p).lock_owned().await;
            if let Err(e) = self.read_lineage_once(p).await {
                self.hold_lineage(p, format!("its data cannot be read: {e}"));
            } else if self.raft.get(p).is_none() && locked(&self.lineage.disk).contains_key(&p) {
                locked(&self.lineage.held).insert(p, "starting".to_string());
            }
        }
        self.lineage.disk_read.store(true, Ordering::SeqCst);
    }

    /// The hand-off of `p` that may have made this node its sole voter: it is
    /// reserved, and its directory holds only the transferred lineage.
    fn reserved_handoff(
        &self,
        p: u64,
    ) -> std::io::Result<Option<crate::adopted_lineage::AdoptedPartition>> {
        Ok(self
            .adoption_record(p)?
            .filter(|e| e.handoff_reserved && !e.handoff_preparing))
    }

    /// The durable adoption of `p`.
    fn adoption_record(
        &self,
        p: u64,
    ) -> std::io::Result<Option<crate::adopted_lineage::AdoptedPartition>> {
        let Some(root) = self.observer_promotion_root() else {
            return Ok(None);
        };
        let record = crate::adopted_lineage::read_record(&root).map_err(std::io::Error::other)?;
        Ok(record.and_then(|r| r.of(p)))
    }

    /// Reads this node's copy of `p`. The caller holds the rebuild lock, and
    /// no live member uses the directory.
    async fn read_lineage(&self, p: u64, dir: PathBuf) -> std::io::Result<LocalLineage> {
        let reserved = self.reserved_handoff(p)?;
        let owned = self.engine.topology().is_local(p);
        let me = u64::from(self.engine.topology().node_id);
        tokio::task::spawn_blocking(move || {
            let mut found = self_promotion::inspect(&dir, owned)?;
            if let Some(entry) = reserved
                && found.kind != LocalKind::Forming
            {
                found.kind = LocalKind::Stamped;
                let offered = entry.offered_handoff_epoch();
                found.history.epoch = if crate::raft::durable_sole_voter(&dir, me)? {
                    // A crash may have come before the receiver's stamp.
                    found.history.epoch.max(offered)
                } else {
                    // The stamp only names what the hand-off would have
                    // become: until the vote moved this is a partial copy of
                    // the incumbent's lineage, and ranks as one.
                    entry.incumbent_epoch()
                };
            }
            Ok(found)
        })
        .await
        .map_err(std::io::Error::other)?
    }

    /// Reads what the disk held of `p` before this process hosts its first
    /// member, once. A copy that could not be read is tried again.
    async fn read_lineage_once(&self, p: u64) -> std::io::Result<()> {
        let unread = if self.lineage.disk_read.load(Ordering::SeqCst) {
            self.lineage_held(p) && !locked(&self.lineage.disk).contains_key(&p)
        } else {
            !locked(&self.lineage.read).contains(&p)
        };
        let Some(dir) = self.raft_member_dir(p).filter(|_| unread) else {
            return Ok(());
        };
        let reserved = self.reserved_handoff(p)?;
        let resumable = match &reserved {
            // An unseeded target never held the vote: it starts afresh.
            Some(_) => matches!(
                crate::raft::probe_handoff_target_dir(&dir)?,
                crate::raft::HandoffTargetDir::Seeded(_)
            ),
            // A plain adoption never resumes its old directory (#3704).
            None => self.receiver_adopted_for(p).is_none(),
        };
        if resumable {
            let mut found = self.read_lineage(p, dir).await?;
            let observer = self.engine.topology().is_local_observer();
            if observer && found.kind == LocalKind::Original {
                found.history.epoch = self.promoted_observer_epoch(p)?;
                found.gave_up = GaveUp::Unknown;
            }
            // Another member's first lineage: this node only ever held an
            // in-memory copy of it.
            if self.engine.topology().is_local(p)
                || found.kind == LocalKind::Stamped
                || (observer && found.history.entries > 0)
            {
                locked(&self.lineage.disk).insert(p, found);
            }
        }
        locked(&self.lineage.read).insert(p);
        Ok(())
    }

    /// Before a receiver of the lineage `led` replaces the retired
    /// member of `p`: a copy on disk that it does not supersede
    /// ([`Self::copy_to_keep`]) is kept for the operator.
    /// `false`: it could not be read or kept, so nothing may replace it. The
    /// caller holds the rebuild lock.
    pub(crate) async fn keep_newer_copy(&self, p: u64, led: LedLineage, epoch: u64) -> bool {
        if !self.lineage_readable(p).await {
            return false;
        }
        match self.copy_to_keep(p, led, epoch) {
            Ok(Some(l)) => self.set_copy_aside(p, l).await,
            Ok(None) => true,
            Err(e) => Self::copy_unknown(p, &e),
        }
    }

    /// Whether what the disk held of `p` is known, reading it if it is not.
    /// Call it with no live member of `p`, under the rebuild lock.
    pub(crate) async fn lineage_readable(&self, p: u64) -> bool {
        // An observer's member tells what its directory holds
        // ([`Self::refresh_disk_record`]).
        if !self.losses_tracked() || (!self.lineage_gated() && self.raft.get(p).is_some()) {
            return true;
        }
        if let Err(e) = self.read_lineage_once(p).await {
            self.hold_lineage(p, format!("its data cannot be read: {e}"));
            return false;
        }
        true
    }

    /// Brings the record of what the disk holds of `p` up to date with the
    /// member that runs, or ran, on that directory. The recovery tick does it
    /// too, but an announcement can come first, e.g. when this process was
    /// paused: a fresh owner's copy would then still count as empty, and one
    /// that a hand-off brought here would have no record at all. `false`: the
    /// record may be missing or outdated, so it cannot tell that there is no
    /// copy to keep. An error: its lineage cannot be read, so nothing may
    /// replace the copy.
    fn refresh_disk_record(&self, p: u64) -> std::io::Result<bool> {
        // What a promotion under way formed is not durable: the record is
        // still about the copy it set aside, if there is one.
        if self.lineage_forming(p) {
            return Ok(false);
        }
        let Some(part) = self.raft.get(p) else {
            // Only boot reads the directory when no member runs on it.
            return Ok(locked(&self.lineage.disk).contains_key(&p));
        };
        // No recovery tick maintains an observer's record, so none outlives
        // the member it was about.
        let observer = self.engine.topology().is_local_observer();
        if observer {
            locked(&self.lineage.disk).remove(&p);
        }
        // A volatile member says nothing about the directory beside it.
        if !part.has_durable_log() {
            return Ok(locked(&self.lineage.disk).contains_key(&p));
        }
        let metrics = part.raft.metrics().borrow_watched().clone();
        let (term, index) = match (metrics.last_applied, metrics.last_log_index) {
            (Some(applied), _) => (applied.leader_id.term, applied.index),
            // It resumed its log and did not apply it yet.
            (None, Some(index)) if observer => (metrics.current_term, index),
            _ => return Ok(false),
        };
        let known = locked(&self.lineage.disk).get(&p).copied();
        let mut disk = match known {
            Some(disk) => disk,
            None => self.unrecorded_copy(p, &part)?,
        };
        disk.history = disk.history.max(History {
            epoch: disk.history.epoch,
            term,
            entries: index.saturating_add(1),
        });
        locked(&self.lineage.disk).insert(p, disk);
        Ok(true)
    }

    /// The epoch of the durable log a manual promotion formed here, which has no
    /// stamp.
    fn promoted_observer_epoch(&self, p: u64) -> std::io::Result<u64> {
        let marker = self.formed_epoch_marker(p);
        Ok(crate::restart_safe_formed_epoch(None, marker.as_deref())?.unwrap_or_default())
    }

    /// The lineage of the durable log that `part` runs, or ran, on, for a copy
    /// with no record: a hand-off brought it, or this node gave the lead of it
    /// to another one. Its length is left out.
    fn unrecorded_copy(&self, p: u64, part: &Arc<RaftPartition>) -> std::io::Result<LocalLineage> {
        let (stamped, gave_up) = match self.raft_member_dir(p) {
            Some(dir) => self_promotion::recorded(&dir)?,
            None => (None, GaveUp::Unknown),
        };
        let (stamped, gave_up) = if stamped.is_none() && self.engine.topology().is_local_observer()
        {
            (Some(self.promoted_observer_epoch(p)?), GaveUp::Unknown)
        } else {
            (stamped, gave_up)
        };
        let me = u64::from(self.engine.topology().node_id);
        let votes = part
            .raft
            .metrics()
            .borrow_watched()
            .membership_config
            .membership()
            .voter_ids()
            .eq([me]);
        // Until the vote moves, a hand-off's stamp only names what the copy
        // would become: it still ranks as a part of its leader's lineage.
        let epoch = if votes {
            stamped
        } else {
            let received = locked(&self.lineage.received_from)
                .get(&p)
                .filter(|f| f.member.as_ptr() == Arc::as_ptr(part))
                .map(|f| f.epoch);
            let offered = self.durable_handoff_receiver_binding(p).1;
            received
                .or(offered.map(|offered| offered.saturating_sub(1)))
                .or(stamped)
        };
        let followed = locked(&self.lineage.followed_gave_up)
            .get(&p)
            .map_or(GaveUp::Unknown, |f| f.gave_up);
        Ok(LocalLineage {
            history: History {
                epoch: epoch.unwrap_or_default(),
                ..History::default()
            },
            // A newer lineage that this node follows withdraws it.
            kind: LocalKind::Stamped,
            gave_up: followed.or(gave_up),
        })
    }

    /// Nothing may replace the copy of `p` while its lineage cannot be read.
    fn copy_unknown(p: u64, e: &std::io::Error) -> bool {
        tracing::error!(
            partition = p,
            "leader-durable: the lineage of this node's own copy cannot be read; not \
             following another one yet: {e} (#5100)"
        );
        false
    }

    /// This node's copy of `p`, when the lineage `led` does not supersede it:
    /// the copy is newer than `epoch`, or the leader did not say that the
    /// lineage carries what the copy holds now. `epoch` is the one of `led`, or
    /// the one a hand-off offers.
    /// With no trusted, current record, a nonempty directory is a copy to
    /// keep: missing information never leads to a deletion, at the cost of
    /// keeping some copies longer than needed (#5100).
    fn copy_to_keep(
        &self,
        p: u64,
        led: LedLineage,
        epoch: u64,
    ) -> std::io::Result<Option<LocalLineage>> {
        let current = self.refresh_disk_record(p)?;
        let gave_up = locked(&self.lineage.answered)
            .get(&p)
            .filter(|answer| answer.lineage == led)
            .map_or(GaveUp::Unknown, |answer| answer.gave_up);
        let record = locked(&self.lineage.disk).get(&p).copied();
        let keep = record
            .filter(|l| left_out(l, gave_up) || (l.history.entries > 0 && l.history.epoch > epoch));
        if current || keep.is_some() {
            return Ok(keep);
        }
        let Some(dir) = self.raft_member_dir(p) else {
            return Ok(None);
        };
        if !dir.try_exists()? || !self_promotion::holds_state(&dir)? {
            return Ok(None);
        }
        let epoch = match record {
            Some(l) => l.history.epoch,
            None => self_promotion::stamped_epoch(&dir)?.unwrap_or_default(),
        };
        Ok(Some(LocalLineage {
            history: History {
                epoch,
                ..History::default()
            },
            kind: LocalKind::Stamped,
            gave_up: GaveUp::Unknown,
        }))
    }

    /// What the lineage this node holds of `p` gave up.
    fn lineage_gave_up(&self, p: u64) -> GaveUp {
        if self.adopting_a_peer(p) {
            return GaveUp::Unknown;
        }
        if let Some(followed) = locked(&self.lineage.followed_gave_up).get(&p) {
            return followed.gave_up;
        }
        let Some(disk) = locked(&self.lineage.disk).get(&p).copied() else {
            return GaveUp::Unknown;
        };
        // The disk held nothing, so what is here now was sent by a leader that
        // did not say yet.
        let sent = disk.history.entries == 0
            && !self.i_lead_raft(p)
            && self.applied_history(p).is_some_and(|h| h.entries > 0);
        if sent { GaveUp::Unknown } else { disk.gave_up }
    }

    /// The part of [`Self::track_lineage`] an observer needs: it holds copies
    /// without an adoption (its first one), or its leader did not answer then.
    /// Asks only while something is unknown.
    pub(crate) async fn track_observed_losses(&self) {
        let topology = self.engine.topology().clone();
        if !topology.is_local_observer() || !self.losses_tracked() {
            return;
        }
        let mut answers = HashMap::new();
        for p in topology.hosted_partitions() {
            if self.lineage_gave_up(p) != GaveUp::Unknown || self.i_lead_raft(p) {
                continue;
            }
            let leader = self
                .raft
                .get(p)
                .and_then(|part| crate::raft::named_leader(&part.raft.metrics().borrow_watched()))
                .and_then(|leader| u32::try_from(leader).ok());
            let (Some(node), Some(copy)) = (leader, self.applied_history(p)) else {
                continue;
            };
            let before = self.lineage_identity(p);
            if let Entry::Vacant(unasked) = answers.entry(node) {
                unasked.insert(self.ask_lineage(node, None).await);
            }
            let Some(LineageAnswer::Report(report)) = answers.get(&node) else {
                continue;
            };
            // An adoption under way asks for itself, and one since then makes
            // the answer one about another lineage.
            let Ok(_guard) = self.partition_rebuild_lock(p).try_lock_owned() else {
                continue;
            };
            let gave_up = report.loss_of(p, copy.epoch);
            if gave_up != GaveUp::Unknown && self.lineage_identity(p) == before {
                self.follow_loss(p, gave_up);
            }
        }
    }

    /// Changes whenever this node's copy of `p` becomes one of another
    /// lineage.
    fn lineage_identity(&self, p: u64) -> impl PartialEq + use<> {
        // One statement each: a tuple would keep the `followed` guard to its
        // end, and `lineage_gave_up` takes that lock again.
        let member = self.raft.get(p).map(|part| Arc::as_ptr(&part) as usize);
        let register = self.promotion_register(p);
        let adopting = self.promotion_adoption_pending(p);
        let followed = locked(&self.lineage.followed).get(&p).copied();
        let gave_up = self.lineage_gave_up(p);
        (member, register, adopting, followed, gave_up)
    }

    /// The receiver of `p` that is being installed is one of a lineage that
    /// `gave_up`. The caller holds the rebuild lock.
    pub(crate) fn follow_loss(&self, p: u64, gave_up: GaveUp) {
        let since = tokio::time::Instant::now();
        locked(&self.lineage.followed_gave_up).insert(p, FollowedLoss { gave_up, since });
    }

    /// Before this node replaces its member of `p` by a receiver of the
    /// lineage that `leader` leads at `epoch`: asks `leader` whether that
    /// lineage began by giving a silent peer's data up. The epochs do not
    /// tell: it may outrank the copy here without holding what is in it
    /// (#5100). A leader that does not answer, or leads another lineage by
    /// now, leaves that open, so the copy is kept. The caller holds the
    /// rebuild lock, and passes the answer to [`Self::follow_loss`] once the
    /// receiver is built. `None`: the lineage of the copy here cannot be read,
    /// so nothing may replace it.
    pub(crate) async fn learn_what_was_given_up(
        &self,
        p: u64,
        leader: u64,
        epoch: u64,
    ) -> Option<GaveUp> {
        if !self.losses_tracked() {
            return Some(GaveUp::Unknown);
        }
        let gave_up = match u32::try_from(leader) {
            Ok(node) => {
                // In its own task: an announcement gets here deep in the frame
                // handler, and a first dial from there overflows the stack.
                let server = self.clone();
                let answer = nano_server_storage::caller_scope::spawn(async move {
                    server.ask_lineage(node, None).await
                });
                match answer.await {
                    Ok(LineageAnswer::Report(report)) => report.loss_of(p, epoch),
                    Ok(
                        LineageAnswer::Legacy
                        | LineageAnswer::Unanswered
                        | LineageAnswer::Unreachable,
                    )
                    | Err(_) => GaveUp::Unknown,
                }
            }
            // Nobody to ask.
            Err(_) => GaveUp::Unknown,
        };
        if let Err(e) = self.refresh_disk_record(p) {
            Self::copy_unknown(p, &e);
            return None;
        }
        let lineage = (epoch, leader);
        locked(&self.lineage.answered).insert(p, Answer { lineage, gave_up });
        Some(gave_up)
    }

    /// Before a hand-off of `p` from `incumbent`, which leads it at `epoch`, is
    /// reserved: that discards the directory, at once or at the next boot, so
    /// a copy in it that must be kept is marked first. `false`: do not
    /// reserve. The caller holds the rebuild lock.
    pub(crate) async fn keep_copy_before_handoff(
        &self,
        p: u64,
        incumbent: Option<u64>,
        epoch: u64,
    ) -> bool {
        if self.raft.get(p).is_none() && !self.lineage_readable(p).await {
            return false;
        }
        let incumbent = incumbent.unwrap_or(crate::fence::NO_LEADER);
        self.learn_what_was_given_up(p, incumbent, epoch)
            .await
            .is_some()
            && self.mark_newer_copy_kept(p, (epoch, incumbent), epoch.saturating_add(1))
    }

    /// The lineage that the recovery of a stopped member of `p`, which last
    /// followed `leader`, installs a receiver of ([`followed_lineage`]).
    fn lineage_to_recover(&self, p: u64, leader: Option<u64>) -> LedLineage {
        let (incumbent, offered) = self.durable_handoff_receiver_binding(p);
        let named = |lineage: Option<LedLineage>| (lineage.map(|l| l.1), lineage.map(|l| l.0));
        followed_lineage(
            &[
                named(self.promotion_register(p)),
                (incumbent, offered.map(|offered| offered.saturating_sub(1))),
                named(self.receiver_adopted_for(p)),
                (leader, None),
            ],
            u64::from(self.engine.topology().node_id),
        )
    }

    /// Before the recovery of a stopped member of `p`, which last followed
    /// `leader`, builds an empty receiver in the member directory: asks the
    /// leader of the lineage that receiver is for whether it carries the copy
    /// there, and keeps the copy unless it does (#5109). Another leader's word
    /// does not count, e.g. that of the one it followed before an announcement
    /// whose installation failed. `false`: it could not be read or kept, so
    /// nothing may replace it. The caller holds the rebuild lock and retired
    /// the member.
    pub(crate) async fn keep_copy_before_recovery(&self, p: u64, leader: Option<u64>) -> bool {
        let asked = self.lineage_to_recover(p, leader);
        let Some(gave_up) = self.learn_what_was_given_up(p, asked.1, asked.0).await else {
            return false;
        };
        // An announcement can arrive while the leader is asked: the answer
        // does not count for the lineage that it names.
        let led = self.lineage_to_recover(p, leader);
        if !self.keep_newer_copy(p, led, led.0).await {
            return false;
        }
        let gave_up = if led == asked {
            gave_up
        } else {
            GaveUp::Unknown
        };
        self.follow_loss(p, gave_up);
        true
    }

    /// Before an adoption of the lineage `led` is recorded, which makes
    /// boot discard the directory: marks a copy in it that must be kept
    /// ([`Self::copy_to_keep`]) to be set aside instead, so a crash at any
    /// later point keeps it. `false`: not durable, so the adoption must not be
    /// recorded.
    pub(crate) fn mark_newer_copy_kept(&self, p: u64, led: LedLineage, epoch: u64) -> bool {
        if !self.losses_tracked() {
            return true;
        }
        match self.copy_to_keep(p, led, epoch) {
            Ok(Some(copy)) => self.mark_copy_kept(p, copy),
            Ok(None) => true,
            Err(e) => Self::copy_unknown(p, &e),
        }
    }

    fn mark_copy_kept(&self, p: u64, copy: LocalLineage) -> bool {
        let Some(dir) = self.raft_member_dir(p) else {
            return true;
        };
        match self_promotion::keep_on_discard(&dir, copy.history.epoch) {
            Ok(()) => true,
            Err(e) => {
                tracing::error!(
                    partition = p,
                    "leader-durable: this node's own copy cannot be marked to be kept; not \
                     following another lineage yet: {e} (#4684)"
                );
                false
            }
        }
    }

    /// Moves this node's diverged copy of `p` aside. What is left is an empty
    /// directory, and recorded as one: hosting a receiver can be retried.
    async fn set_copy_aside(&self, p: u64, local: LocalLineage) -> bool {
        let Some(dir) = self.raft_member_dir(p) else {
            return true;
        };
        let epoch = local.history.epoch;
        let kept = tokio::task::spawn_blocking(move || self_promotion::set_aside(&dir, epoch))
            .await
            .unwrap_or_else(|e| Err(std::io::Error::other(e)));
        match kept {
            Ok(kept) => {
                if let Some(kept) = kept {
                    tracing::error!(
                        partition = p,
                        "leader-durable: this node's own copy may hold work that the live \
                         leader's does not; the two diverged and the leader's wins. This node's \
                         copy is kept in {} (#4684)",
                        kept.display()
                    );
                }
                let empty = LocalLineage {
                    history: History::default(),
                    kind: LocalKind::Original,
                    gave_up: GaveUp::Nothing,
                };
                locked(&self.lineage.disk).insert(p, empty);
                locked(&self.lineage.stamped).remove(&p);
                locked(&self.lineage.answered).remove(&p);
                true
            }
            Err(e) => {
                self.hold_lineage(p, format!("its diverged copy cannot be kept: {e}"));
                false
            }
        }
    }

    /// Boot, once the peers had their time to come up: hosts what this node
    /// may lead. Whatever is left is re-evaluated by the recovery tick.
    /// Returns the partitions it leads, `None` when the gate is off.
    pub(crate) async fn resolve_lineages_at_boot(&self) -> Option<HashSet<u64>> {
        if !self.lineage_gated() {
            return None;
        }
        let mut led = HashSet::new();
        self.lineage.peers_settled.store(true, Ordering::SeqCst);
        let deadline = tokio::time::Instant::now() + BOOT_WAIT;
        loop {
            let view = self.lineage_view().await?;
            let waiting: Vec<u64> = locked(&self.lineage.held).keys().copied().collect();
            let mut wait = false;
            for p in waiting {
                let verdict = self.resolve_lineage(p, &view).await;
                wait |= verdict == Some(LineageVerdict::Wait);
                if verdict == Some(LineageVerdict::Lead) && !self.lineage_held(p) {
                    led.insert(p);
                }
            }
            if !wait || tokio::time::Instant::now() >= deadline {
                break;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        if !locked(&self.lineage.held).is_empty() {
            // Its rows are in the shared store while its engine is not
            // recovered: the orphan sweep must not see it as empty.
            self.gc_recovery_incomplete.store(true, Ordering::Relaxed);
        }
        Some(led)
    }

    /// Decides one held partition. `None` when there was nothing to decide.
    pub(crate) async fn resolve_lineage(
        &self,
        p: u64,
        view: &LineageView,
    ) -> Option<LineageVerdict> {
        if !self.lineage.peers_settled.load(Ordering::SeqCst) {
            return None;
        }
        let guard = self.partition_rebuild_lock(p).lock_owned().await;
        match self.received_history(p).await {
            // #4312: the receiver of a recorded adoption is blank until its
            // leader's first replication. It already is what `p` follows, so
            // hosting a copy in its place would leave the adopted lineage.
            Ok(None) if self.adopted_receiver_live(p) => {
                self.unhold_lineage(p);
                return None;
            }
            Ok(None) => {}
            Ok(Some(_)) => {
                self.unhold_lineage(p);
                return None;
            }
            Err(e) => {
                self.hold_lineage(p, format!("its member does not answer: {e:#}"));
                return None;
            }
        }
        if !locked(&self.lineage.disk).contains_key(&p) && !self.retry_unread_lineage(p).await {
            return None;
        }
        let mut local = locked(&self.lineage.disk).get(&p).copied()?;
        if local.kind != LocalKind::Forming
            && let Some(dir) = self.raft_member_dir(p)
        {
            // A member that ran since boot left more than what was read then.
            match self.read_lineage(p, dir).await {
                Ok(found) => {
                    locked(&self.lineage.disk).insert(p, found);
                    local = found;
                }
                Err(e) => {
                    self.hold_lineage(p, format!("its data cannot be read: {e}"));
                    return None;
                }
            }
        }
        let reserved = match self.reserved_handoff(p) {
            Ok(entry) => entry.filter(|_| local.history.entries > 0),
            Err(e) => {
                self.hold_lineage(p, format!("its adoption record cannot be read: {e}"));
                return None;
            }
        };
        // #4312: a peer's promotion this node could not record abandons the
        // copy on disk, whatever the peers report: neither lead from it nor
        // follow its leader. The re-announcement hosts the receiver.
        if self.boot_leaves_unhosted(p, reserved.map(|e| (e.epoch, e.leader))) {
            self.hold_lineage(p, "a peer's promotion is not recorded yet".to_string());
            return None;
        }
        let copy = match self.stored_copy(p, local.history) {
            Ok(copy) => copy,
            Err(e) => {
                self.hold_lineage(p, format!("its adoption record cannot be read: {e}"));
                return None;
            }
        };
        let (verdict, peer, reason, gives_up) = self.lineage_verdict(p, copy, view, false);
        // `take_over` records it for a lineage that is formed again.
        if verdict == LineageVerdict::Lead
            && gives_up
            && local.kind != LocalKind::Forming
            && let Some(dir) = self.raft_member_dir(p)
        {
            let loss = tokio::task::spawn_blocking(move || self_promotion::record_loss(&dir))
                .await
                .unwrap_or_else(|e| Err(std::io::Error::other(e)));
            match loss {
                Ok(loss) => local.gave_up = loss,
                Err(e) => {
                    self.hold_lineage(p, format!("what it gives up cannot be recorded: {e}"));
                    return None;
                }
            }
            locked(&self.lineage.disk).insert(p, local);
        }
        if let Some(entry) = reserved {
            // The incumbent still leading the lineage it was transferring
            // means the vote never moved: its receiver goes on from here.
            let resumes = match (verdict, peer) {
                (LineageVerdict::Lead, _) => true,
                (LineageVerdict::Yield(i), Some(PeerLineage::Leads(theirs))) => {
                    theirs.epoch == entry.incumbent_epoch()
                        && self.lineage_peers(p).0.get(i).map(|&n| u64::from(n))
                            == Some(entry.leader)
                }
                _ => false,
            };
            let (nodes, rank) = self.lineage_peers(p);
            let observers = decide_observer_copy(
                self.is_observer_node(entry.leader),
                local.history.epoch >= entry.offered_handoff_epoch(),
                entry.incumbent_epoch(),
                local.history,
                &self.lineage_answers(p, &nodes, view, false),
                rank,
            );
            if resumes || observers == ObserverCopy::Resume {
                self.resume_reserved_handoff(p, entry, local).await;
                return Some(verdict);
            }
            if observers == ObserverCopy::Hold {
                let reason = "another voter holds a longer copy of the lineage an observer was \
                              handing back; hand it back to that voter"
                    .to_string();
                self.hold_lineage(p, reason);
                return Some(verdict);
            }
        }
        match verdict {
            LineageVerdict::Lead if local.kind == LocalKind::Forming => {
                drop(guard);
                self.take_over(p, local.history.epoch.saturating_add(1), false)
                    .await;
                if self.i_lead_raft(p) {
                    self.unhold_lineage(p);
                }
            }
            LineageVerdict::Lead => match self.host_local_lineage(p, local).await {
                Ok(leads) => {
                    drop(guard);
                    if !leads {
                        // A hand-off that never moved the vote left this copy.
                        self.take_over(p, local.history.epoch.saturating_add(1), false)
                            .await;
                    }
                    self.unhold_lineage(p);
                }
                Err(e) => self.hold_lineage(p, format!("its data cannot be resumed: {e:#}")),
            },
            LineageVerdict::Yield(i) => match peer {
                Some(PeerLineage::Leads(theirs)) => match self.lineage_peers(p).0.get(i).copied() {
                    Some(leader) => {
                        let gave_up = view.loss_of(leader, p, theirs.epoch);
                        let further = local.history > theirs && local.history.entries > 0;
                        let keep = further || left_out(&local, gave_up);
                        let theirs = (theirs, gave_up);
                        self.follow_live_leader(p, local, u64::from(leader), theirs, keep)
                            .await;
                    }
                    None => self.hold_lineage(p, reason),
                },
                // The peer takes the partition over; its announcement makes
                // this node a receiver.
                _ => self.hold_lineage(p, reason),
            },
            LineageVerdict::Wait | LineageVerdict::Refuse(_) => self.hold_lineage(p, reason),
        }
        Some(verdict)
    }

    /// Held `p` has no copy on record: its disk could not be read at boot, so
    /// boot hosted nothing. Reads it again. `true`: a copy is on record now and
    /// the gate decides. Without one there is nothing to weigh, and `p` is
    /// hosted as boot would have: as a receiver. The caller holds the rebuild
    /// lock.
    async fn retry_unread_lineage(&self, p: u64) -> bool {
        let hosted = || self.raft.get(p).is_some_and(|m| !m.is_shutdown());
        if hosted() {
            // An announcement hosted it meanwhile; its directory is in use.
            self.unhold_lineage(p);
            return false;
        }
        if !self.lineage_held(p) || !self.lineage_readable(p).await {
            return false;
        }
        if locked(&self.lineage.disk).contains_key(&p) {
            return true;
        }
        if self.promotion_adoption_pending(p) {
            // The announcement's own rebuild hosts the receiver.
            return false;
        }
        let adopted = match self.adoption_record(p) {
            Ok(entry) => entry,
            Err(e) => {
                self.hold_lineage(p, format!("its adoption record cannot be read: {e}"));
                return false;
            }
        };
        let Some(engine) = self
            .retire_and_resolve_engine(p, RebuildEngineMode::Receiver)
            .await
        else {
            self.hold_lineage(p, "it has no healthy engine".to_string());
            return false;
        };
        let transport = self.raft_transport_for_start().await;
        let receiver = if let Some(entry) = adopted {
            self.host_adopted_receiver_locked(p, entry, engine, transport)
                .await
        } else {
            let me = u64::from(self.engine.topology().node_id);
            RaftPartition::bootstrap_receiver_healing(me, p, engine, transport)
                .await
                .map(|part| self.install_member(Arc::new(part)))
        };
        match receiver {
            Ok(()) => self.unhold_lineage(p),
            Err(e) => self.hold_lineage(p, format!("it cannot be hosted as a receiver: {e:#}")),
        }
        false
    }

    /// Resumes the durable receiver of a reserved hand-off once the gate let
    /// it: as the voter it may have become, with proposals held until the
    /// reservation is retired. The caller holds the rebuild lock.
    async fn resume_reserved_handoff(
        &self,
        p: u64,
        entry: crate::adopted_lineage::AdoptedPartition,
        local: LocalLineage,
    ) {
        let Some(engine) = self
            .retire_and_resolve_engine(p, RebuildEngineMode::Receiver)
            .await
        else {
            return self.hold_lineage(p, "it has no healthy engine".to_string());
        };
        let epoch = local.history.epoch;
        locked(&self.lineage.followed_gave_up).remove(&p);
        // The register still names the lineage the hand-off came from.
        locked(&self.lineage.followed).insert(p, epoch);
        let transport = self.raft_transport_for_start().await;
        if let Err(e) = self
            .host_adopted_receiver_locked(p, entry, engine, transport)
            .await
        {
            return self.hold_lineage(p, format!("its hand-off cannot be resumed: {e:#}"));
        }
        // `read_lineage` ranks the copy at the offer or above only when the
        // directory proves that the vote moved here.
        if local.kind == LocalKind::Stamped && epoch >= entry.offered_handoff_epoch() {
            self.register_transferred_epoch(p, epoch);
        }
        self.unhold_lineage(p);
    }

    /// Node `leader` leads `p`: joins it with an empty log. With `keep` (the
    /// local copy reaches further than the leader's, or its lineage began
    /// without it) the copy is kept for the operator.
    ///
    /// An adoption of another lineage (a hand-off its incumbent did not
    /// survive) is replaced by this leader's first, durably: its pin would
    /// refuse the leader's replication, and its record would bring the pin
    /// back after a restart.
    async fn follow_live_leader(
        &self,
        p: u64,
        local: LocalLineage,
        leader: u64,
        (theirs, gave_up): (History, GaveUp),
        keep: bool,
    ) {
        let repin = self.is_adopted_receiver(p);
        if repin {
            if self.promotion_adoption_pending(p) {
                // An announcement is being adopted right now: its rebuild
                // hosts the receiver.
                return self.hold_lineage(p, "it is adopting an announced lineage".to_string());
            }
            // The record makes boot discard the directory: mark it first.
            if keep && !self.mark_copy_kept(p, local) {
                return self.hold_lineage(p, "its diverged copy cannot be kept".to_string());
            }
            if let Err(e) = self.adopt_live_leader(p, theirs.epoch, leader) {
                return self.hold_lineage(p, format!("its adoption cannot be replaced: {e}"));
            }
        }
        if keep && !self.set_copy_aside(p, local).await {
            return;
        }
        if self.raft.get(p).is_none() {
            let me = u64::from(self.engine.topology().node_id);
            let Some(engine) = self
                .retire_and_resolve_engine(p, RebuildEngineMode::Receiver)
                .await
            else {
                return;
            };
            let transport = self.raft_transport_for_start().await;
            let part = RaftPartition::bootstrap_receiver_healing(me, p, engine, transport).await;
            if part.is_ok() {
                self.follow_loss(p, gave_up);
            }
            match part {
                Ok(part) if repin => {
                    self.install_recovered_receiver(p, Arc::new(part), theirs.epoch, leader);
                }
                Ok(part) => self.install_member(Arc::new(part)),
                Err(e) => {
                    self.hold_lineage(p, format!("it cannot be hosted as a receiver: {e:#}"));
                    return;
                }
            }
        }
        self.unhold_lineage(p);
    }

    /// Replaces the adoption of `p`, on disk and then in memory, by the live
    /// `leader`'s lineage at `epoch`, which may be older. A reserved hand-off
    /// ends with it.
    fn adopt_live_leader(&self, p: u64, epoch: u64, leader: u64) -> std::io::Result<()> {
        if let Some(root) = self.observer_promotion_root()
            && crate::adopted_lineage::is_recorded(&root, p)
        {
            let me = u64::from(self.engine.topology().node_id);
            crate::adopted_lineage::record_live_leader(&root, me, p, epoch, leader)?;
        }
        self.end_handoff_attempt(p);
        // The admission guard reads both; the register first, so no moment
        // names a third leader.
        locked(&self.promotion_epoch).insert(p, (epoch, leader));
        locked(&self.receiver_adopted).insert(p, (epoch, leader));
        locked(&self.lineage.followed).insert(p, epoch);
        Ok(())
    }

    /// Hosts this node's own copy of `p`. Returns whether it can lead it: a
    /// copy whose vote is another node's cannot. Fails when a peer's promotion
    /// suspended the core meanwhile (#4312): the copy is of an abandoned
    /// lineage, so this node neither leads it nor takes the partition over.
    /// Fails too when the core stopped: what it holds is unknown then.
    /// Called with the partition's rebuild lock held.
    async fn host_local_lineage(&self, p: u64, local: LocalLineage) -> anyhow::Result<bool> {
        let me = u64::from(self.engine.topology().node_id);
        let engine = self
            .retire_and_resolve_engine(p, RebuildEngineMode::Receiver)
            .await
            .ok_or_else(|| anyhow::anyhow!("no healthy engine"))?;
        // From here on this node holds the copy on record again.
        locked(&self.lineage.followed_gave_up).remove(&p);
        let part = match local.kind {
            LocalKind::Stamped => {
                let epoch = local.history.epoch;
                {
                    let mut register = locked(&self.promotion_epoch);
                    let (seen, leader) = register
                        .get(&p)
                        .copied()
                        .unwrap_or((0, crate::fence::NO_LEADER));
                    anyhow::ensure!(
                        leader == me || crate::fence::wins(seen, leader, epoch, me),
                        "node {leader} announced a newer lineage (epoch {seen})"
                    );
                    register.insert(p, (epoch, me));
                }
                let dir = self
                    .raft_member_dir(p)
                    .ok_or_else(|| anyhow::anyhow!("no data directory"))?;
                let transport = self.raft_transport_for_start().await;
                self.resume_handoff_target(p, engine, transport, dir)
                    .await?
            }
            _ => self
                .host_owned_from_disk(p, engine)
                .await
                .ok_or_else(|| anyhow::anyhow!("its raft log awaits a repair"))??,
        };
        let part = self
            .publish_booted_core(p, part)
            .await
            .map_err(anyhow::Error::msg)?;
        let not_suspended = || {
            anyhow::ensure!(
                !part.is_suspended(),
                "a peer's promotion is not recorded yet"
            );
            Ok(())
        };
        not_suspended()?;
        // A resumed group keeps its membership; a first boot forms one.
        part.initialize(self.sole_voter(me)).await?;
        if local.kind == LocalKind::Stamped {
            locked(&self.lineage.stamped).insert(p, local.history.epoch);
        }
        // From the core, not from its metrics: it answers `initialize` before
        // it publishes them, so they may still name no voter (#5007).
        let voters = part.effective_voter_ids().await;
        // An announcement may have suspended, and so stopped, it since.
        not_suspended()?;
        if voters? != [me] {
            return Ok(false);
        }
        if local.kind == LocalKind::Stamped && !self.engine.topology().observers.is_empty() {
            // An observer may have handed this lineage back (#4673), and the
            // previous process may have stopped before it compacted past that.
            self.start_handed_back_lineage(p, local.history.epoch);
        }
        tracing::info!(
            partition = p,
            epoch = local.history.epoch,
            entries = local.history.entries,
            "leader-durable: node {me} leads this partition from its own data (#4684)"
        );
        Ok(true)
    }

    pub(crate) fn sole_voter(
        &self,
        me: u64,
    ) -> std::collections::BTreeMap<u64, openraft::BasicNode> {
        let addr = self.engine.topology().peer_addr(me as u32).unwrap_or("");
        std::iter::once((me, openraft::BasicNode::new(addr))).collect()
    }

    /// Resumes an owned partition's on-disk log, with the #2241/#2284 legacy
    /// cutover, whose member is still held: publish it with
    /// [`ServerImpl::publish_booted_core`]. `None` when a pending repair keeps
    /// it fenced (which already barred the GC sweep).
    pub(crate) async fn host_owned_from_disk(
        &self,
        p: u64,
        engine: DeepthiHandle,
    ) -> Option<anyhow::Result<HeldPartition>> {
        let me = u64::from(self.engine.topology().node_id);
        let transport = self.raft_transport_for_start().await;
        let dir = if self.lineage_gated() {
            self.raft_member_dir(p)
        } else {
            crate::raft_log_dir_for(p)
        };
        match crate::repair_partition0_or_bar_gc(dir, true, &self.gc_recovery_incomplete) {
            P0Hosting::Host(dir) => Some(
                RaftPartition::bootstrap_member(me, p, engine, transport, dir)
                    .await
                    .map(HeldPartition::from),
            ),
            P0Hosting::OwnerLegacy(dir) => Some(
                crate::promoted_lineage_server::host_legacy_partition_owner(
                    me,
                    p,
                    engine,
                    transport,
                    dir,
                    self.legacy_deploy_source(),
                )
                .await,
            ),
            P0Hosting::Fenced => None,
        }
    }

    /// Recovery tick, per partition: keeps the gate's records current with
    /// the `leader` this node sees.
    pub(crate) async fn track_lineage(&self, p: u64, leader: Option<u64>, view: &LineageView) {
        let me = u64::from(self.engine.topology().node_id);
        let Some(leader) = leader else { return };
        if leader == me {
            locked(&self.lineage.declined).remove(&p);
            if let Some(live) = self.applied_history(p)
                && let Some(disk) = locked(&self.lineage.disk).get_mut(&p)
            {
                disk.history = live;
            }
            // The promotion could not tell the peers while it was not durable.
            if self.settle_durable_lineage(p).await
                && let Some(part) = self.raft.get(p)
            {
                let epoch = self.current_app_epoch(p);
                self.announce_promoted_partition(&part, p, epoch).await;
            }
            return;
        }
        let Some(PeerLineage::Leads(theirs)) =
            u32::try_from(leader).ok().map(|node| view.of(node, p))
        else {
            return;
        };
        // `leader` and `view` were read without the lock. A rebuild since, or
        // one under way, makes this node follow another lineage than they
        // describe: the next tick looks again.
        let Ok(guard) = self.partition_rebuild_lock(p).try_lock_owned() else {
            return;
        };
        let Some(member) = self.raft.get(p) else {
            return;
        };
        let current = crate::raft::named_leader(&member.raft.metrics().borrow_watched());
        let outdated = locked(&self.lineage.followed_gave_up)
            .get(&p)
            .is_some_and(|f| view.asked.is_some_and(|asked| asked < f.since));
        if current != Some(leader) || outdated || self.adopting_a_peer(p) {
            return;
        }
        // The leader began another lineage since: this member still holds the
        // old one, so it takes neither the new epoch nor its loss. The
        // announcement, asked for again in case it was lost, replaces it.
        if self
            .received_epoch(p, leader, &member)
            .is_some_and(|epoch| epoch != theirs.epoch)
        {
            drop(guard);
            if let Ok(node) = u32::try_from(leader) {
                self.solicit_promotions_from(node).await;
            }
            return;
        }
        let from = ReceivedFrom {
            member: Arc::downgrade(&member),
            leader,
            epoch: theirs.epoch,
        };
        locked(&self.lineage.received_from).insert(p, from);
        locked(&self.lineage.followed).insert(p, theirs.epoch);
        let gave_up = view.loss_of(leader as u32, p, theirs.epoch);
        if gave_up != GaveUp::Unknown {
            self.follow_loss(p, gave_up);
        }
        locked(&self.lineage.declined).remove(&p);
        locked(&self.lineage.promotions).remove(&p);
        // This node follows a newer lineage than the one it once led: it must
        // not resume that one after a restart. An owner's directory is
        // replaced by the hand-off instead.
        let superseded = locked(&self.lineage.disk)
            .get(&p)
            .is_some_and(|l| l.kind == LocalKind::Stamped && l.history.epoch < theirs.epoch);
        if superseded
            && !self.engine.topology().is_local(p)
            && self.applied_history(p).is_some()
            && let Some(dir) = self.raft_member_dir(p)
        {
            match self_promotion::unstamp(&dir) {
                Ok(()) => {
                    locked(&self.lineage.disk).remove(&p);
                    locked(&self.lineage.stamped).remove(&p);
                }
                Err(e) => tracing::warn!(
                    partition = p,
                    "leader-durable: cannot withdraw a superseded lineage: {e}"
                ),
            }
        }
    }

    /// The epoch of the lineage that `member` of `p` receives from `leader`: the
    /// one it was installed for, by an announcement or by a hand-off, else the
    /// first one reported for it. `None` while none is known.
    fn received_epoch(&self, p: u64, leader: u64, member: &Arc<RaftPartition>) -> Option<u64> {
        if let Some((epoch, _)) = self.promotion_register(p).filter(|r| r.1 == leader) {
            return Some(epoch);
        }
        // A hand-off offers the epoch after the one its incumbent leads at.
        if let (Some(from), Some(offered)) = self.durable_handoff_receiver_binding(p)
            && from == leader
            && self.is_durable_handoff_receiver(p, member)
        {
            return Some(offered.saturating_sub(1));
        }
        locked(&self.lineage.received_from)
            .get(&p)
            .filter(|f| f.leader == leader && f.member.as_ptr() == Arc::as_ptr(member))
            .map(|f| f.epoch)
    }

    /// Recovery tick: whether this node takes over leaderless `p`. A partition
    /// whose only copy is on this node's disk goes back to the boot path.
    pub(crate) async fn may_take_over(&self, p: u64, view: &LineageView) -> bool {
        let reclaim = !self.reclaim_via_handoff && self.engine.topology().is_local(p);
        self.outranks_peers(p, view, reclaim).await.is_some()
    }

    /// Recovery tick, for a partition that had no leader since this node
    /// started (#4854): once every peer had its time to start, records why
    /// this node does not take it over, which names the silent node the
    /// partition waits for. `true` only when the operator gave that node's
    /// data up.
    pub(crate) async fn may_form_from_empty(&self, p: u64, view: Option<&LineageView>) -> bool {
        let Some(view) = view else { return false };
        self.lineage.peers_settled.load(Ordering::SeqCst)
            && self.may_take_over(p, view).await
            && self.leads_from_empty()
    }

    /// Whether this node wins the ranking for `p` against `view`; says why not.
    async fn outranks_peers(&self, p: u64, view: &LineageView, reclaim: bool) -> Option<Outranks> {
        let local = self.local_copy(p).await;
        let (verdict, reason, gives_up) = match local {
            Ok(local) => {
                let (verdict, _, reason, gives_up) = self.lineage_verdict(p, local, view, reclaim);
                (verdict, reason, gives_up)
            }
            Err(e) => (
                LineageVerdict::Wait,
                format!("its member does not answer: {e:#}"),
                false,
            ),
        };
        let mut declined = locked(&self.lineage.declined);
        if verdict == LineageVerdict::Lead {
            declined.remove(&p);
        } else if declined.get(&p) != Some(&reason) {
            tracing::warn!(
                partition = p,
                "leader-durable: not taking over this partition: {reason} (#4684)"
            );
            declined.insert(p, reason);
        }
        (verdict == LineageVerdict::Lead).then_some(Outranks { gives_up })
    }

    /// [`Self::may_take_over`] without a data directory, where the gate is
    /// off: the replicas are still compared. An observer never takes over.
    pub(crate) async fn may_take_over_ungated(&self, p: u64) -> bool {
        let topology = self.engine.topology();
        if topology.is_local_observer() || !topology.replicas_of(p).contains(&topology.node_id) {
            return false;
        }
        let view = self.ask_lineages(None).await;
        // The kernel ranks histories. Where nobody has one, only the first in
        // line that answers may form the partition.
        let (nodes, rank) = self.lineage_peers(p);
        let empty_first = nodes
            .iter()
            .take(rank)
            .any(|&n| view.of(n, p) == PeerLineage::Empty);
        let blank = matches!(self.local_copy(p).await, Ok(c) if c.history.entries == 0);
        !(blank && empty_first) && self.may_take_over(p, &view).await
    }

    /// Whether the hosted member of `p` is blank while the disk holds a copy:
    /// it must be resumed from there, never promoted as it is. Holds it so.
    pub(crate) async fn hold_if_only_on_disk(&self, p: u64) -> bool {
        let on_disk = matches!(self.received_history(p).await, Ok(None))
            && self.carried_history(p).is_none()
            && locked(&self.lineage.disk)
                .get(&p)
                .is_some_and(|l| l.history.entries > 0);
        if on_disk {
            self.hold_lineage(p, "resuming this node's own data".to_string());
        }
        on_disk
    }

    /// The epoch to claim for `p`: past every lineage this node has seen, so
    /// peers that follow one of them recognise the new one as newer.
    pub(crate) fn lineage_claim(&self, p: u64, requested: u64, view: Option<&LineageView>) -> u64 {
        let Some(view) = view else { return requested };
        let seen = self
            .lineage_peers(p)
            .0
            .into_iter()
            .map(|n| match view.of(n, p) {
                PeerLineage::Holds(h) | PeerLineage::HoldsPart(h) | PeerLineage::Leads(h) => {
                    h.epoch
                }
                _ => 0,
            })
            .fold(self.seed_history(p).epoch, u64::max);
        requested.max(seen.saturating_add(1))
    }

    /// Promotion, before the predecessor is retired: records what the new
    /// lineage carries over.
    pub(crate) fn carry_lineage(&self, p: u64) {
        if self.lineage_gated() {
            let from = self.seed_history(p);
            let mut promotions = locked(&self.lineage.promotions);
            let promotion = promotions.entry(p).or_default();
            promotion.attempting = true;
            promotion.carried = Some(from);
        }
    }

    /// Whether a promotion of `p` is under way on this node and not durable
    /// yet: a restart would go back to the copy it started from.
    pub(crate) fn lineage_forming(&self, p: u64) -> bool {
        locked(&self.lineage.promotions)
            .get(&p)
            .is_some_and(|promotion| promotion.attempting)
    }

    /// Whether this node is replacing its member of `p` by a receiver of an
    /// announced lineage.
    fn adopting_a_peer(&self, p: u64) -> bool {
        let me = u64::from(self.engine.topology().node_id);
        self.promotion_adoption_pending(p)
            && self
                .promotion_register(p)
                .is_some_and(|(_, leader)| leader != me)
    }

    /// Lets `part` accept proposals, unless the lineage it leads is still
    /// forming: [`Self::settle_durable_lineage`] does it then. For every path
    /// that ends some other hold.
    pub(crate) fn release_proposals_unless_forming(&self, p: u64, part: &RaftPartition) {
        if !self.lineage_forming(p) {
            part.release_proposals();
        }
    }

    /// The one way a running node registers a member. A member whose
    /// replication may be held reaches it only through
    /// [`ServerImpl::publish_booted_core`], which settles that. While a
    /// promotion of its partition is not durable, the member is held before
    /// anyone can propose to it, whatever it replaces: a restart would discard
    /// what it accepts.
    /// Decided and installed under the promotions lock, so an attempt that
    /// starts or ends meanwhile sees either the old member or this one.
    pub(crate) fn install_member(&self, part: Arc<RaftPartition>) {
        let promotions = locked(&self.lineage.promotions);
        if promotions
            .get(&part.partition_id)
            .is_some_and(|promotion| promotion.attempting)
        {
            part.hold_proposals();
        }
        self.raft.insert(part);
    }

    /// Shutdown recovery, before it installs `part`, resumed from the log on
    /// disk. If a promotion retired the predecessor and was never settled, that
    /// log is the one it formed, and a restart still discards it. This node is
    /// its sole voter and will lead it, so the promotion goes on with `part`,
    /// even if a later attempt gave up while no member ran.
    pub(crate) async fn resume_promotion(&self, p: u64, part: &RaftPartition) {
        let me = u64::from(self.engine.topology().node_id);
        if self.carried_history(p).is_none()
            || !matches!(part.effective_voter_ids().await, Ok(voters) if voters == [me])
        {
            return;
        }
        if let Some(promotion) = locked(&self.lineage.promotions).get_mut(&p) {
            promotion.attempting = true;
            promotion.installed = true;
        }
    }

    /// Recovery tick: lifts the hold [`Self::install_member`] put on the member
    /// of `p` when its promotion ended without a stamp (aborted, or superseded
    /// by another node's), unless something else still needs it.
    pub(crate) fn release_ended_promotion(&self, p: u64) {
        let held = |part: &Arc<RaftPartition>| part.proposals_held() && !part.is_shutdown();
        if !self.lineage_gated() || !self.raft.get(p).is_some_and(|part| held(&part)) {
            return;
        }
        // Every other hold is put on and recorded under this lock. A rebuild
        // that has it installs another member: the next tick looks again.
        let Ok(_guard) = self.partition_rebuild_lock(p).try_lock_owned() else {
            return;
        };
        if let Some(part) = self.raft.get(p).filter(held)
            && !self.replacement_must_hold_proposals(p)
        {
            self.release_proposals_unless_forming(p, &part);
        }
    }

    /// Test hook: a promotion of `p` that is reserved and not ranked yet.
    #[cfg(test)]
    pub(crate) fn reserve_promotion_for_test(&self, p: u64) {
        locked(&self.lineage.promotions)
            .entry(p)
            .or_default()
            .attempting = true;
        let register = self.promotion_register(p);
        if let Some(promotion) = locked(&self.lineage.promotions).get_mut(&p) {
            promotion.register = register;
        }
    }

    /// Takes leaderless `p` over at `requested` or above: reserves the
    /// promotion, ranks the copies again now that none of them can grow, and
    /// only then claims the epoch and promotes. `false`: another copy wins or
    /// may still grow, so the attempt is over; the recovery tick ranks again.
    pub(crate) async fn take_over(&self, p: u64, requested: u64, reclaim: bool) -> bool {
        if !self.lineage_gated() {
            self.promote_partition(p, requested).await;
            return true;
        }
        let Some(view) = self.reserve_takeover(p, reclaim).await else {
            self.abort_promotion(p);
            return false;
        };
        let Some(epoch) = self.claim_reserved_epoch(p, requested, &view) else {
            self.abort_promotion(p);
            return false;
        };
        tracing::warn!("leader-durable: partition {p} leaderless; self-promoting (epoch {epoch})");
        self.promote_partition(p, epoch).await;
        true
    }

    /// Reserves the promotion of `p`: from here on the peers see it forming.
    /// They stop taking replication before they answer, so the ranking that
    /// follows is final. `None`: do not promote.
    async fn reserve_takeover(&self, p: u64, reclaim: bool) -> Option<LineageView> {
        let topology = self.engine.topology();
        let me = topology.node_id;
        let running = self.raft.get(p).is_some_and(|part| !part.is_shutdown());
        {
            let register = self.promotion_register(p);
            let mut promotions = locked(&self.lineage.promotions);
            let promotion = promotions.entry(p).or_default();
            promotion.attempting = true;
            promotion.installed &= running;
            promotion.register = register;
        }
        if self.adopting_a_peer(p) {
            return None;
        }
        let seal = LineageSeal {
            partition: p,
            candidate: me,
        };
        let view = self.ask_lineages(Some(seal)).await;
        // This node's copy may have grown since: that only ranks it higher.
        let Outranks { gives_up } = self.outranks_peers(p, &view, reclaim).await?;
        if let Some(promotion) = locked(&self.lineage.promotions).get_mut(&p) {
            promotion.gives_up |= gives_up;
        }
        // What it receives after it applied its log would be lost.
        if let Some(part) = self.raft.get(p)
            && !part.seal_inbound(u64::from(me), RECEIVED_BUDGET).await
        {
            return None;
        }
        // Before the claim: the epoch it registers is this node's rank.
        self.apply_received_log(p).await.then_some(view)
    }

    /// Claims the epoch of the reserved promotion of `p`, unless an
    /// announcement was adopted since the reservation.
    pub(crate) fn claim_reserved_epoch(
        &self,
        p: u64,
        requested: u64,
        view: &LineageView,
    ) -> Option<u64> {
        let me = u64::from(self.engine.topology().node_id);
        let past_peers = self.lineage_claim(p, requested, Some(view));
        let reserved = locked(&self.lineage.promotions).get(&p)?.register;
        let mut register = locked(&self.promotion_epoch);
        let current = register.get(&p).copied();
        if current != reserved {
            return None;
        }
        let seen = current.unwrap_or((0, crate::fence::NO_LEADER));
        let epoch = self.self_promotion_claim(seen).max(past_peers);
        register.insert(p, (epoch, me));
        Some(epoch)
    }

    /// The new member of the promotion of `p` is installed: the attempt can
    /// no longer be aborted, only settled or superseded.
    pub(crate) fn promotion_installed(&self, p: u64) {
        if let Some(promotion) = locked(&self.lineage.promotions).get_mut(&p) {
            promotion.installed = true;
        }
    }

    /// Ends a promotion of `p` that did not get as far as its new member: the
    /// peers no longer see it forming, and this node ranks and receives as
    /// before.
    pub(crate) fn abort_promotion(&self, p: u64) {
        let me = u64::from(self.engine.topology().node_id);
        let member = self.raft.get(p).filter(|part| !part.is_shutdown());
        let register = {
            let mut promotions = locked(&self.lineage.promotions);
            let Some(promotion) = promotions.get_mut(&p) else {
                return;
            };
            if promotion.installed && member.is_some() {
                return;
            }
            promotion.attempting = false;
            if member.is_none() && promotion.carried.is_some() {
                // Only the engine holds it now; the next attempt goes on.
                return;
            }
            let register = promotion.register;
            promotions.remove(&p);
            register
        };
        // The claimed epoch would rank the old member as the new lineage.
        {
            let mut epochs = locked(&self.promotion_epoch);
            if epochs.get(&p).is_some_and(|&(_, leader)| leader == me) {
                match register {
                    Some(register) => epochs.insert(p, register),
                    None => epochs.remove(&p),
                };
                locked(&self.promotion_adoption_pending).remove(&p);
            }
        }
        if let Some(part) = member {
            part.unseal_inbound(me, tokio::time::Instant::now());
        }
    }

    /// Recovery tick: this node's member of `p` takes replication again once
    /// the promotion it is sealed for is over, or its node is gone. A
    /// successful one replaces the member instead.
    pub(crate) fn unseal_finished_promotions(&self, p: u64, view: &LineageView) {
        let (Some(part), Some(asked)) = (self.raft.get(p), view.asked) else {
            return;
        };
        let me = u64::from(self.engine.topology().node_id);
        for (candidate, _) in part.sealed_for() {
            let forming = u32::try_from(candidate).is_ok_and(|n| view.may_be_forming(n, p));
            if candidate != me && !forming {
                part.unseal_inbound(candidate, asked);
            }
        }
    }

    /// Promotion, once the predecessor is closed: the empty directory the new
    /// lineage forms in. `None` when the gate is off (a volatile log).
    pub(crate) async fn begin_durable_promotion(
        &self,
        p: u64,
        epoch: u64,
    ) -> std::io::Result<Option<PathBuf>> {
        let Some(dir) = self.raft_member_dir(p).filter(|_| self.lineage_gated()) else {
            return Ok(None);
        };
        let from = self.seed_history(p);
        let gives_up = locked(&self.lineage.promotions)
            .get(&p)
            .is_some_and(|promotion| promotion.gives_up);
        let gave_up = if gives_up {
            GaveUp::new_loss()
        } else {
            self.lineage_gave_up(p).settled()
        };
        let target = dir.clone();
        tokio::task::spawn_blocking(move || self_promotion::begin(&target, epoch, from, gave_up))
            .await
            .map_err(std::io::Error::other)??;
        Ok(Some(dir))
    }

    /// Before a promotion retires the predecessor: whether a manual observer
    /// promotion (`manual`) starts from a copy of `p` that may lack work
    /// ([`may_lack_work`]). No voter answers then, so no peer vouches for it,
    /// and a copy that cannot be read counts as one that does. Any other
    /// promotion carries its lineage on ([`Self::carry_lineage`]).
    pub(crate) async fn promotes_partial_copy(&self, p: u64, manual: bool) -> bool {
        if !manual {
            self.carry_lineage(p);
            return false;
        }
        self.losses_tracked()
            && self.local_copy(p).await.map_or(true, |copy| {
                may_lack_work(copy.history, copy.partial.is_none(), &[])
            })
    }

    /// Puts a manual promotion of a `partial` copy on record before its new
    /// member `part` leads. Not earlier: its log was created in an empty
    /// directory. `None`: not durable, so `part` is retired.
    pub(crate) async fn record_partial_promotion(
        &self,
        p: u64,
        partial: bool,
        part: &RaftPartition,
    ) -> Option<()> {
        if partial && !self.record_observer_loss(p).await {
            retire_uninstalled_member(part).await;
            return None;
        }
        Some(())
    }

    /// Manual observer promotion of a copy that may lack work: durably records
    /// that in the directory `p` forms in, before the new member leads (#5100).
    /// The promotion's commit publishes it ([`Self::follow_recorded_loss`]), and
    /// a rollback deletes it with the directory. `false`: not durable, so the
    /// member must not lead.
    async fn record_observer_loss(&self, p: u64) -> bool {
        let Some(dir) = self.raft_member_dir(p) else {
            return true;
        };
        let loss = tokio::task::spawn_blocking(move || self_promotion::record_loss(&dir))
            .await
            .unwrap_or_else(|e| Err(std::io::Error::other(e)));
        if let Err(e) = &loss {
            tracing::error!(
                partition = p,
                "observer promotion: what the lineage gives up cannot be recorded: {e} (#5100)"
            );
            return false;
        }
        // Until the commit, no peer may count on what the copy gave up before.
        // After a rollback the observer asks its next leader again.
        self.follow_loss(p, GaveUp::Unknown);
        true
    }

    /// This node leads the promoted observer lineage of `p` in its directory,
    /// published now or resumed at boot: from here on it reports the loss that
    /// [`Self::record_observer_loss`] recorded there, if any.
    pub(crate) fn follow_recorded_loss(&self, p: u64) {
        let Some(dir) = self.raft_member_dir(p).filter(|_| self.losses_tracked()) else {
            return;
        };
        match self_promotion::recorded(&dir) {
            Ok((_, loss @ GaveUp::Lost(_))) => self.follow_loss(p, loss),
            Ok(_) => {}
            Err(e) => {
                tracing::error!(
                    partition = p,
                    "observer promotion: what the lineage gave up cannot be read: {e} (#5100)"
                );
                self.follow_loss(p, GaveUp::Unknown);
            }
        }
    }

    /// Makes the lineage this node leads at its promotion epoch survive a
    /// restart, then lets it accept writes. Cheap once done; retried by every
    /// recovery tick until then. `true`: this call made a promotion durable, so
    /// the peers may hear of it now.
    pub(crate) async fn settle_durable_lineage(&self, p: u64) -> bool {
        let epoch = self.current_app_epoch(p);
        if epoch == 0
            || !self.lineage_gated()
            || !self.i_lead_raft(p)
            || locked(&self.lineage.stamped).get(&p) == Some(&epoch)
        {
            return false;
        }
        let _guard = self.partition_rebuild_lock(p).lock_owned().await;
        let (Some(part), Some(dir)) = (self.raft.get(p), self.raft_member_dir(p)) else {
            return false;
        };
        if self.current_app_epoch(p) != epoch
            || self.adopting_a_peer(p)
            || !self.ensure_promotion_seed_snapshot(&part, p).await
        {
            return false;
        }
        // The snapshot must be this member's: a member on a volatile log has
        // none of its own in the directory.
        let live = part
            .raft
            .metrics()
            .borrow_watched()
            .snapshot
            .map(|id| id.index);
        #[cfg(test)]
        let injected = self
            .rebuild_depth_probe
            .fail_lineage_commit
            .load(Ordering::SeqCst);
        #[cfg(not(test))]
        let injected = false;
        let committed = tokio::task::spawn_blocking(move || {
            if injected {
                return Err(std::io::Error::other("injected commit failure"));
            }
            if live.is_none() || crate::raft::durable_snapshot_index(&dir) < live {
                return Ok(None);
            }
            self_promotion::commit(&dir, epoch).map(Some)
        })
        .await
        .unwrap_or_else(|e| Err(std::io::Error::other(e)));
        let gave_up = match committed {
            Ok(Some(gave_up)) => gave_up,
            Ok(None) => return false,
            Err(e) => {
                tracing::error!(
                    partition = p,
                    "leader-durable: the promoted lineage is not durable yet, writes stay \
                     refused and no peer follows it: {e}"
                );
                return false;
            }
        };
        let history = self.applied_history(p).unwrap_or_default();
        locked(&self.lineage.disk).insert(
            p,
            LocalLineage {
                history,
                kind: LocalKind::Stamped,
                gave_up,
            },
        );
        locked(&self.lineage.followed_gave_up).remove(&p);
        locked(&self.lineage.stamped).insert(p, epoch);
        let formed = locked(&self.lineage.promotions).remove(&p).is_some();
        if formed {
            // An attempt that failed before its install left its own mark.
            let me = u64::from(self.engine.topology().node_id);
            let register = locked(&self.promotion_epoch);
            if register.get(&p) == Some(&(epoch, me)) {
                locked(&self.promotion_adoption_pending).remove(&p);
            }
            drop(register);
            part.release_proposals();
        }
        formed
    }

    /// A hand-off receiver replaced the local copy of `p`. Its directory is
    /// stamped with the transferred `epoch`, so a restart knows which lineage
    /// it holds.
    pub(crate) fn stamp_handoff_receiver(&self, p: u64, epoch: Option<u64>) {
        let Some(dir) = self.raft_member_dir(p).filter(|_| self.lineage_gated()) else {
            return;
        };
        if let Err(e) =
            self_promotion::stamp(&dir, epoch.unwrap_or_default(), self.lineage_gave_up(p))
        {
            tracing::warn!(
                partition = p,
                "leader-durable: cannot stamp the hand-off receiver's lineage: {e}"
            );
        }
        locked(&self.lineage.disk).remove(&p);
        locked(&self.lineage.stamped).remove(&p);
        locked(&self.lineage.promotions).remove(&p);
    }

    /// Stamps the durable hand-off target `part` of `p` with the epoch its
    /// reservation assigned, which can be above the offered one. Required
    /// before the vote moves and before proposals are released: work
    /// acknowledged under a lower stamp would lose to a superseded copy after
    /// a restart. `false`: not durable, do neither.
    ///
    /// In `quorum` mode only the receiver of an observer's hand-back is stamped
    /// (#4673): boot then knows the log for one that was handed back. What a
    /// lineage gave up is not tracked there, so the stamp leaves it unknown.
    pub(crate) fn stamp_transferred_epoch(&self, p: u64, part: &RaftPartition) -> bool {
        let reserved = locked(&self.handoff_reservation).get(&p).map(|h| h.epoch);
        let (Some(epoch), Some(dir)) = (reserved, self.raft_member_dir(p)) else {
            return true;
        };
        if !part.has_durable_log() {
            return true;
        }
        if !self.lineage_gated() {
            if self.takes_vote_from_observer(p)
                && let Err(e) = self_promotion::stamp(&dir, epoch, GaveUp::Unknown)
            {
                tracing::error!(
                    partition = p,
                    "observer hand-back: the epoch {epoch} is not durable; the vote stays with \
                     the observer: {e} (#4673)"
                );
                return false;
            }
            return true;
        }
        // The stamp may know more than this process, e.g. after a restart.
        let stamped =
            self_promotion::stamp(&dir, epoch, self.lineage_gave_up(p)).and_then(|gave_up| {
                match gave_up {
                    GaveUp::Unknown => self_promotion::stamp(&dir, epoch, gave_up.settled()),
                    known => Ok(known),
                }
            });
        match stamped {
            Ok(gave_up) => {
                self.follow_loss(p, gave_up);
                true
            }
            Err(e) => {
                tracing::error!(
                    partition = p,
                    "hand-off: the transferred epoch {epoch} is not durable; writes stay \
                     refused: {e} (#4684)"
                );
                false
            }
        }
    }

    /// The one step from "a reserved hand-off made this node the voter of `p`
    /// on `part`" to "this node holds `p` at the transferred epoch": stamps
    /// the log, then raises the promotion register, whether or not the
    /// incumbent's completion ever arrives. Every path that acts on the vote
    /// takes it before the reservation is retired, else an announcement older
    /// than the transferred lineage passes the fence and replaces the voter.
    /// The caller proved the voting role and holds the rebuild lock. `false`:
    /// the epoch is not durable or not readable, so nothing may go on.
    pub(crate) fn take_over_transferred_lineage(&self, p: u64, part: &RaftPartition) -> bool {
        use crate::adopted_lineage_guard::RecordState;
        if !self.stamp_transferred_epoch(p, part) {
            return false;
        }
        // In `quorum` mode only an observer's hand-back is stamped (#4673).
        if !(self.lineage_gated() || self.takes_vote_from_observer(p))
            || !part.has_durable_log()
            || self.adoption_record_state(p) != RecordState::HandoffReserved
        {
            return true;
        }
        let Some(dir) = self.raft_member_dir(p) else {
            return true;
        };
        // The stamp outlives the in-memory reservation, and was made durable
        // before the vote could move.
        match self_promotion::stamped_epoch(&dir) {
            Ok(epoch) => {
                if let Some(epoch) = epoch {
                    self.register_transferred_epoch(p, epoch);
                }
                true
            }
            Err(e) => {
                tracing::error!(
                    partition = p,
                    "hand-off: the transferred epoch cannot be read; writes stay refused: {e} \
                     (#4684)"
                );
                false
            }
        }
    }

    /// Before an announcement of `p` meets the fence: a hand-off that already
    /// moved the vote here counts, though its completion has not arrived. The
    /// caller holds the rebuild lock. `false`: refuse the announcement for now.
    pub(crate) async fn fence_transferred_vote(&self, p: u64) -> bool {
        use crate::adopted_lineage_guard::RecordState;
        let Some(part) = self.raft.get(p) else {
            return true;
        };
        if self.adoption_record_state(p) != RecordState::HandoffReserved {
            return true;
        }
        let me = u64::from(self.engine.topology().node_id);
        if crate::promoted_lineage_server::voting_role_evidence(&part, me).await != Some(true) {
            return true;
        }
        // #4673: in the joint membership of a hand-back the observer still
        // votes, so the register must not name this node yet.
        if !self.lineage_gated() && self.shares_vote_with_observer(&part).await {
            return true;
        }
        self.take_over_transferred_lineage(p, &part)
    }

    /// Raises the promotion register of `p` to this node's own lineage at
    /// `epoch`. Never lowers it, and leaves an announcement that already won
    /// the fence, and whose receiver is still to be built, in place.
    fn register_transferred_epoch(&self, p: u64, epoch: u64) {
        if self.promotion_adoption_pending(p) {
            return;
        }
        let me = u64::from(self.engine.topology().node_id);
        // Read before the register's lock, which is a leaf.
        let from_observer = self.takes_vote_from_observer(p);
        self.note_handed_over_log(p, epoch);
        let mut register = locked(&self.promotion_epoch);
        let (seen, leader) = register
            .get(&p)
            .copied()
            .unwrap_or((0, crate::fence::NO_LEADER));
        if !crate::fence::wins(seen, leader, epoch, me) {
            return;
        }
        register.insert(p, (epoch, me));
        drop(register);
        if from_observer {
            // The completion finds the register moved and starts nothing.
            self.start_handed_back_lineage(p, epoch);
        }
    }
}

fn env_flag_on(value: &str) -> bool {
    matches!(value.trim(), "1" | "true" | "on" | "yes")
}

/// `NANOBPMN_LEAD_FROM_EMPTY=1`: the operator accepts that data only a silent
/// peer holds is lost.
fn lead_from_empty() -> bool {
    std::env::var("NANOBPMN_LEAD_FROM_EMPTY").is_ok_and(|v| env_flag_on(&v))
}

/// Whether a returning owner asks the incumbent for a hand-off: on by default
/// where the promoted lineage is durable, `NANOBPMN_RECLAIM_HANDOFF` decides
/// otherwise.
pub(crate) fn reclaim_via_handoff_from_env(mode: ReplicationMode) -> bool {
    match std::env::var("NANOBPMN_RECLAIM_HANDOFF") {
        Ok(v) if !v.trim().is_empty() => env_flag_on(&v),
        _ => mode == ReplicationMode::LeaderDurable && crate::raft_log_dir_for(0).is_some(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn view(node: u32, report: serde_json::Value) -> LineageView {
        LineageView::default().with_report(node, report)
    }

    /// A recovery asks one leader about one lineage. When what this node
    /// recorded names two leaders, or no epoch, nobody can vouch for the copy.
    #[test]
    fn a_recovery_follows_one_lineage_or_none() {
        let of = |named: &[(Option<u64>, Option<u64>)]| followed_lineage(named, 1);
        let none = (None, None);
        assert_eq!(of(&[(Some(0), Some(3)), none, (Some(0), None)]), (3, 0));
        assert_eq!(of(&[none, (Some(0), Some(2)), (Some(0), None)]), (2, 0));
        assert_eq!(of(&[(Some(0), None), (Some(0), Some(4))]), (4, 0));
        // This node itself, or no leader, names nobody.
        let nobody = (Some(crate::fence::NO_LEADER), Some(8));
        assert_eq!(
            of(&[(Some(1), Some(9)), nobody, (Some(2), Some(5))]),
            (5, 2)
        );
        for unknown in [
            &[(Some(2), Some(9)), (Some(0), Some(1))][..],
            &[(Some(2), Some(9)), none, (Some(0), None)],
            &[(Some(0), None)],
            &[none],
        ] {
            assert_eq!(of(unknown), NO_LINEAGE, "{unknown:?}");
        }
    }

    /// What a peer says is about the lineage it leads at the moment. Anything
    /// else leaves open what the lineage in question gave up.
    #[test]
    fn a_loss_is_read_only_from_the_leader_of_that_lineage() {
        let told = |leads: bool, forming: bool, gave_up: serde_json::Value| {
            let report = serde_json::json!({ "partitions": { "0": {
                "leads": leads, "forming": forming, "gave_up": gave_up,
                "history": { "epoch": 3, "term": 1, "entries": 5 },
            }}});
            view(1, report)
        };
        let lost = || serde_json::json!({ "Lost": 7 });
        assert_eq!(told(true, false, lost()).loss_of(1, 0, 3), GaveUp::Lost(7));
        let nothing = told(true, false, "Nothing".into());
        assert_eq!(nothing.loss_of(1, 0, 3), GaveUp::Nothing);
        assert_eq!(nothing.loss_of(1, 0, 2), GaveUp::Unknown, "another epoch");
        assert_eq!(nothing.loss_of(1, 1, 3), GaveUp::Unknown);
        assert_eq!(nothing.loss_of(2, 0, 3), GaveUp::Unknown, "a silent peer");
        for (leads, forming) in [(false, false), (true, true)] {
            let v = told(leads, forming, "Nothing".into());
            assert_eq!(v.loss_of(1, 0, 3), GaveUp::Unknown);
        }
        // A peer on an older release does not say.
        let old = serde_json::json!({ "partitions": { "0": {
            "leads": true, "history": { "epoch": 3, "term": 1, "entries": 5 },
        }}});
        assert_eq!(view(1, old).loss_of(1, 0, 3), GaveUp::Unknown);
    }

    #[test]
    fn a_copy_is_replaced_only_when_nothing_in_it_was_given_up() {
        let copy = |entries, gave_up| LocalLineage {
            history: History {
                epoch: 0,
                term: 1,
                entries,
            },
            kind: LocalKind::Original,
            gave_up,
        };
        let (nothing, lost) = (GaveUp::Nothing, GaveUp::Lost(7));
        assert!(!left_out(&copy(5, nothing), nothing));
        assert!(!left_out(&copy(5, lost), lost), "of that lineage itself");
        assert!(left_out(&copy(5, nothing), lost));
        assert!(left_out(&copy(5, GaveUp::Lost(8)), lost));
        assert!(left_out(&copy(5, nothing), GaveUp::Unknown));
        assert!(left_out(&copy(5, GaveUp::Unknown), GaveUp::Unknown));
        assert!(!left_out(&copy(0, nothing), GaveUp::Unknown), "empty");
    }

    #[test]
    fn a_report_reads_back_as_what_the_peer_holds() {
        let history = |entries| serde_json::json!({ "epoch": 2, "term": 1, "entries": entries });
        let v = view(
            1,
            serde_json::json!({ "partitions": {
                "0": { "leads": true, "history": history(5) },
                "1": { "leads": false, "history": history(5), "caught_up": true },
                "2": { "leads": false, "history": history(0) },
                "4": { "leads": false, "history": history(5) },
            }}),
        );
        let held = History {
            epoch: 2,
            term: 1,
            entries: 5,
        };
        assert_eq!(v.of(1, 0), PeerLineage::Leads(held));
        assert_eq!(v.of(1, 1), PeerLineage::Holds(held));
        // Also what a peer on an older release says: it vouches for nothing.
        assert_eq!(v.of(1, 4), PeerLineage::HoldsPart(held));
        assert_eq!(v.of(1, 2), PeerLineage::Empty);
        assert_eq!(v.of(1, 3), PeerLineage::Unknown, "an unreadable copy");
        assert_eq!(v.of(2, 0), PeerLineage::Unknown, "a silent peer");
        assert!(
            !v.silent_given_up(1),
            "a peer that does not say gave nothing up"
        );
        let told = serde_json::json!({ "partitions": {
            "1": { "leads": false, "history": history(0), "gives_up_silent": true },
        }});
        let told = view(1, told);
        assert!(told.silent_given_up(1) && !told.silent_given_up(0));
        assert!(v.still_leads(1, 0) && !v.still_leads(1, 1));
        let starting = view(1, serde_json::json!({ "partitions": null }));
        assert_eq!(starting.of(1, 0), PeerLineage::Pending);
        // Unknown progress of a peer that is up is waited for, never a tie.
        let unsure = view(
            1,
            serde_json::json!({ "partitions": { "0": { "leads": false, "history": null } }}),
        );
        assert_eq!(unsure.of(1, 0), PeerLineage::Pending);
        // Neither followed nor passed over, however long it takes.
        let forming = view(
            1,
            serde_json::json!({ "partitions": {
                "0": { "leads": false, "forming": true, "history": history(5) },
            }}),
        );
        assert_eq!(forming.of(1, 0), PeerLineage::Pending);
        assert!(!forming.still_leads(1, 0) && !forming.reports[&1].unsure());
        // It is not waited for forever.
        let mut waited_out = unsure.reports[&1].clone();
        assert!(waited_out.unsure());
        waited_out.forget_unsure();
        assert!(!waited_out.unsure());
        let waited_out = LineageView {
            reports: HashMap::from([(1, waited_out)]),
            ..LineageView::default()
        };
        assert_eq!(waited_out.of(1, 0), PeerLineage::Unknown);
        let connected = LineageView {
            unanswered: vec![1],
            ..LineageView::default()
        };
        assert_eq!(connected.of(1, 0), PeerLineage::Pending);
    }

    /// Three nodes, three replicas each. When node 2 dies, its partitions
    /// split evenly over the survivors.
    #[test]
    fn a_dead_owners_partitions_split_evenly_across_survivors() {
        let mut counts = [0usize; 3];
        for p in [2u64, 5, 8, 11] {
            let order = succession(2, &[2, 0, 1], 3, p);
            assert_eq!(order[0], 2, "a live owner is never displaced");
            let mut all = order.clone();
            all.sort_unstable();
            assert_eq!(all, [0, 1, 2], "every replica is in line once");
            counts[order[1] as usize] += 1;
        }
        assert_eq!(counts, [2, 2, 0]);
    }

    /// Production code registers a member only through `install_member`, which
    /// decides the hold: a direct insert would publish a member that accepts
    /// writes a restart discards.
    #[test]
    fn members_are_registered_only_through_install_member() {
        fn scan(dir: &std::path::Path, found: &mut Vec<String>) {
            for entry in std::fs::read_dir(dir).expect("a source directory") {
                let path = entry.expect("an entry").path();
                let name = path.file_name().unwrap_or_default().to_string_lossy();
                if name.contains("tests") {
                    continue;
                }
                if path.is_dir() {
                    scan(&path, found);
                } else if name.ends_with(".rs") {
                    let source: String = std::fs::read_to_string(&path)
                        .expect("a source file")
                        .split_whitespace()
                        .collect();
                    // Split so that this test does not find itself.
                    for receiver in [".raft", ".raft_registry()"] {
                        let call = format!("{receiver}.insert(");
                        for _ in source.matches(&call) {
                            found.push(name.to_string());
                        }
                    }
                }
            }
        }
        let mut found = Vec::new();
        let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        scan(&src, &mut found);
        assert_eq!(
            found,
            ["self_promotion_server.rs"],
            "use ServerImpl::install_member"
        );
    }
}
