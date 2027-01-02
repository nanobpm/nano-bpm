//! The runner of a layout change (#4337, ADR 0076 section 3).
//!
//! It runs on the leader of the layout group. Before a step sends anything, its
//! start record is committed, with the membership entry that the request expects
//! to replace. So a request of a runner that lost its place, or of a change that
//! was cancelled, is refused where it arrives (C3), and the next runner continues
//! at the same step (C2).

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use nano_server_runtime::cluster_layout::MemberRole;
use nano_server_runtime::layout_change::GrowStep;
use openraft::BasicNode;
use openraft::async_runtime::WatchReceiver as _;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{
    ClusterLayout, Copies, GROWN_VOTERS, GenesisMember, Hello, LayoutChange, LayoutEntry,
    LayoutGroup, LayoutRaft, LayoutRequest, PROPOSE_TIMEOUT, StartedStep, Waiting, to_wire,
};
use crate::oraft::LogId;
use crate::raft::{NodeId, named_leader, retry_while_leader_log_uncommitted};
use crate::raft_net::BoxFuture;

/// How long the runner waits for a partition's leader. A new follower may need
/// a snapshot of the partition first, which its leader makes on request.
const PARTITION_TIMEOUT: Duration = Duration::from_secs(60);

/// Debug hook: names a file with one line, `start <step>` or `finish <step>`, where
/// the step is a [`GrowStep`] as JSON. While the file says so, the runner waits
/// before it does that step, or after the step took effect and before the layout
/// says so. The grow harness kills members there. Unset by default; never set it
/// in production.
pub const DEBUG_PARK_STEP_ENV: &str = "NANOBPMN_DEBUG_PARK_LAYOUT_STEP";

/// The log line once the runner waits there. The content of the file follows.
pub const DEBUG_STEP_PARKED_LINE: &str = "debug: layout change parked at ";

async fn debug_park(point: &str, step: GrowStep) {
    let Some(file) = std::env::var_os(DEBUG_PARK_STEP_ENV).filter(|f| !f.is_empty()) else {
        return;
    };
    let here = format!(
        "{point} {}",
        serde_json::to_string(&step).unwrap_or_default()
    );
    let mut parked = false;
    while std::fs::read_to_string(&file).is_ok_and(|asked| asked.trim() == here) {
        if !parked {
            tracing::warn!("{DEBUG_STEP_PARKED_LINE}{here}");
            parked = true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The copies of a partition, as its leader has them committed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PartitionView {
    /// The membership entry in effect.
    pub entry: LogId,
    /// One set, or two while the membership is joint.
    pub voters: Vec<BTreeSet<u32>>,
    pub learners: BTreeSet<u32>,
    /// The other members that answer and have almost the whole log.
    pub caught_up: BTreeSet<u32>,
}

impl PartitionView {
    fn is_uniform(&self) -> bool {
        self.voters.len() == 1
    }

    /// The voters now, or those a joint membership leads to.
    fn target(&self) -> BTreeSet<u32> {
        self.voters.last().cloned().unwrap_or_default()
    }

    fn has(&self, member: u32) -> bool {
        self.learners.contains(&member) || self.voters.iter().any(|v| v.contains(&member))
    }

    fn copies(&self) -> Copies {
        Copies {
            voters: self.target().into_iter().collect(),
            learners: self.learners.iter().copied().collect(),
        }
    }
}

/// One membership entry the runner asks a partition's leader for.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum PartitionStep {
    AddLearner(u32),
    RemoveLearner(u32),
    /// See [`crate::raft::MembershipStep::Voters`].
    Voters(BTreeSet<u32>),
}

/// The partitions of this member, for the runner.
pub trait PartitionMembers: Send + Sync + 'static {
    /// The copies of `partition`. `None` unless this member leads it, confirmed
    /// by its quorum.
    fn view(&self, partition: u64) -> BoxFuture<'_, Option<PartitionView>>;

    /// Appends one membership entry, only while `expected` is in effect.
    fn change(
        &self,
        partition: u64,
        step: PartitionStep,
        expected: LogId,
    ) -> BoxFuture<'_, Result<(), String>>;

    /// Whether this member's searchable copy of `partition` is complete.
    fn store_is_complete(&self, partition: u64) -> BoxFuture<'_, Result<(), String>>;

    /// Takes over the placement of a newer layout.
    fn follow(&self, layout: &ClusterLayout);
}

fn partition_id(partition: usize) -> u64 {
    u64::try_from(partition).unwrap_or(u64::MAX)
}

/// Whether the runner may send the next request.
enum Progress {
    Finished(Option<Copies>),
    Sent,
}

impl LayoutGroup {
    /// Hands a layout this member has not acted on yet to its partitions.
    pub(super) fn publish(&self) {
        let (Some(partitions), Some(layout)) = (&self.partitions, self.store.layout()) else {
            return;
        };
        let mut seen = self
            .followed
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if *seen < layout.version {
            partitions.follow(&layout);
            *seen = layout.version;
        }
    }

    /// Commits `entry`. `Err` when it is refused, or when it is not known to be
    /// committed: the caller then looks at the layout again.
    async fn propose(&self, raft: &LayoutRaft, entry: LayoutEntry) -> Result<(), String> {
        // An entry without a quorum stays in the log and commits later. Another
        // one would only grow the log.
        let pending = {
            let metrics = raft.metrics();
            let m = metrics.borrow_watched();
            m.last_log_index != m.last_applied.map(|id| id.index)
        };
        if pending {
            return Err("the layout group has entries that are not committed yet".into());
        }
        let done = tokio::time::timeout(PROPOSE_TIMEOUT, raft.client_write(entry))
            .await
            .map_err(|_| "the layout group has no quorum".to_string())?
            .map_err(|e| e.to_string())?;
        self.publish();
        done.data.map_or(Ok(()), Err)
    }

    /// Starts the grow when every member of the settings is there, then runs the
    /// change in progress until it has to wait. Only on the layout leader.
    pub(super) async fn advance(&self, raft: &LayoutRaft, hellos: &[Hello]) -> Result<(), Waiting> {
        if self.partitions.is_none() {
            return Ok(());
        }
        // A runner that stopped half-way, cancelled or not, left two voter sets.
        let joint = {
            let metrics = raft.metrics();
            let m = metrics.borrow_watched();
            let sets = m.membership_config.membership().get_joint_config().clone();
            (sets.len() > 1).then(|| sets.last().cloned().unwrap_or_default())
        };
        if let Some(voters) = joint {
            self.vote_layout(raft, voters).await?;
        }
        let layout = self
            .store
            .layout()
            .ok_or("version 1 is not committed yet")?;
        if layout.change.is_none() {
            // Only version 1 grows by itself. After a cancel the operator decides.
            if !self.settings.growing || layout.version != 1 {
                return Ok(());
            }
            self.start_grow(raft, &layout, hellos).await?;
        }
        while let Some(layout) = self.store.layout()
            && let Some(change) = &layout.change
            && let Some(step) = layout.next_step()
        {
            debug_park("start", step).await;
            match self.run_step(raft, &layout, change, step).await {
                Ok(Progress::Finished(copies)) => {
                    debug_park("finish", step).await;
                    let entry = LayoutEntry::StepFinished {
                        change: change.id,
                        step,
                        copies,
                    };
                    self.propose(raft, entry).await?;
                    tracing::info!("layout change {}: finished {step:?}", change.id);
                }
                Ok(Progress::Sent) => {}
                Err(e) => return Err(format!("layout change {}: {step:?}: {e}", change.id).into()),
            }
        }
        Ok(())
    }

    /// Stores the change that adds the other members of the settings. `hellos` are
    /// of the other members. This one is any member that leads the layout group: the
    /// data to copy is that of member 0.
    async fn start_grow(
        &self,
        raft: &LayoutRaft,
        layout: &ClusterLayout,
        hellos: &[Hello],
    ) -> Result<(), Waiting> {
        let draft = self
            .settings
            .draft()
            .ok_or("these settings describe no layout")?;
        let own = self.measured_hello().await;
        let mut source = None;
        let mut members = Vec::new();
        // Member 0 comes first.
        for (id, wanted) in draft.by_id() {
            let hello = hellos
                .iter()
                .chain([&own])
                .find(|h| h.member == id)
                .ok_or_else(|| format!("member {id} has not answered"))?;
            let Some(offer) = &hello.grow else {
                return Err(Waiting::operator(format!(
                    "member {id} was not started with NANOBPMN_GROW=1, or runs a release without it"
                )));
            };
            if offer.searchable != self.settings.searchable {
                return Err(Waiting::operator(format!(
                    "member {id} has another NANOBPMN_READ_MODEL_REPLICAS"
                )));
            }
            // As a leader, it would not go on with the history stream.
            if offer.history_sink != self.settings.history_sink {
                return Err(Waiting::operator(format!(
                    "only one of this member and member {id} has NANOBPMN_HISTORY_SINK_ENDPOINT"
                )));
            }
            if let Some(other) = hello.draft.as_ref().filter(|d| **d != draft) {
                return Err(Waiting::operator(format!(
                    "member {id} has other settings: {}",
                    draft.differences(other).join(", ")
                )));
            }
            if let Some(reason) = offer.resources.missing() {
                return Err(format!("member {id}: {reason}").into());
            }
            let Some(source) = source else {
                source = Some(&offer.resources);
                continue;
            };
            if let Some(reason) = offer.resources.refusal(source) {
                return Err(Waiting::operator(format!("member {id} {reason}")));
            }
            members.push(GenesisMember {
                address: wanted.address.clone(),
                role: MemberRole::Voting,
                directory_id: hello.directory_id.clone(),
            });
        }
        if members.len().checked_add(1) != Some(GROWN_VOTERS) {
            return Err(Waiting::operator(
                "a cluster can only grow to three nodes".into(),
            ));
        }
        let entry = LayoutEntry::StartGrow {
            base_version: layout.version,
            members,
            searchable: self.settings.searchable,
        };
        Ok(self.propose(raft, entry).await?)
    }

    /// Commits the start record of `step`, unless it is there already.
    async fn begin(
        &self,
        raft: &LayoutRaft,
        change: &LayoutChange,
        step: GrowStep,
        expected: Option<LogId>,
    ) -> Result<(), String> {
        let started = StartedStep { step, expected };
        if change.started == Some(started) {
            return Ok(());
        }
        let entry = LayoutEntry::StepStarted {
            change: change.id,
            started,
            replaces: change.started,
        };
        self.propose(raft, entry).await
    }

    async fn run_step(
        &self,
        raft: &LayoutRaft,
        layout: &ClusterLayout,
        change: &LayoutChange,
        step: GrowStep,
    ) -> Result<Progress, String> {
        let id_of = |member: usize| change.members.get(member).copied().ok_or("no such member");
        let (partition, request) = match step {
            GrowStep::Close => return Ok(Progress::Finished(None)),
            GrowStep::FollowLayout { member } => {
                self.begin(raft, change, step, None).await?;
                self.follow_layout_group(raft, id_of(member)?).await?;
                return Ok(Progress::Finished(None));
            }
            GrowStep::VoteLayout => {
                self.begin(raft, change, step, None).await?;
                for &id in &change.members {
                    has_layout_log(raft, id)?;
                }
                let all = layout.layout_voters.iter().chain(&change.members);
                self.vote_layout(raft, all.map(|&id| id.into()).collect())
                    .await?;
                return Ok(Progress::Finished(None));
            }
            GrowStep::Project { partition, member } => {
                self.begin(raft, change, step, None).await?;
                let request = LayoutRequest::Store {
                    partition: partition_id(partition),
                };
                self.ask(id_of(member)?, &request).await?;
                return Ok(Progress::Finished(None));
            }
            GrowStep::Follow { partition, member } => {
                let id = id_of(member)?;
                let view = self.leader_view(partition).await?;
                if view.has(id) {
                    if !view.caught_up.contains(&id) {
                        return Err(format!("member {id} does not have the whole log yet"));
                    }
                    return Ok(Progress::Finished(Some(view.copies())));
                }
                (partition, (view, PartitionStep::AddLearner(id)))
            }
            GrowStep::Vote { partition } => {
                let view = self.leader_view(partition).await?;
                let mut voters = view.target();
                voters.extend(&change.members);
                if view.is_uniform() {
                    if view.voters.first() == Some(&voters) {
                        return Ok(Progress::Finished(Some(view.copies())));
                    }
                    // From the first entry on, a majority of the new voters must
                    // answer, or the partition stops.
                    if let Some(id) = change.members.iter().find(|m| !view.caught_up.contains(m)) {
                        return Err(format!("member {id} does not follow the partition now"));
                    }
                }
                (partition, (view, PartitionStep::Voters(voters)))
            }
            GrowStep::Settle { partition } => {
                let view = self.leader_view(partition).await?;
                let settled = change
                    .started
                    .is_some_and(|s| s.step == step && s.expected != Some(view.entry));
                if settled && view.is_uniform() {
                    return Ok(Progress::Finished(Some(view.copies())));
                }
                let voters = view.target();
                (partition, (view, PartitionStep::Voters(voters)))
            }
            GrowStep::Unfollow { partition, member } => {
                let id = id_of(member)?;
                let view = self.leader_view(partition).await?;
                if !view.has(id) {
                    return Ok(Progress::Finished(Some(view.copies())));
                }
                (partition, (view, PartitionStep::RemoveLearner(id)))
            }
        };
        let (view, request) = request;
        self.begin(raft, change, step, Some(view.entry)).await?;
        self.ask_leader(partition, request, view.entry).await?;
        Ok(Progress::Sent)
    }

    /// The new member's Raft node answers only once it agreed to the record, and
    /// it does that only when a layout names its data directory.
    async fn follow_layout_group(&self, raft: &LayoutRaft, id: u32) -> Result<(), String> {
        let node = NodeId::from(id);
        let known = {
            let metrics = raft.metrics();
            let m = metrics.borrow_watched();
            m.membership_config.membership().get_node(&node).is_some()
        };
        if !known {
            let add = retry_while_leader_log_uncommitted(|| {
                raft.add_learner(node, BasicNode::default(), false)
            });
            tokio::time::timeout(PROPOSE_TIMEOUT, add)
                .await
                .map_err(|_| "the layout group has no quorum".to_string())?
                .map_err(|e| e.to_string())?;
        }
        has_layout_log(raft, id)
    }

    /// Makes `voters` the voters of the layout group, in both phases. If only the
    /// first one is done, the next call does the second.
    async fn vote_layout(&self, raft: &LayoutRaft, voters: BTreeSet<NodeId>) -> Result<(), String> {
        let done = {
            let metrics = raft.metrics();
            let m = metrics.borrow_watched();
            *m.membership_config.membership().get_joint_config() == [voters.clone()]
        };
        if done {
            return Ok(());
        }
        let change =
            retry_while_leader_log_uncommitted(|| raft.change_membership(voters.clone(), true));
        tokio::time::timeout(PROPOSE_TIMEOUT, change)
            .await
            .map_err(|_| "the layout group has no quorum".to_string())?
            .map(|_| ())
            .map_err(|e| e.to_string())
    }

    /// Sends `request` to a member, or answers it here.
    async fn ask(&self, member: u32, request: &LayoutRequest) -> Result<Value, String> {
        let request = to_wire(request)?;
        if member == self.member() {
            return Box::pin(self.handle(request)).await;
        }
        self.transport
            .request(member, request, PARTITION_TIMEOUT)
            .await
            .map_err(String::from)
    }

    /// Asks every member, because only the leader answers and any can lead. A
    /// member that is down must not delay the answer of the leader.
    async fn views(&self, partition: usize) -> BTreeMap<u32, PartitionView> {
        use futures_util::StreamExt as _;
        let request = LayoutRequest::View {
            partition: partition_id(partition),
        };
        let request = &request;
        let mut asks: futures_util::stream::FuturesUnordered<_> = (0u32..)
            .take(self.settings.topology.peers.len())
            .map(|id| async move {
                let answer = self.ask(id, request).await.ok()?;
                let view: Option<PartitionView> = serde_json::from_value(answer).ok()?;
                Some((id, view?))
            })
            .collect();
        let mut views = BTreeMap::new();
        while views.is_empty()
            && let Some(answer) = asks.next().await
        {
            views.extend(answer);
        }
        views
    }

    async fn leader_view(&self, partition: usize) -> Result<PartitionView, String> {
        let views = self.views(partition).await;
        views
            .into_values()
            .next()
            .ok_or_else(|| format!("no member leads partition {partition} now"))
    }

    async fn ask_leader(
        &self,
        partition: usize,
        step: PartitionStep,
        expected: LogId,
    ) -> Result<(), String> {
        let views = self.views(partition).await;
        let leader = views.keys().next();
        let leader = leader.ok_or_else(|| format!("no member leads partition {partition} now"))?;
        let request = LayoutRequest::Change {
            partition: partition_id(partition),
            step,
            expected,
        };
        self.ask(*leader, &request).await.map(|_| ())
    }

    /// Asks for the change in progress to be cancelled, or for a new try to grow
    /// after that. Only the leader of the layout group does it.
    pub async fn request(&self, what: ChangeRequest) -> Result<(), String> {
        let raft = self.raft.get().ok_or("the layout group is not formed")?;
        let leader = named_leader(&raft.metrics().borrow_watched());
        if leader != Some(self.member().into()) {
            return Err(match leader {
                Some(id) => format!("member {id} leads the layout group; ask it"),
                None => "the layout group has no leader now".into(),
            });
        }
        let layout = self.store.layout().ok_or("the cluster has no layout yet")?;
        match (what, &layout.change) {
            (ChangeRequest::Cancel, Some(change)) => {
                self.propose(raft, LayoutEntry::Cancel { change: change.id })
                    .await
            }
            (ChangeRequest::Cancel, None) => Err("no layout change is in progress".into()),
            (ChangeRequest::Grow, _) => {
                // All of them: a member that holds the record also has an offer.
                let hellos = self.ask_hellos(&BTreeSet::new()).await?;
                self.start_grow(raft, &layout, &hellos)
                    .await
                    .map_err(|w| w.reason)
            }
        }
    }
}

/// What an operator can ask of the layout leader.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChangeRequest {
    Grow,
    Cancel,
}

/// Whether member `id` has the whole layout log now.
fn has_layout_log(raft: &LayoutRaft, id: u32) -> Result<(), String> {
    let metrics = raft.metrics();
    let m = metrics.borrow_watched();
    let matched = m
        .replication
        .as_ref()
        .and_then(|r| r.get(&NodeId::from(id)).copied().flatten());
    if matched.is_some() && matched.map(|id| id.index) >= m.last_log_index {
        Ok(())
    } else {
        Err(format!("member {id} does not have the layout yet"))
    }
}
