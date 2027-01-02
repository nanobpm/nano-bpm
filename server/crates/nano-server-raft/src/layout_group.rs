//! The layout group: the small Raft group that stores the cluster layout
//! (#4714, ADR 0076 section 2).
//!
//! It is separate from every partition. Its log is always durable and always
//! acknowledged by a quorum, whatever replication mode the partitions use. Up
//! to five voting members vote in it, and every other member is a learner, so
//! each member has the layout on its own disk.
//!
//! At start a member takes its placement from the layout, or from the record it
//! agreed to ([`LayoutStore::placement`]). Votes, leadership and writes of the
//! partitions come from their own Raft groups (V3), and they do not wait for
//! this group (V5).
//!
//! # How a cluster forms it
//!
//! A new cluster and one that ran before there were layouts do the same. The
//! second kind works from the placement its settings give until then, and version
//! 1 says exactly that, so nothing moves.
//!
//! Members exchange [`Hello`]s until the group is complete. Each has the member's
//! data directory id, and either the *record* it agreed to or, before that, what
//! its own settings give. A record is a [`Genesis`]: all that version 1 of the
//! layout is computed from, with the directory id of every member and the first
//! voters.
//!
//! 1. The lowest voting member makes the record, once **every** member has
//!    answered and none holds one. It needs all of them for their directory ids,
//!    and to know that all have the same settings: they place partitions by them
//!    now, and version 1 can describe only one placement. An older release does
//!    not answer. A member can also block the record ([`LayoutSettings::blocked`]).
//!    It asks all of them twice, because answers from different moments prove
//!    nothing about one moment (`LayoutGroup::make_record`).
//! 2. A member agrees to a record if it computes the same one from its own
//!    settings and the record names its own directory. It writes the record to
//!    disk first, and never agrees to another one.
//! 3. When a majority of the voting members holds the record, each member writes
//!    the first membership to its log and only then runs its Raft node. A member
//!    that gets a Raft message first does the same: its sender saw the majority.
//!    So no vote is ever stored without the voters it belongs to.
//! 4. The leader commits the record as version 1 and adds the learners.
//!
//! Two majorities share a member, and a member agrees once, so two groups
//! cannot form (V1), unless a majority loses its disks. `formation_model.rs`
//! checks this for every order of agreements, lost disks and delayed messages.
//! A member whose directory was emptied is not in the record, so it starts no
//! Raft node and never votes. Replacing it is a later slice.
//!
//! # Message size
//!
//! A receiver drops the link that brings a message over its size limit, and the
//! partitions use that link too. So no message has a part per partition: each
//! member computes the placement from the [`Genesis`]. And no message is sent over
//! [`MAX_MESSAGE_BYTES`], which every configuration accepts.

use std::collections::BTreeSet;
use std::io::Cursor;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use nano_server_runtime::cluster::Topology;
use nano_server_runtime::cluster_layout::{
    Layout, LayoutMember, LayoutStance, MAX_LAYOUT_VOTERS, MemberRole, MemberState,
    PartitionPlacement, StartDecision, first_layout_voters, genesis_placement, is_majority,
};
use nano_server_runtime::layout_change::GrowStep;
use openraft::async_runtime::{Instant as _, WatchReceiver};
use openraft::error::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::v2::RaftNetworkV2;
use openraft::network::{RPCOption, RaftNetworkFactory};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, VoteRequest, VoteResponse,
};
use openraft::{BasicNode, Config, SnapshotPolicy, alias};
use openraft_legacy::network_v1::{ChunkedSnapshotReceiver, InstallSnapshotRequest};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::OnceCell;

use crate::oraft::LogId;
use crate::peer::{PeerResult, PeerSet};
use crate::raft::{NodeId, retry_while_leader_log_uncommitted};
use crate::raft_net::{
    AppendEntriesResponse, BoxFuture, MIN_CLUSTER_WS_MESSAGE_BYTES, MIN_RPC_PAYLOAD_BYTES,
    TransportError, append_entries_split_hint, append_result, prefix_response,
    send_snapshot_in_chunks, snapshot_chunk_bytes_for_cap,
};

mod change;
mod measure;
mod origin;
mod runner;
mod store;

use change::GROWN_VOTERS;
pub use change::{Copies, LayoutChange, StartedStep};
use measure::Measurement;
use origin::Origin;
pub use origin::OriginWatch;
pub use runner::{
    ChangeRequest, DEBUG_PARK_STEP_ENV, DEBUG_STEP_PARKED_LINE, PartitionMembers, PartitionStep,
    PartitionView,
};
pub use store::{
    DEBUG_LAYOUT_PARKED_LINE, DEBUG_PARK_LAYOUT_ENV, LAYOUT_FILE, LAYOUT_MILESTONES, LayoutStore,
};

openraft::declare_raft_types!(
    /// The Raft type configuration of the layout group. The answer to an entry is
    /// why it changed nothing, if so.
    pub LayoutConfig:
        D = LayoutEntry,
        R = Option<String>,
);

type LayoutRaft = openraft::Raft<LayoutConfig, LayoutStore>;

/// How long a member waits for the answer to a [`Hello`].
const HELLO_TIMEOUT: Duration = Duration::from_secs(3);
/// How long the leader waits for one of its own proposals to commit.
const PROPOSE_TIMEOUT: Duration = Duration::from_secs(5);
/// The pause between two steps while the group is not complete, and after.
const FORMING_PAUSE: Duration = Duration::from_secs(1);
const SETTLED_PAUSE: Duration = Duration::from_secs(5);
/// The largest request or answer: the smallest limit a member can have, less room
/// for the frame around it.
const MAX_MESSAGE_BYTES: usize = MIN_CLUSTER_WS_MESSAGE_BYTES - 1024;

/// One entry of the layout log.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum LayoutEntry {
    /// Version 1.
    Genesis(Genesis),
    /// Adds the members and stores the change that makes them voters, at once.
    #[serde(rename_all = "camelCase")]
    StartGrow {
        base_version: u64,
        members: Vec<GenesisMember>,
        /// Whether each new member also keeps a searchable copy.
        searchable: bool,
    },
    /// Committed before a step sends anything.
    StepStarted {
        change: u64,
        started: StartedStep,
        /// The start record its runner saw. Any other one belongs to a runner
        /// that got further, and may have sent a newer request.
        replaces: Option<StartedStep>,
    },
    /// The result of the step is committed or durable where it happened (C4).
    StepFinished {
        change: u64,
        step: GrowStep,
        /// The copies of the step's partition now, if it changes them.
        copies: Option<Copies>,
    },
    Cancel {
        change: u64,
    },
}

impl std::fmt::Display for LayoutEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LayoutEntry::Genesis(genesis) => write!(f, "Genesis({})", genesis.cluster_id),
            LayoutEntry::StartGrow { base_version, .. } => {
                write!(f, "StartGrow(from version {base_version})")
            }
            LayoutEntry::StepStarted {
                change, started, ..
            } => write!(f, "StepStarted({change}, {:?})", started.step),
            LayoutEntry::StepFinished { change, step, .. } => {
                write!(f, "StepFinished({change}, {step:?})")
            }
            LayoutEntry::Cancel { change } => write!(f, "Cancel({change})"),
        }
    }
}

/// All that version 1 is computed from. Its size does not depend on the number of
/// partitions, so it fits in one message.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Genesis {
    pub cluster_id: String,
    pub replication_mode: String,
    pub replication_factor: u32,
    pub num_partitions: u32,
    /// Indexed by member id.
    pub members: Vec<GenesisMember>,
    pub layout_voters: Vec<u32>,
}

/// One member of a [`Genesis`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GenesisMember {
    pub address: String,
    pub role: MemberRole,
    pub directory_id: String,
}

impl Genesis {
    /// Version 1. `None` when no layout can describe it.
    pub fn layout(&self) -> Option<ClusterLayout> {
        let is_observer: Vec<bool> = self
            .members
            .iter()
            .map(|m| m.role == MemberRole::Observer)
            .collect();
        let layout = genesis_placement(&is_observer, self.num_partitions, self.replication_factor)?;
        Some(ClusterLayout {
            cluster_id: self.cluster_id.clone(),
            generation: layout.generation,
            version: layout.version,
            replication_mode: self.replication_mode.clone(),
            replication_factor: self.replication_factor,
            members: layout
                .members
                .into_iter()
                .zip(&self.members)
                .map(|(m, member)| ClusterMember {
                    id: m.id,
                    address: member.address.clone(),
                    role: m.role,
                    state: m.state,
                    directory_id: member.directory_id.clone(),
                })
                .collect(),
            partitions: layout.partitions,
            layout_voters: self.layout_voters.clone(),
            change: None,
        })
    }

    /// The settings in which `other` differs. The addresses may have credentials,
    /// so they are not repeated.
    fn differences(&self, other: &Genesis) -> Vec<String> {
        let mut out = Vec::new();
        let mut compare = |setting: &str, own: String, others: String| {
            if own != others {
                out.push(format!("{setting} is {own} here and {others} there"));
            }
        };
        let observers = |g: &Genesis| {
            let ids: Vec<String> = g
                .by_id()
                .filter(|(_, m)| m.role == MemberRole::Observer)
                .map(|(id, _)| id.to_string())
                .collect();
            match ids.is_empty() {
                true => "empty".to_string(),
                false => ids.join(","),
            }
        };
        compare(
            "NANOBPMN_PARTITIONS",
            self.num_partitions.to_string(),
            other.num_partitions.to_string(),
        );
        compare(
            "NANOBPMN_RF",
            self.replication_factor.to_string(),
            other.replication_factor.to_string(),
        );
        compare(
            "NANOBPMN_REPLICATION",
            self.replication_mode.clone(),
            other.replication_mode.clone(),
        );
        compare("NANOBPMN_OBSERVERS", observers(self), observers(other));
        let addresses =
            |g: &Genesis| -> Vec<String> { g.members.iter().map(|m| m.address.clone()).collect() };
        if addresses(self) != addresses(other) {
            out.push("NANOBPMN_NODES is not the same list".into());
        } else if self.cluster_id != other.cluster_id {
            out.push("the data directories are from different clusters".into());
        }
        out
    }

    /// The members with their ids.
    fn by_id(&self) -> impl Iterator<Item = (u32, &GenesisMember)> + Clone {
        (0u32..).zip(&self.members)
    }

    /// Whether `holders` are a majority of the voting members.
    fn majority_in(&self, holders: &BTreeSet<u32>) -> bool {
        let voting = self.by_id().filter(|(_, m)| m.role == MemberRole::Voting);
        let holding = voting
            .clone()
            .filter(|(id, _)| holders.contains(id))
            .count();
        is_majority(holding, voting.count())
    }

    fn directory_of(&self, member: u32) -> Option<&str> {
        self.members
            .get(usize::try_from(member).ok()?)
            .map(|m| m.directory_id.as_str())
    }

    /// Names this group on the wire. An emptied directory changes the id of its
    /// member, so a message meant for the old one is refused.
    fn group_id(&self) -> String {
        let mut id = self.cluster_id.clone();
        for m in &self.members {
            id.push('/');
            id.push_str(&m.directory_id);
        }
        id
    }
}

/// One member of the stored layout.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClusterMember {
    pub id: u32,
    pub address: String,
    pub role: MemberRole,
    pub state: MemberState,
    /// The id of its data directory (`node-identity.json`).
    pub directory_id: String,
}

/// The stored layout (ADR 0076 section 1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClusterLayout {
    pub cluster_id: String,
    pub generation: u64,
    pub version: u64,
    pub replication_mode: String,
    pub replication_factor: u32,
    /// Indexed by member id.
    pub members: Vec<ClusterMember>,
    /// Indexed by partition id.
    pub partitions: Vec<PartitionPlacement>,
    /// The voters of the layout group after the last finished step. Its Raft
    /// membership says who votes now.
    pub layout_voters: Vec<u32>,
    /// The change in progress.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change: Option<LayoutChange>,
}

impl ClusterLayout {
    /// Whether no grow has finished. A cancelled one leaves it so.
    fn can_grow(&self) -> bool {
        let joining = |m: &ClusterMember| m.state == MemberState::Joining;
        self.members.len() == 1 || self.members.iter().any(joining)
    }

    fn kernel_layout(&self) -> Layout {
        Layout {
            generation: self.generation,
            version: self.version,
            members: self
                .members
                .iter()
                .map(|m| LayoutMember {
                    id: m.id,
                    role: m.role,
                    state: m.state,
                })
                .collect(),
            partitions: self.partitions.clone(),
        }
    }

    /// Whether this release can run on this layout.
    pub fn start_decision(&self) -> StartDecision {
        self.kernel_layout().start_decision()
    }

    /// The cluster as member `node_id` sees it. `peers` are the addresses of the
    /// members, by id.
    pub fn topology(&self, node_id: u32, peers: Vec<String>) -> Topology {
        Topology::from_layout(
            node_id,
            peers,
            self.replication_factor,
            self.kernel_layout(),
        )
    }

    /// Where the partitions are, with the members that are joining (see
    /// [`Layout::hosted_placement`]).
    pub fn hosted_placement(&self) -> Vec<PartitionPlacement> {
        self.kernel_layout().hosted_placement()
    }

    pub fn addresses(&self) -> Vec<String> {
        self.members.iter().map(|m| m.address.clone()).collect()
    }
}

/// Says why version 1 must not be made now, if so.
pub type Blocked = Arc<dyn Fn() -> Option<String> + Send + Sync>;

/// Measures what this member has for the copies of a grow, or says why it cannot. It
/// may block.
pub type AskResources = Arc<dyn Fn() -> Result<Resources, String> + Send + Sync>;

/// This member and the settings version 1 is computed from.
#[derive(Clone)]
pub struct LayoutSettings {
    pub cluster_id: String,
    pub directory_id: String,
    pub replication_mode: String,
    pub topology: Topology,
    /// How the settings of this member differ from the layout, for the status.
    pub differences: Vec<String>,
    /// Asked before this member takes part in making version 1.
    pub blocked: Blocked,
    /// Whether the cluster starts from member 0 alone and grows (#4337).
    pub growing: bool,
    /// Whether this member keeps a searchable copy of what it votes in.
    pub searchable: bool,
    /// Whether this member sends its history to an external target (#4595).
    pub history_sink: bool,
    /// Asked while the cluster can still grow (S1).
    pub resources: AskResources,
}

impl LayoutSettings {
    /// The record for these settings, given the directory id of every member and
    /// which voting members agree. `None` when they are no majority.
    fn genesis(&self, directories: &[String], agrees: impl Fn(u32) -> bool) -> Option<Genesis> {
        let t = &self.topology;
        let num_partitions = u32::try_from(t.num_partitions).ok()?;
        if num_partitions == 0 || ![self.founders(), t.peers.len()].contains(&directories.len()) {
            return None;
        }
        let members: Vec<GenesisMember> = (0u32..)
            .zip(t.peers.iter().zip(directories))
            .map(|(id, (address, directory))| GenesisMember {
                address: address.clone(),
                role: match t.observers.contains(&id) {
                    true => MemberRole::Observer,
                    false => MemberRole::Voting,
                },
                directory_id: directory.clone(),
            })
            .collect();
        let stances: Vec<LayoutStance> = (0u32..)
            .zip(&members)
            .map(|(id, m)| match m.role {
                MemberRole::Observer => LayoutStance::Observer,
                MemberRole::Voting if agrees(id) => LayoutStance::Agreed,
                MemberRole::Voting => LayoutStance::Silent,
            })
            .collect();
        Some(Genesis {
            cluster_id: self.cluster_id.clone(),
            replication_mode: self.replication_mode.clone(),
            replication_factor: t.replication_factor,
            num_partitions,
            members,
            layout_voters: first_layout_voters(&stances)?.as_slice().to_vec(),
        })
    }

    /// The record all members make when they have these settings, and
    /// `directories` by id.
    pub fn first_layout(&self, directories: &[String]) -> Option<Genesis> {
        self.genesis(directories, |_| true)
    }

    /// How many of the members version 1 has.
    fn founders(&self) -> usize {
        match self.growing {
            true => 1,
            false => self.topology.peers.len(),
        }
    }

    /// Whether this member was added to a cluster that has a layout.
    fn is_joining(&self) -> bool {
        usize::try_from(self.topology.node_id).is_ok_and(|id| id >= self.founders())
    }

    /// Everything a layout takes from the settings alone. Members with an equal
    /// draft agree to the same record. While the cluster grows it has all members.
    fn draft(&self) -> Option<Genesis> {
        self.first_layout(&vec![String::new(); self.topology.peers.len()])
    }

    /// Why this member cannot agree to `record`, if it cannot.
    fn objection(&self, record: &Genesis) -> Option<String> {
        let directories: Vec<String> = record
            .members
            .iter()
            .map(|m| m.directory_id.clone())
            .collect();
        // Only the proposer knows who agreed. The voters are possible if they
        // follow from some majority: all others below the last voter did not agree,
        // and those above it may have only if the list is full.
        let voters = &record.layout_voters;
        let full = voters.len() == MAX_LAYOUT_VOTERS;
        let agrees = |id| voters.contains(&id) || (full && voters.iter().all(|&v| v < id));
        // A grown cluster still has the record of its first member.
        if record.members.len() != self.founders() {
            Some(
                "the cluster grew from one node, or it did not, and the settings of this \
                 member say otherwise (NANOBPMN_GROW)"
                    .into(),
            )
        } else if record.directory_of(self.topology.node_id) != Some(self.directory_id.as_str()) {
            Some("the cluster layout knows another data directory for this member".into())
        } else if self.genesis(&directories, agrees).as_ref() != Some(record) {
            let differs = self.draft().map(|own| own.differences(record));
            Some(format!(
                "the settings of this member differ from those the cluster layout was made \
                 from: {}",
                differs.unwrap_or_default().join(", ")
            ))
        } else {
            None
        }
    }

    /// What this member says about itself when it holds `record`. Its resources are
    /// not measured.
    fn hello(&self, record: Option<Genesis>, layout: Option<&ClusterLayout>) -> Hello {
        let founders = record.as_ref().map_or(usize::MAX, |r| r.members.len());
        let joined = layout.map_or(&[][..], |l| l.members.get(founders..).unwrap_or_default());
        let (draft, blocked) = match record {
            Some(_) => (None, None),
            None => (self.draft(), (self.blocked)()),
        };
        Hello {
            member: self.topology.node_id,
            directory_id: self.directory_id.clone(),
            draft,
            record,
            blocked,
            joined: joined
                .iter()
                .map(|m| (m.id, m.directory_id.clone()))
                .collect(),
            grow: (self.growing && layout.is_none_or(ClusterLayout::can_grow)).then(|| GrowOffer {
                searchable: self.searchable,
                history_sink: self.history_sink,
                resources: Resources::unmeasured("nobody asked for it"),
            }),
        }
    }

    /// The record this member makes, if it is the lowest voting member, and every
    /// member answered and has the same settings. `own` is its own [`Hello`]. None
    /// of `hellos` holds a record then: the caller agreed to it.
    fn propose(&self, own: &Hello, hellos: &[Hello]) -> Result<Genesis, Waiting> {
        let topology = &self.topology;
        if self.growing {
            // The others join later. This member has the data, so no other one can
            // make the record, and the start refuses it without the data.
            if self.is_joining() {
                return Err("member 0 has not named this member yet".into());
            }
            return self
                .first_layout(std::slice::from_ref(&self.directory_id))
                .ok_or_else(|| "these settings describe no layout".into());
        }
        let draft = self.draft().ok_or("these settings describe no layout")?;
        for h in hellos.iter().chain([own]) {
            if let Some(reason) = &h.blocked {
                return Err(Waiting::operator(format!("member {}: {reason}", h.member)));
            }
            // It has a record this member could not see yet.
            let Some(other) = &h.draft else {
                return Err(format!("member {} has not sent its settings", h.member).into());
            };
            if *other != draft {
                return Err(Waiting::operator(format!(
                    "member {} has other settings: {}",
                    h.member,
                    draft.differences(other).join(", ")
                )));
            }
        }
        let mut directories = Vec::with_capacity(topology.peers.len());
        let mut silent = Vec::new();
        for id in (0u32..).take(topology.peers.len()) {
            if id == topology.node_id {
                directories.push(self.directory_id.clone());
            } else if let Some(h) = hellos.iter().find(|h| h.member == id) {
                directories.push(h.directory_id.clone());
            } else {
                silent.push(id);
            }
        }
        if !silent.is_empty() {
            return Err(format!("members {silent:?} have not answered").into());
        }
        let first = (0u32..)
            .take(topology.peers.len())
            .find(|id| !topology.observers.contains(id));
        if first != Some(topology.node_id) {
            return Err("the first member has not proposed it".into());
        }
        self.first_layout(&directories)
            .ok_or_else(|| "these settings describe no layout".into())
    }
}

/// What a member brings to a grow. Member 0 checks it before the change starts.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GrowOffer {
    /// See [`LayoutSettings::searchable`].
    pub searchable: bool,
    /// See [`LayoutSettings::history_sink`].
    #[serde(default)]
    pub history_sink: bool,
    pub resources: Resources,
}

/// Where a member keeps its documents.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Documents {
    #[default]
    InMemory,
    /// In a directory where this process left `mark`, and found `found`.
    Directory {
        mark: String,
        found: BTreeSet<String>,
    },
    /// In a directory whose marks cannot be read, for this reason. It is not known
    /// to be the directory of any other member, not even of one with the same reason.
    Unknown(String),
}

impl Documents {
    /// Whether two members keep their documents in one place: each finds the mark
    /// of the other. One direction is not enough, because a directory copied from
    /// the one to the other has the mark of the one.
    fn is_shared_with(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::InMemory, Self::InMemory) => true,
            (
                Self::Directory { mark, found },
                Self::Directory {
                    mark: other_mark,
                    found: other_found,
                },
            ) => found.contains(other_mark) && other_found.contains(mark),
            _ => false,
        }
    }
}

/// What a member has for the copies of a grow (ADR 0076, S1).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Resources {
    pub documents: Documents,
    /// Free disk space for its data, if it can be measured.
    pub free_bytes: Option<u64>,
    /// The size of its data.
    pub data_bytes: u64,
}

/// Begins the reason in [`Documents::Unknown`] when nothing of a member is known.
const UNMEASURED: &str = "its data is not measured: ";

impl Resources {
    /// What a member offers that has no measurement, for the reason `why`. Nothing
    /// fits it, so it can never pass a check as a member without data.
    fn unmeasured(why: &str) -> Self {
        Self {
            documents: Documents::Unknown(format!("{UNMEASURED}{why}")),
            free_bytes: Some(0),
            data_bytes: u64::MAX,
        }
    }

    /// Why there is no measurement, if so.
    fn missing(&self) -> Option<&str> {
        match &self.documents {
            Documents::Unknown(e) if e.starts_with(UNMEASURED) => Some(e),
            _ => None,
        }
    }

    /// Why a member with `self` cannot get a copy of all data of `source`.
    fn refusal(&self, source: &Self) -> Option<String> {
        if let Documents::Unknown(e) = &self.documents {
            return Some(format!("cannot use its document directory: {e}"));
        }
        if let Documents::Unknown(e) = &source.documents {
            return Some(format!(
                "cannot be compared with member 0, which cannot use its document directory: {e}"
            ));
        }
        if !self.documents.is_shared_with(&source.documents) {
            return Some(
                "does not have the same document directory as member 0. Documents are not \
                 copied: every member must mount one shared directory \
                 (NANOBPM_DOCUMENT_STORE_PATH)"
                    .into(),
            );
        }
        match self.free_bytes {
            Some(free) if free < source.data_bytes => Some(format!(
                "has {free} bytes of free disk space, and the data of member 0 needs {}",
                source.data_bytes
            )),
            _ => None,
        }
    }
}

/// What a member says about itself while the group forms.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Hello {
    pub member: u32,
    pub directory_id: String,
    /// The [`LayoutSettings::draft`] of its settings, until it has a record.
    pub draft: Option<Genesis>,
    pub record: Option<Genesis>,
    /// Why no record may be made now.
    #[serde(default)]
    pub blocked: Option<String>,
    /// The members the layout has beyond the record, with their directory ids.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub joined: Vec<(u32, String)>,
    /// Set by a member of a cluster that can still grow.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grow: Option<GrowOffer>,
}

impl Hello {
    /// Whether this member agreed to `record`, from the directory it names.
    fn holds(&self, record: &Genesis) -> bool {
        self.record.as_ref() == Some(record)
            && record.directory_of(self.member) == Some(self.directory_id.as_str())
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", bound = "")]
enum LayoutRequest {
    Hello(Hello),
    /// A Raft message for the group with this [`Genesis::group_id`].
    Raft {
        group: String,
        message: RaftMessage,
    },
    /// Answered with a [`PartitionView`] by the partition's leader, else `null`.
    View {
        partition: u64,
    },
    Change {
        partition: u64,
        step: PartitionStep,
        expected: LogId,
    },
    /// Fails until this member's searchable copy of the partition is complete.
    Store {
        partition: u64,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", bound = "")]
enum RaftMessage {
    Append(AppendEntriesRequest<LayoutConfig>),
    Vote(VoteRequest<LayoutConfig>),
    Snapshot(InstallSnapshotRequest<LayoutConfig>),
}

/// A request or an answer in its wire form, or why it is too large to send.
fn to_wire<T: Serialize>(message: &T) -> Result<Value, String> {
    let value = serde_json::to_value(message).map_err(|e| e.to_string())?;
    match value.to_string().len() {
        ..=MAX_MESSAGE_BYTES => Ok(value),
        len => Err(format!(
            "a layout message of {len} bytes is over the limit of {MAX_MESSAGE_BYTES}"
        )),
    }
}

/// Why a request got no answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AskError {
    /// The member answered that it has no layout: an older release, or a node
    /// without a durable data directory.
    NoLayout(String),
    Failed(String),
}

impl From<AskError> for String {
    fn from(e: AskError) -> Self {
        match e {
            AskError::NoLayout(e) | AskError::Failed(e) => e,
        }
    }
}

/// The status of an answer that says that the member has no layout.
pub const NO_LAYOUT_STATUS: u16 = 404;

/// Carries a request to member `target` and returns its answer.
pub trait LayoutTransport: Send + Sync + 'static {
    fn request(
        &self,
        target: u32,
        request: Value,
        timeout: Duration,
    ) -> BoxFuture<'_, Result<Value, AskError>>;
}

/// The answer in a frame. The frame has no body for an answer that says nothing
/// more than that it is done: JSON `null` and "no body" are the same there.
fn read_answer(target: u32, answer: PeerResult) -> Result<Value, AskError> {
    let body = answer.body.unwrap_or_default();
    match answer.status {
        200 => Ok(body),
        status => {
            let e = format!("member {target} answered {status}: {body}");
            Err(match status {
                NO_LAYOUT_STATUS => AskError::NoLayout(e),
                _ => AskError::Failed(e),
            })
        }
    }
}

impl LayoutTransport for PeerSet {
    fn request(
        &self,
        target: u32,
        request: Value,
        timeout: Duration,
    ) -> BoxFuture<'_, Result<Value, AskError>> {
        Box::pin(async move {
            let send = async {
                let link = self.raft_link(target).await.map_err(|e| {
                    AskError::Failed(format!("cannot reach member {target}: {e:?}"))
                })?;
                if !link.supports(nano_falcon_protocol::cluster_join::FEATURE_LAYOUT_GROUP) {
                    return Err(AskError::NoLayout(format!(
                        "member {target} runs a release without a layout"
                    )));
                }
                let answer = link
                    .layout_group(request, timeout)
                    .await
                    .map_err(|e| AskError::Failed(format!("member {target}: {e:?}")))?;
                read_answer(target, answer)
            };
            tokio::time::timeout(timeout, send)
                .await
                .unwrap_or_else(|_| {
                    let e = format!("member {target} did not answer in time");
                    Err(AskError::Failed(e))
                })
        })
    }
}

/// The group's network: sends each Raft message through the transport.
struct Network {
    transport: Arc<dyn LayoutTransport>,
    group: String,
}

struct Connection {
    transport: Arc<dyn LayoutTransport>,
    group: String,
    target: NodeId,
}

impl RaftNetworkFactory<LayoutConfig> for Network {
    type Network = Connection;

    async fn new_client(&mut self, target: NodeId, _node: &BasicNode) -> Connection {
        Connection {
            transport: self.transport.clone(),
            group: self.group.clone(),
            target,
        }
    }
}

impl Connection {
    async fn send<T>(
        &self,
        message: RaftMessage,
        option: &RPCOption,
    ) -> Result<T, RPCError<LayoutConfig>>
    where
        T: serde::de::DeserializeOwned,
    {
        let send = async {
            let target = u32::try_from(self.target).map_err(|e| e.to_string())?;
            let request = LayoutRequest::Raft {
                group: self.group.clone(),
                message,
            };
            let request = to_wire(&request)?;
            let answer = self
                .transport
                .request(target, request, option.hard_ttl())
                .await?;
            serde_json::from_value(answer).map_err(|e| e.to_string())
        };
        send.await.map_err(unreachable)
    }
}

fn unreachable(reason: String) -> RPCError<LayoutConfig> {
    RPCError::Unreachable(Unreachable::new(&TransportError(reason)))
}

impl RaftNetworkV2<LayoutConfig> for Connection {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn append_entries(
        &mut self,
        mut rpc: AppendEntriesRequest<LayoutConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<LayoutConfig>, RPCError<LayoutConfig>> {
        let previous = rpc.prev_log_id;
        let last_of = |rpc: &AppendEntriesRequest<LayoutConfig>| {
            rpc.entries.last().map(|e| e.log_id).or(rpc.prev_log_id)
        };
        let last = last_of(&rpc);
        // The learners' entries can be too large together. Then only the first
        // ones are sent, and openraft sends the rest after them.
        let room = MAX_MESSAGE_BYTES.saturating_sub(self.group.len() + 1024);
        let mut shortened = None;
        loop {
            let entries = u64::try_from(rpc.entries.len()).unwrap_or(u64::MAX);
            let len = serde_json::to_string(&rpc).map_or(0, |json| json.len());
            let len = u64::try_from(len).unwrap_or(u64::MAX);
            let Some(fewer) = append_entries_split_hint(len, room, entries) else {
                break;
            };
            rpc.entries
                .truncate(usize::try_from(fewer).unwrap_or(usize::MAX));
            shortened = Some(last_of(&rpc));
        }
        let answer: AppendEntriesResponse<LayoutConfig> =
            self.send(RaftMessage::Append(rpc), &option).await?;
        append_result(prefix_response(answer, shortened), previous, last)
            .ok_or_else(|| unreachable("the answer names a conflict before the first entry".into()))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<LayoutConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<LayoutConfig>, RPCError<LayoutConfig>> {
        self.send(RaftMessage::Vote(rpc), &option).await
    }

    async fn full_snapshot(
        &mut self,
        vote: alias::VoteOf<LayoutConfig>,
        snapshot: alias::SnapshotOf<LayoutConfig, Cursor<Vec<u8>>>,
        cancel: impl Future<Output = ReplicationClosed> + Send + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<LayoutConfig>, StreamingError<LayoutConfig>> {
        let chunk = usize::try_from(snapshot_chunk_bytes_for_cap(MIN_RPC_PAYLOAD_BYTES))
            .unwrap_or(usize::MAX);
        let (this, option) = (&*self, &option);
        send_snapshot_in_chunks(vote, snapshot, cancel, chunk, |rpc, _| async move {
            Ok(this.send(RaftMessage::Snapshot(rpc), option).await?)
        })
        .await
    }
}

/// What the group waits for.
struct Waiting {
    reason: String,
    /// Waiting does not help: the operator must change something.
    operator: bool,
}

impl Waiting {
    fn operator(reason: String) -> Self {
        Self {
            reason,
            operator: true,
        }
    }
}

impl From<String> for Waiting {
    fn from(reason: String) -> Self {
        Self {
            reason,
            operator: false,
        }
    }
}

impl From<&str> for Waiting {
    fn from(reason: &str) -> Self {
        reason.to_string().into()
    }
}

/// This member's part in the layout group.
pub struct LayoutGroup {
    settings: LayoutSettings,
    store: LayoutStore,
    transport: Arc<dyn LayoutTransport>,
    /// `None` where no change of the layout can run.
    partitions: Option<Arc<dyn PartitionMembers>>,
    /// The version of the layout that [`PartitionMembers::follow`] has last seen.
    followed: Mutex<u64>,
    /// Set once this member holds the record.
    raft: OnceCell<LayoutRaft>,
    /// The members known to hold the record.
    holders: Mutex<BTreeSet<u32>>,
    origin: Origin,
    measurement: Measurement,
    /// What the group waits for, for the log and the status.
    waiting: Mutex<Option<String>>,
}

impl LayoutGroup {
    pub fn new(
        settings: LayoutSettings,
        store: LayoutStore,
        transport: Arc<dyn LayoutTransport>,
    ) -> Self {
        Self {
            settings,
            store,
            transport,
            partitions: None,
            followed: Mutex::default(),
            raft: OnceCell::new(),
            holders: Mutex::default(),
            origin: Origin::default(),
            measurement: Measurement::default(),
            waiting: Mutex::default(),
        }
    }

    /// Lets the group change the copies of `partitions`.
    pub fn with_partitions(mut self, partitions: Arc<dyn PartitionMembers>) -> Self {
        self.partitions = Some(partitions);
        self
    }

    /// Whether this member may answer the Raft messages that `sender` sends for a
    /// partition. In a cluster that grew it may only once a layout named its data
    /// directory: one whose disk was emptied could otherwise vote again without its
    /// log (M3). Its own settings do not say that the cluster grew, because
    /// `NANOBPMN_GROW` can be unset afterwards. So without the record the sender
    /// must have said that it knows of no growth.
    pub fn admits_partitions(&self, sender: u32) -> bool {
        if self.store.record().is_some() {
            return true;
        }
        if self.settings.growing {
            return !self.settings.is_joining();
        }
        self.origin.admits(sender)
    }

    /// Forms the group and keeps it complete, until the process ends.
    pub async fn run(&self) {
        loop {
            let waiting = self.step().await.err();
            let pause = if waiting.is_some() {
                FORMING_PAUSE
            } else {
                SETTLED_PAUSE
            };
            self.report(waiting);
            tokio::time::sleep(pause).await;
        }
    }

    fn report(&self, now: Option<Waiting>) {
        let mut last = self.waiting.lock().unwrap_or_else(PoisonError::into_inner);
        let operator = now.as_ref().is_some_and(|w| w.operator);
        let now = now.map(|w| w.reason);
        if *last != now {
            match &now {
                Some(reason) if operator => {
                    tracing::error!("the cluster layout cannot be completed: {reason}");
                }
                Some(reason) => tracing::info!("the cluster layout is not complete: {reason}"),
                None => tracing::info!("the cluster layout is stored on this member"),
            }
            *last = now;
        }
    }

    fn member(&self) -> u32 {
        self.settings.topology.node_id
    }

    /// What this member says about itself, without its resources.
    fn hello(&self) -> Hello {
        self.settings
            .hello(self.store.record(), self.store.layout().as_ref())
    }

    /// The same with its resources, for the member that checks them.
    async fn measured_hello(&self) -> Hello {
        let mut hello = self.hello();
        if let Some(offer) = &mut hello.grow {
            let measured = self.measurement.get(&self.settings.resources).await;
            offer.resources = measured.unwrap_or_else(|e| Resources::unmeasured(&e));
        }
        hello
    }

    /// Does what is possible now. `Err` says what the group still waits for.
    async fn step(&self) -> Result<(), Waiting> {
        let hellos = self.exchange_hellos().await?;
        if self.store.record().is_none() {
            for hello in &hellos {
                self.agree(hello).await?;
            }
        }
        if self.store.record().is_none() {
            self.make_record(&hellos).await?;
        }
        let record = self.store.record().ok_or("no record yet")?;
        let missing = self.note_holders(&record, &hellos);
        // Once started, only the group's own quorum counts.
        if !self.store.is_started() && !self.majority_holds(&record) {
            return Err("no majority of the voting members has agreed yet".into());
        }
        let raft = self.raft(&record).await?;
        let leads = self.lead(raft, &record).await?;
        self.publish();
        if leads {
            self.advance(raft, &hellos).await?;
        }
        if self.store.layout().is_none() {
            return Err("version 1 is not committed yet".into());
        }
        if missing.is_empty() {
            Ok(())
        } else {
            Err(format!("members {missing:?} do not have it yet").into())
        }
    }

    /// Asks every member not known to hold the record, at the same time.
    async fn exchange_hellos(&self) -> Result<Vec<Hello>, String> {
        let known = self
            .holders
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        self.ask_hellos(&known).await
    }

    /// Asks every other member that is not in `known`, at the same time. Only an
    /// answer needs the resources.
    async fn ask_hellos(&self, known: &BTreeSet<u32>) -> Result<Vec<Hello>, String> {
        let others = (0u32..)
            .take(self.settings.topology.peers.len())
            .filter(|id| *id != self.member() && !known.contains(id));
        self.origin
            .ask(&*self.transport, self.hello(), others)
            .await
    }

    /// Agrees to another member's record, unless this member has one.
    async fn agree(&self, hello: &Hello) -> Result<(), Waiting> {
        let Some(record) = &hello.record else {
            return Ok(());
        };
        if self.store.record().is_some() {
            return Ok(());
        }
        let named = hello.joined.iter().find(|(id, _)| *id == self.member());
        if named.is_some_and(|(_, directory)| *directory != self.settings.directory_id) {
            return Err(Waiting::operator(
                "the cluster layout knows another data directory for this member".into(),
            ));
        }
        if self.settings.is_joining() && record.members.len() == self.settings.founders() {
            if named.is_none() {
                return Err("the cluster has not added this member yet".into());
            }
            return self
                .store
                .agree(record.clone())
                .await
                .map_err(|e| format!("cannot write the cluster layout: {e}").into());
        }
        if let Some(objection) = self.settings.objection(record) {
            return Err(Waiting::operator(objection));
        }
        if let Some(reason) = (self.settings.blocked)() {
            return Err(Waiting::operator(reason));
        }
        self.store
            .agree(record.clone())
            .await
            .map_err(|e| format!("cannot write the cluster layout: {e}").into())
    }

    /// Makes the record, if [`LayoutSettings::propose`] gives one, and the same one
    /// again from new answers.
    ///
    /// A member can agree to an old record after it answered. If another member's
    /// answer then comes from an emptied directory, a record made from the two
    /// could commit beside the old one. Equal answers before and after one moment
    /// prove that no member held a record at that moment.
    async fn make_record(&self, hellos: &[Hello]) -> Result<(), Waiting> {
        let record = self.settings.propose(&self.hello(), hellos)?;
        let again = self.exchange_hellos().await?;
        if self.settings.propose(&self.hello(), &again)? != record {
            return Err("a member started with another data directory just now".into());
        }
        self.store
            .agree(record)
            .await
            .map_err(|e| format!("cannot write the cluster layout: {e}").into())
    }

    /// Remembers who holds `record`, and returns the members that do not.
    fn note_holders(&self, record: &Genesis, hellos: &[Hello]) -> Vec<u32> {
        let mut holders = self.holders.lock().unwrap_or_else(PoisonError::into_inner);
        let own = self.hello();
        holders.extend(
            hellos
                .iter()
                .chain([&own])
                .filter(|h| h.holds(record))
                .map(|h| h.member),
        );
        record
            .by_id()
            .map(|(id, _)| id)
            .filter(|id| !holders.contains(id))
            .collect()
    }

    /// The Raft node of this member. It runs only from the data directory the
    /// record names, so an emptied member never votes. The first membership is on
    /// disk before it runs: openraft counts a member with a vote but no membership
    /// as initialized, and such a member could never start an election.
    async fn raft(&self, record: &Genesis) -> Result<&LayoutRaft, String> {
        // A member that joined agreed only because a layout named its directory.
        let own = record.directory_of(self.member());
        let joined = own.is_none() && self.settings.is_joining();
        if !joined && own != Some(self.settings.directory_id.as_str()) {
            return Err("the cluster layout knows another data directory for this member".into());
        }
        self.raft
            .get_or_try_init(|| async {
                // The leader sends a member that joined the whole log.
                if !joined {
                    self.store
                        .start(record.layout_voters.iter().map(|&v| v.into()).collect())
                        .await
                        .map_err(|e| format!("cannot write the cluster layout: {e}"))?;
                }
                let config = Config {
                    cluster_name: "layout".into(),
                    // Rare entries: slow timers cost nothing, and a busy disk
                    // does not cause elections.
                    heartbeat_interval: 1_000,
                    election_timeout_min: 3_000,
                    election_timeout_max: 6_000,
                    // The log has a few entries per change. Keep all of them.
                    snapshot_policy: SnapshotPolicy::Never,
                    // A restarted leader must not depose its successor (#4156).
                    enable_leader_restore: Some(false),
                    ..Config::default()
                }
                .validate()
                .map_err(|e| e.to_string())?;
                let network = Network {
                    transport: self.transport.clone(),
                    group: record.group_id(),
                };
                LayoutRaft::new(
                    NodeId::from(self.member()),
                    Arc::new(config),
                    network,
                    self.store.clone(),
                    self.store.clone(),
                )
                .await
                .map_err(|e| e.to_string())
            })
            .await
    }

    /// Whether a majority of the voting members is known to hold `record`.
    fn majority_holds(&self, record: &Genesis) -> bool {
        record.majority_in(&self.holders.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// If this member leads: commits version 1, then adds the learners. Returns
    /// whether it leads.
    ///
    /// Each proposal is made once. One that timed out is still in the Raft log and
    /// commits when the quorum is back, so repeating it would only grow the log.
    async fn lead(&self, raft: &LayoutRaft, record: &Genesis) -> Result<bool, String> {
        let me = NodeId::from(self.member());
        if crate::raft::named_leader(&raft.metrics().borrow_watched()) != Some(me) {
            return Ok(false);
        }
        let late = |_| "the layout group has no quorum".to_string();
        // The Raft node answers in order. So its answer covers every earlier
        // proposal, and a stalled node gets no new ones.
        let members = raft.with_raft_state(|state| {
            let members = state.membership_state.effective().nodes();
            members.map(|(id, _)| *id).collect::<BTreeSet<_>>()
        });
        let present = tokio::time::timeout(PROPOSE_TIMEOUT, members)
            .await
            .map_err(late)?
            .map_err(|e| e.to_string())?;
        if self.store.layout().is_none() {
            if self.store.has_genesis() {
                return Err("version 1 is not committed yet".into());
            }
            let entry = LayoutEntry::Genesis(record.clone());
            tokio::time::timeout(PROPOSE_TIMEOUT, raft.client_write(entry))
                .await
                .map_err(late)?
                .map_err(|e| e.to_string())?;
        }
        for id in record.by_id().map(|(id, _)| NodeId::from(id)) {
            if !present.contains(&id) {
                let add = retry_while_leader_log_uncommitted(|| {
                    raft.add_learner(id, BasicNode::default(), false)
                });
                tokio::time::timeout(PROPOSE_TIMEOUT, add)
                    .await
                    .map_err(late)?
                    .map_err(|e| e.to_string())?;
            }
        }
        Ok(true)
    }

    /// Answers a request of another member.
    pub async fn handle(&self, request: Value) -> Result<Value, String> {
        let request: LayoutRequest = serde_json::from_value(request).map_err(|e| e.to_string())?;
        let (group, message) = match request {
            LayoutRequest::Hello(hello) => {
                self.origin.note(&hello);
                // An objection is not an error here: this member still says who
                // it is, and its own next step reports the objection.
                let _ = self.agree(&hello).await;
                return to_wire(&self.measured_hello().await);
            }
            LayoutRequest::Raft { group, message } => (group, message),
            LayoutRequest::View { partition } => {
                return to_wire(&self.partitions()?.view(partition).await);
            }
            LayoutRequest::Change {
                partition,
                step,
                expected,
            } => {
                let change = self.partitions()?.change(partition, step, expected);
                return change.await.map(|()| Value::Null);
            }
            LayoutRequest::Store { partition } => {
                let complete = self.partitions()?.store_is_complete(partition);
                return complete.await.map(|()| Value::Null);
            }
        };
        let record = self
            .store
            .record()
            .filter(|r| r.group_id() == group)
            .ok_or("this member is not in that layout group")?;
        let raft = self.raft(&record).await?;
        let answer = match message {
            RaftMessage::Append(rpc) => answer(
                raft.append_entries(rpc)
                    .await
                    .map(AppendEntriesResponse::<LayoutConfig>::from),
            ),
            RaftMessage::Vote(rpc) => answer(raft.vote(rpc).await),
            RaftMessage::Snapshot(rpc) => {
                answer(ChunkedSnapshotReceiver::install_snapshot(raft, rpc).await)
            }
        };
        self.publish();
        answer
    }

    fn partitions(&self) -> Result<&dyn PartitionMembers, String> {
        let partitions = self.partitions.as_deref();
        partitions.ok_or_else(|| "this member cannot change its partitions".into())
    }

    /// The state of the group on this member, for `GET /debug/layout`.
    pub fn status(&self) -> Value {
        let waiting = self
            .waiting
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let mut status = json!({
            "member": self.member(),
            "directoryId": self.settings.directory_id,
            "waitingFor": waiting,
            "settingsDiffer": self.settings.differences,
            "leader": null,
            "term": null,
            "millisSinceQuorumAck": null,
            "voters": [],
            "learners": [],
            "error": null,
            "layout": self.store.layout(),
        });
        if let Some(raft) = self.raft.get() {
            let metrics = raft.metrics();
            let m = metrics.borrow_watched();
            let membership = m.membership_config.membership();
            status["leader"] = json!(crate::raft::named_leader(&m));
            status["term"] = json!(m.current_term);
            // Only a leader has one. A leader without a quorum has an old one.
            status["millisSinceQuorumAck"] = json!(
                m.last_quorum_acked
                    .map(|at| u64::try_from(at.elapsed().as_millis()).unwrap_or(u64::MAX))
            );
            status["voters"] = json!(membership.voter_ids().collect::<BTreeSet<_>>());
            status["learners"] = json!(membership.non_write_voter_ids().collect::<BTreeSet<_>>());
            status["error"] = json!(m.running_state.as_ref().err().map(ToString::to_string));
        }
        status
    }
}

fn answer<T: Serialize, E: std::fmt::Display>(result: Result<T, E>) -> Result<Value, String> {
    to_wire(&result.map_err(|e| e.to_string())?)
}

#[cfg(test)]
mod tests;
