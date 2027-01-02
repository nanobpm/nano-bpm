//! Cluster topology: which node owns which partition, and how to reach peers.
//!
//! A nanobpmn deployment is one or more **nodes** (processes). Every node runs
//! two roles: a **broker** owning a subset of the cluster's partitions (an engine
//! actor + journal per owned partition), and a **gateway** that accepts client
//! connections and addresses the *whole* cluster, forwarding operations it does
//! not own to the node that does. See `docs/distributed-scaling-design.md`.
//!
//! Two types keep what the operator set apart from where partitions are:
//! [`ClusterSettings`] only parses the environment, and [`Topology`] answers
//! every placement question from a stored list of partitions. That list comes
//! from the cluster layout (ADR 0076), or from [`genesis_placement`] on a node
//! that has none yet. It is never computed again after that.
//!
//! Config (env):
//! - `NANOBPMN_PARTITIONS` — total partitions in the cluster (default 1).
//! - `NANOBPMN_NODES` — comma-separated peer base URLs, **index = node id**
//!   (e.g. `http://10.0.0.1:8080,http://10.0.0.2:8080`). Unset ⇒ single node.
//! - `NANOBPMN_NODE_ID` — this node's id (index into `NANOBPMN_NODES`). Default 0.
//!   The server refuses to start when it is not an index into the list.
//! - `NANOBPMN_RF` — replication factor (default 1). Each partition is hosted by
//!   `RF` consecutive nodes (the replica set); the first is its leader. RF=1 is
//!   today's single-homed behaviour. RF is clamped to `[1, num_voters]`.
//! - `NANOBPMN_OBSERVERS` — comma-separated node ids of **observer** nodes
//!   (ADR 0072, #3577). An observer is a non-voting replica: it never owns or
//!   leads a partition, never votes, and is an openraft *learner* of every
//!   partition's group. Placement round-robins only over the voting nodes.
//!   Unset ⇒ no observers (every node votes — today's behaviour). Every node
//!   must agree on it; the cluster join handshake refuses a mismatch.
//!
//! When `NANOBPMN_NODES` is unset (or one entry) the topology is single-node and
//! every partition is local — byte-for-byte today's behaviour.

use std::sync::{Arc, PoisonError, RwLock};

use crate::cluster_layout::{Layout, MemberRole, PartitionPlacement, genesis_placement};

/// Per-node partition leadership/recovery counts, derived purely from engine +
/// Raft state (topology ownership vs. live leaders). Base-build (non-console) so
/// both the Prometheus `/metrics` exporter and the console's richer
/// `RecoveryDto` share one source of truth. Cheap: a borrow of each hosted
/// partition's Raft metrics watch. All-zero in steady single-node / off-Raft.
#[derive(Debug, Clone, Copy, Default)]
pub struct RecoveryCounts {
    /// Partitions this node statically owns (its steady-state leadership set).
    pub owned: u32,
    /// Owned partitions this node currently leads again (reclaimed / steady).
    pub reclaimed: u32,
    /// Owned partitions currently led by a peer failover incumbent — the ones
    /// this node is still catching up on.
    pub catching_up: u32,
    /// Partitions this node leads on behalf of a peer owner (this node is the
    /// failover incumbent, handing leadership back).
    pub handing_off: u32,
    /// Largest replication lag (log entries) of a returning owner this node is
    /// handing a partition back to, when known (incumbent side only).
    pub handoff_lag_entries: Option<u64>,
}

/// The cluster settings of this node, as the environment gives them. They answer
/// no placement question: see [`Topology`].
#[derive(Clone, Debug)]
pub struct ClusterSettings {
    /// This node's id (index into [`peers`](Self::peers)).
    pub node_id: u32,
    /// Base URLs of every node, indexed by node id. `peers[node_id]` is self.
    pub peers: Vec<String>,
    /// Total number of partitions across the whole cluster.
    pub num_partitions: u64,
    /// Replication factor: how many nodes host each partition (the replica set).
    /// 1 = single-homed, the default (`NANOBPMN_RF` raises it).
    pub replication_factor: u32,
    /// Node ids of the non-voting **observer** nodes (ADR 0072), ascending and
    /// de-duplicated. Observers never own or lead a partition and are learners
    /// of every partition's group. Empty = every node votes (today's
    /// behaviour). Build it through [`parse_observers`] so it is canonical.
    pub observers: Vec<u32>,
}

/// The node URLs of an `NANOBPMN_NODES` value, without trailing slashes.
pub fn parse_nodes(raw: &str) -> Vec<String> {
    raw.split(',')
        .map(|s| s.trim().trim_end_matches('/').to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

/// Parses an `NANOBPMN_NODE_ID` value (unset is 0) for the `num_nodes` nodes
/// that `list` names.
pub fn parse_node_id(raw: Option<&str>, num_nodes: u32, list: &str) -> Result<u32, String> {
    let Some(raw) = raw.map(str::trim).filter(|v| !v.is_empty()) else {
        return Ok(0);
    };
    raw.parse::<u32>()
        .ok()
        .filter(|id| *id < num_nodes)
        .ok_or_else(|| {
            format!(
                "NANOBPMN_NODE_ID={raw} is not a member of this cluster: {list} lists {num_nodes} \
                 nodes, so the id must be a number from 0 to {}",
                num_nodes.saturating_sub(1)
            )
        })
}

/// Parses an `NANOBPMN_OBSERVERS` value (comma-separated node ids) for a
/// cluster of `num_nodes` nodes into the canonical observer list: ascending,
/// de-duplicated. Refuses an unparsable or out-of-range id, and a set that
/// leaves no voting node (a cluster of observers could never elect a leader).
/// The single parser shared by env config and the join handshake.
pub fn parse_observers(raw: &str, num_nodes: u32) -> Result<Vec<u32>, String> {
    let mut out: Vec<u32> = Vec::new();
    for tok in raw.split(',').map(str::trim).filter(|t| !t.is_empty()) {
        let id = tok
            .parse::<u32>()
            .map_err(|_| format!("NANOBPMN_OBSERVERS: {tok:?} is not a node id"))?;
        if id >= num_nodes {
            return Err(format!(
                "NANOBPMN_OBSERVERS: node id {id} is out of range (the cluster has \
                 {num_nodes} nodes in NANOBPMN_NODES)"
            ));
        }
        out.push(id);
    }
    out.sort_unstable();
    out.dedup();
    if !out.is_empty() && out.len() as u32 >= num_nodes {
        return Err(
            "NANOBPMN_OBSERVERS: every node is an observer; at least one node must vote"
                .to_string(),
        );
    }
    Ok(out)
}

/// The canonical wire form of an observer list (`"1,3"`; empty when none),
/// advertised on the cluster join handshake so peers can refuse a mismatch.
pub fn observers_header(observers: &[u32]) -> String {
    observers
        .iter()
        .map(u32::to_string)
        .collect::<Vec<_>>()
        .join(",")
}

impl ClusterSettings {
    /// A single node with `num_partitions` partitions, at least 1.
    pub fn single(num_partitions: u64) -> Self {
        debug_assert!(num_partitions >= 1);
        Self {
            node_id: 0,
            peers: vec![String::new()], // self address unused single-node
            num_partitions: num_partitions.max(1),
            replication_factor: 1,
            observers: Vec::new(),
        }
    }

    /// Reads the settings from the environment. They are those of a single node
    /// when `NANOBPMN_NODES` is unset or names one node, so the default
    /// deployment is unchanged.
    ///
    /// An invalid `NANOBPMN_NODE_ID` (read as 0) or `NANOBPMN_OBSERVERS` is
    /// ignored here (logged); the server's startup path calls
    /// [`try_from_env`](Self::try_from_env) and refuses to start on it instead.
    pub fn from_env(num_partitions: u64) -> Self {
        match Self::try_from_env(num_partitions) {
            Ok(t) => t,
            Err((t, e)) => {
                tracing::error!("{e}");
                t
            }
        }
    }

    /// [`from_env`](Self::from_env), but an invalid `NANOBPMN_NODE_ID` or
    /// `NANOBPMN_OBSERVERS` is an error carrying the settings without it and
    /// the reason.
    pub fn try_from_env(num_partitions: u64) -> Result<Self, (Self, String)> {
        let var = |k: &str| std::env::var(k).ok();
        Self::try_from_config(
            num_partitions,
            var("NANOBPMN_NODES").as_deref(),
            var("NANOBPMN_NODE_ID").as_deref(),
            var("NANOBPMN_OBSERVERS").as_deref().unwrap_or_default(),
            var("NANOBPMN_RF").as_deref(),
        )
    }

    /// [`try_from_env`](Self::try_from_env) over explicit raw values (the env
    /// vars `NANOBPMN_NODES`, `NANOBPMN_NODE_ID`, `NANOBPMN_OBSERVERS`,
    /// `NANOBPMN_RF`), so the parsing is testable without mutating the
    /// process environment. The observer setting is validated on EVERY
    /// topology, single-node included; the node id only with peers, because a
    /// single node does not use it.
    pub fn try_from_config(
        num_partitions: u64,
        nodes: Option<&str>,
        node_id: Option<&str>,
        observers_raw: &str,
        rf: Option<&str>,
    ) -> Result<Self, (Self, String)> {
        let peers = nodes.map(parse_nodes).unwrap_or_default();
        if peers.len() <= 1 {
            let single = Self::single(num_partitions);
            return match parse_observers(observers_raw, 1) {
                Ok(_) => Ok(single),
                Err(e) => Err((single, e)),
            };
        }
        let num_nodes = peers.len() as u32;
        let node_id = parse_node_id(node_id, num_nodes, "NANOBPMN_NODES");
        let observers = parse_observers(observers_raw, num_nodes);
        let num_voters = num_nodes
            .saturating_sub(observers.as_ref().map_or(0, |o| o.len() as u32))
            .max(1);
        let replication_factor = rf
            .and_then(|v| v.trim().parse::<u32>().ok())
            .unwrap_or(1)
            .clamp(1, num_voters);
        let mut t = Self {
            node_id: node_id.as_ref().map_or(0, |id| *id),
            peers,
            num_partitions: num_partitions.max(1),
            replication_factor,
            observers: Vec::new(),
        };
        match (node_id, observers) {
            (Ok(_), Ok(observers)) => {
                t.observers = observers;
                Ok(t)
            }
            (Err(e), Ok(observers)) => {
                t.observers = observers;
                Err((t, e))
            }
            (_, Err(e)) => Err((t, e)),
        }
    }

    /// True when these are the settings of a node without peers.
    pub fn is_single_node(&self) -> bool {
        self.peers.len() <= 1
    }
}

/// The cluster as this node sees it: its members, and where each partition is.
///
/// The partitions are private and every placement question reads them, so no
/// answer can come from the settings once a layout exists (V4).
#[derive(Clone, Debug)]
pub struct Topology {
    /// This node's id (index into [`peers`](Self::peers)).
    pub node_id: u32,
    /// Base URLs of every node, indexed by node id. `peers[node_id]` is self.
    pub peers: Vec<String>,
    /// Total number of partitions across the whole cluster.
    pub num_partitions: u64,
    /// The replication factor the partitions were first placed with. It places
    /// nothing: see [`effective_rf`](Self::effective_rf).
    pub replication_factor: u32,
    /// Node ids of the non-voting **observer** nodes (ADR 0072), ascending.
    /// Observers never own or lead a partition and are learners of every
    /// partition's group.
    pub observers: Vec<u32>,
    /// Where each partition is, indexed by partition id. Every clone shares it,
    /// so a committed layout change reaches all holders at once
    /// ([`follow_layout`](Self::follow_layout)).
    partitions: Arc<RwLock<Arc<[PartitionPlacement]>>>,
}

fn shared(partitions: Vec<PartitionPlacement>) -> Arc<RwLock<Arc<[PartitionPlacement]>>> {
    Arc::new(RwLock::new(partitions.into()))
}

impl Topology {
    /// A single-node cluster owning all `num_partitions` partitions.
    pub fn single(num_partitions: u64) -> Self {
        Self::genesis(ClusterSettings::single(num_partitions))
    }

    /// The placement of a node without a stored layout: what version 1 of the
    /// layout would say for these settings. Only the start of the server may
    /// call it, once, when it found no layout.
    pub fn genesis(settings: ClusterSettings) -> Self {
        let ClusterSettings {
            node_id,
            peers,
            num_partitions,
            replication_factor,
            observers,
        } = settings;
        let is_observer: Vec<bool> = (0u32..)
            .zip(&peers)
            .map(|(id, _)| observers.contains(&id))
            .collect();
        let count = u32::try_from(num_partitions).unwrap_or(u32::MAX);
        let partitions = genesis_placement(&is_observer, count, replication_factor)
            .map(|layout| layout.partitions)
            .unwrap_or_default();
        Self {
            node_id,
            peers,
            num_partitions,
            replication_factor,
            observers,
            partitions: shared(partitions),
        }
    }

    /// The placement a stored layout gives. `peers` are the addresses of its
    /// members, by id.
    pub fn from_layout(
        node_id: u32,
        peers: Vec<String>,
        replication_factor: u32,
        layout: Layout,
    ) -> Self {
        Self {
            node_id,
            peers,
            num_partitions: u64::try_from(layout.partitions.len()).unwrap_or(u64::MAX),
            replication_factor,
            observers: layout
                .members
                .iter()
                .filter(|m| m.role == MemberRole::Observer)
                .map(|m| m.id)
                .collect(),
            partitions: shared(layout.hosted_placement()),
        }
    }

    /// The placement of a cluster that is about to grow from its first member
    /// (#4337) before a stored layout lists the others: the first member of
    /// `settings` has every partition, and the others host a learner of each.
    pub fn growing(settings: ClusterSettings) -> Self {
        let first = Self::genesis(ClusterSettings::single(settings.num_partitions));
        let joining: Vec<u32> = (1u32..)
            .zip(settings.peers.iter().skip(1))
            .map(|(id, _)| id)
            .collect();
        let partitions = first
            .placement()
            .iter()
            .cloned()
            .map(|mut place| {
                place.learners.clone_from(&joining);
                place
            })
            .collect();
        Self {
            node_id: settings.node_id,
            peers: settings.peers,
            num_partitions: first.num_partitions,
            replication_factor: 1,
            observers: Vec::new(),
            partitions: shared(partitions),
        }
    }

    /// Whether every node hosts every partition, as a voter or as a member that
    /// is about to be one, and none only observes.
    pub fn every_node_hosts_every_partition(&self) -> bool {
        let nodes = self.peers.len();
        self.observers.is_empty()
            && self
                .placement()
                .iter()
                .all(|p| p.voters.len().saturating_add(p.learners.len()) >= nodes)
    }

    /// Where partition `p` is. A key can name a partition the cluster does not
    /// have; every node then looks at the same existing one, which does not
    /// know the key.
    fn at<T>(&self, p: u64, read: impl FnOnce(&PartitionPlacement) -> T) -> Option<T> {
        let partitions = self.placement();
        let len = u64::try_from(partitions.len()).ok()?;
        let index = usize::try_from(p.checked_rem(len)?).ok()?;
        partitions.get(index).map(read)
    }

    /// Where every partition is now, by partition id.
    pub fn placement(&self) -> Arc<[PartitionPlacement]> {
        let current = self.partitions.read();
        Arc::clone(&current.unwrap_or_else(PoisonError::into_inner))
    }

    /// Takes over the placement of a newer committed layout, in this value and
    /// all its clones. `false`, and nothing changes, when it has another number
    /// of partitions or another preferred leader: the engines and journals of
    /// the partitions this node owns are opened once, at start.
    pub fn follow_layout(&self, partitions: &[PartitionPlacement]) -> bool {
        let mut current = self
            .partitions
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        let same_owners = current.len() == partitions.len()
            && current
                .iter()
                .zip(partitions)
                .all(|(a, b)| a.preferred_leader == b.preferred_leader);
        if same_owners {
            *current = partitions.into();
        }
        same_owners
    }

    /// Number of nodes in the cluster.
    pub fn num_nodes(&self) -> u32 {
        self.peers.len() as u32
    }

    /// True when this is a single-node cluster (every partition is local).
    pub fn is_single_node(&self) -> bool {
        self.peers.len() <= 1
    }

    /// Whether node `id` is a non-voting observer (ADR 0072).
    pub fn is_observer(&self, id: u32) -> bool {
        self.observers.binary_search(&id).is_ok()
    }

    /// Whether THIS node is a non-voting observer (ADR 0072).
    pub fn is_local_observer(&self) -> bool {
        self.is_observer(self.node_id)
    }

    /// The voting nodes (every node that is not an observer), ascending.
    pub fn voters(&self) -> Vec<u32> {
        (0..self.num_nodes())
            .filter(|&n| !self.is_observer(n))
            .collect()
    }

    /// Number of voting nodes (every node that is not an observer). Never 0:
    /// [`parse_observers`] refuses an all-observer set.
    pub fn num_voters(&self) -> u32 {
        self.num_nodes()
            .saturating_sub(self.observers.len() as u32)
            .max(1)
    }

    /// The id of the node that owns partition `p`: its preferred leader in the
    /// layout, never an observer.
    pub fn owner_of(&self, partition: u64) -> u32 {
        self.at(partition, |p| p.preferred_leader).unwrap_or(0)
    }

    /// Whether this node owns partition `p`.
    pub fn is_local(&self, partition: u64) -> bool {
        self.owner_of(partition) == self.node_id
    }

    /// The partition ids this node owns, in ascending order. These are the
    /// partitions for which the node spawns a local engine actor + journal.
    pub fn local_partitions(&self) -> Vec<u64> {
        (0..self.num_partitions)
            .filter(|p| self.is_local(*p))
            .collect()
    }

    /// The base URL of node `id`, or `None` if out of range.
    #[allow(dead_code)] // consumed by the stage-1 peer-forwarding layer
    pub fn peer_addr(&self, id: u32) -> Option<&str> {
        self.peers.get(id as usize).map(String::as_str)
    }

    /// The largest number of voters a partition has.
    pub fn effective_rf(&self) -> u32 {
        let voters = self.placement().iter().map(|p| p.voters.len()).max();
        voters.map_or(1, |n| u32::try_from(n).unwrap_or(u32::MAX))
    }

    /// True when some partition has a replica besides its leader: a follower
    /// (`RF > 1`) or an observer learner (ADR 0072). Gates every
    /// leader→replica cleanup signal (retirement digests, watermarks), so an
    /// RF=1 cluster with observers still reaps its observers' replica state.
    pub fn has_remote_replicas(&self) -> bool {
        self.placement()
            .iter()
            .any(|p| p.voters.len() > 1 || !p.learners.is_empty())
    }

    /// The replica set of partition `p`: its voters in the layout. In version 1
    /// the first is the preferred leader. An observer is never one of them (it
    /// is a learner instead, see [`learners_of`](Self::learners_of)).
    pub fn replicas_of(&self, p: u64) -> Vec<u32> {
        self.at(p, |p| p.voters.clone()).unwrap_or_default()
    }

    /// The nodes that join partition `p`'s Raft group as non-voting learners:
    /// the observers (ADR 0072). Disjoint from
    /// [`replicas_of`](Self::replicas_of).
    pub fn learners_of(&self, p: u64) -> Vec<u32> {
        self.at(p, |p| p.learners.clone()).unwrap_or_default()
    }

    /// Every node that hosts a member of partition `p`'s group: the replica set
    /// (voters, or leader + async learners in `leader-durable`) followed by the
    /// observer learners.
    pub fn members_of(&self, p: u64) -> Vec<u32> {
        let mut m = self.replicas_of(p);
        m.extend(self.learners_of(p));
        m
    }

    /// The node currently considered the leader of partition `p`. Today this is
    /// the static replica-set head (`owner_of(p)`); stage-3 failover will make it
    /// dynamic (the elected leader), at which point only this resolver changes —
    /// routing and replication hang off it.
    pub fn leader_of(&self, p: u64) -> u32 {
        self.owner_of(p)
    }

    /// Whether this node is in partition `p`'s replica set (leader or follower).
    /// At RF=1 this is exactly [`is_local`](Self::is_local).
    pub fn is_replica(&self, p: u64) -> bool {
        self.replicas_of(p).contains(&self.node_id)
    }

    /// The partition ids this node replicates (as leader or follower), ascending.
    /// At RF=1 this equals [`local_partitions`](Self::local_partitions); at higher
    /// RF it additionally includes the partitions this node follows.
    pub fn replica_partitions(&self) -> Vec<u64> {
        (0..self.num_partitions)
            .filter(|p| self.is_replica(*p))
            .collect()
    }

    /// The partitions this node hosts a Raft member for: those it is a voter or
    /// a learner of (an observer learns every partition, ADR 0072). The hosting loop iterates this; failover and
    /// reclaim keep iterating [`replica_partitions`](Self::replica_partitions),
    /// so an observer never takes part in them.
    pub fn hosted_partitions(&self) -> Vec<u64> {
        (0..self.num_partitions)
            .filter(|p| self.members_of(*p).contains(&self.node_id))
            .collect()
    }

    /// Refuses a node that would hold no partition: no log would ever reach it,
    /// so its reads would stay empty (#4716). A copy of a partition owned
    /// elsewhere is only fed by Raft, so without `raft` just the owned ones count.
    pub fn check_holds_a_partition(&self, raft: bool) -> Result<(), String> {
        let held = if raft {
            self.hosted_partitions()
        } else {
            self.local_partitions()
        };
        if !held.is_empty() {
            return Ok(());
        }
        Err(format!(
            "node {} would hold no partition: the cluster has {} partition(s) on {} voting nodes, \
             with {} voter(s) each{}. Before the cluster first starts, raise NANOBPMN_PARTITIONS \
             or NANOBPMN_RF, or remove nodes from NANOBPMN_NODES",
            self.node_id,
            self.num_partitions,
            self.num_voters(),
            self.effective_rf(),
            if raft {
                ""
            } else {
                ", and no replication (NANOBPMN_RAFT is not set)"
            },
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn single_node_topology_still_validates_observers() {
        for (nodes, obs) in [
            (None, "0"),
            (None, "x"),
            (Some("http://a"), "0"),
            (Some("http://a"), "1"),
        ] {
            assert!(
                ClusterSettings::try_from_config(4, nodes, None, obs, None).is_err(),
                "NANOBPMN_OBSERVERS={obs:?} with nodes {nodes:?} must be refused"
            );
        }
        let t =
            ClusterSettings::try_from_config(4, None, None, "", None).expect("default is valid");
        assert!(t.is_single_node() && t.observers.is_empty());
    }

    /// Read as member 0, an invalid id would run a second member 0.
    #[test]
    fn a_node_id_outside_the_cluster_is_an_error() {
        let nodes = Some("http://a,http://b,http://c");
        for id in ["3", "-1", "one", "0x1"] {
            let (_, e) = ClusterSettings::try_from_config(3, nodes, Some(id), "", None)
                .expect_err("an invalid node id must be refused");
            assert!(e.contains("from 0 to 2"), "{id}: {e}");
        }
        for (id, want) in [(None, 0), (Some(" "), 0), (Some(" 2 "), 2)] {
            let t = ClusterSettings::try_from_config(3, nodes, id, "", None).expect("valid");
            assert_eq!(t.node_id, want, "{id:?}");
        }
        // Without peers the setting is not used.
        assert!(ClusterSettings::try_from_config(3, None, Some("7"), "", None).is_ok());
    }

    fn from_config(
        partitions: u64,
        nodes: Option<&str>,
        id: Option<&str>,
        observers: &str,
        rf: Option<&str>,
    ) -> Topology {
        ClusterSettings::try_from_config(partitions, nodes, id, observers, rf)
            .map(Topology::genesis)
            .expect("valid")
    }

    #[test]
    fn observers_count_as_remote_replicas_even_at_rf1() {
        let nodes = Some("http://a,http://b,http://c");
        let t = from_config(4, nodes, Some("0"), "", None);
        assert!(!t.has_remote_replicas(), "RF=1 without observers has none");
        let t = from_config(4, nodes, Some("0"), "2", None);
        assert_eq!(t.effective_rf(), 1);
        assert!(
            t.has_remote_replicas(),
            "an observer is a remote replica of every partition"
        );
        let t = from_config(4, nodes, Some("0"), "", Some("2"));
        assert!(t.has_remote_replicas());
    }

    #[test]
    fn a_node_must_hold_a_partition() {
        let nodes = Some("http://a,http://b,http://c,http://d");
        // (partitions, node, observers, rf, starts with Raft, starts without)
        for (partitions, id, observers, rf, with_raft, without) in [
            (1, "0", "", "3", true, true),
            (1, "2", "", "3", true, false),
            (1, "3", "", "3", false, false),
            (1, "3", "", "4", true, false),
            (2, "3", "", "3", true, false),
            (4, "3", "", "1", true, true),
            (1, "1", "", "1", false, false),
            (1, "3", "3", "3", true, false),
        ] {
            let t = from_config(partitions, nodes, Some(id), observers, Some(rf));
            let case = format!("{partitions} partitions, node {id}, RF={rf}, {observers:?}");
            assert_eq!(t.check_holds_a_partition(true).is_ok(), with_raft, "{case}");
            assert_eq!(t.check_holds_a_partition(false).is_ok(), without, "{case}");
        }
        assert!(Topology::single(1).check_holds_a_partition(false).is_ok());
    }

    /// #4337: until the new members vote, the first one decides alone, and they
    /// host a member of every partition so that nothing has to be opened later.
    #[test]
    fn a_growing_cluster_keeps_the_first_node_as_the_only_voter() {
        let nodes = Some("http://a,http://b,http://c");
        for id in 0..3u32 {
            let settings =
                ClusterSettings::try_from_config(2, nodes, Some(&id.to_string()), "", Some("3"))
                    .expect("valid");
            let t = Topology::growing(settings);
            assert_eq!(t.hosted_partitions(), [0, 1]);
            assert_eq!(t.replica_partitions().is_empty(), id != 0);
            assert_eq!((t.replicas_of(1), t.learners_of(1)), (vec![0], vec![1, 2]));
            assert_eq!((t.leader_of(1), t.effective_rf()), (0, 1));
            assert!(t.every_node_hosts_every_partition());
        }
        assert!(!from_config(2, nodes, None, "", Some("2")).every_node_hosts_every_partition());
        assert!(from_config(2, nodes, None, "", Some("3")).every_node_hosts_every_partition());
        assert!(!from_config(2, nodes, None, "2", Some("2")).every_node_hosts_every_partition());
    }

    #[test]
    fn single_node_owns_everything() {
        let t = Topology::single(4);
        assert!(t.is_single_node());
        assert_eq!(t.num_nodes(), 1);
        assert_eq!(t.local_partitions(), vec![0, 1, 2, 3]);
        for p in 0..4 {
            assert!(t.is_local(p));
            assert_eq!(t.owner_of(p), 0);
        }
    }

    #[test]
    fn ownership_is_round_robin_across_nodes() {
        // 3 nodes, 7 partitions: node i owns partitions p where p % 3 == i.
        let peers = vec!["a".into(), "b".into(), "c".into()];
        let node = |id: u32| {
            Topology::genesis(ClusterSettings {
                node_id: id,
                peers: peers.clone(),
                num_partitions: 7,
                replication_factor: 1,
                observers: Vec::new(),
            })
        };
        assert_eq!(node(0).local_partitions(), vec![0, 3, 6]);
        assert_eq!(node(1).local_partitions(), vec![1, 4]);
        assert_eq!(node(2).local_partitions(), vec![2, 5]);
        // Every partition is owned by exactly one node.
        for p in 0..7u64 {
            let owners: Vec<u32> = (0..3).filter(|id| node(*id).is_local(p)).collect();
            assert_eq!(owners.len(), 1, "partition {p} must have exactly one owner");
            assert_eq!(node(0).owner_of(p), owners[0]);
        }
    }

    #[test]
    fn peer_addr_resolves_by_id() {
        let t = Topology::genesis(ClusterSettings {
            node_id: 0,
            peers: vec!["http://n0".into(), "http://n1".into()],
            num_partitions: 2,
            replication_factor: 1,
            observers: Vec::new(),
        });
        assert_eq!(t.peer_addr(1), Some("http://n1"));
        assert_eq!(t.peer_addr(9), None);
    }

    #[test]
    fn rf1_replica_set_is_single_homed() {
        // RF=1: a partition's replica set is just its owner; leader == owner;
        // replica_partitions == local_partitions. Byte-for-byte today's placement.
        let peers = vec!["a".into(), "b".into(), "c".into()];
        let node = |id: u32| {
            Topology::genesis(ClusterSettings {
                node_id: id,
                peers: peers.clone(),
                num_partitions: 7,
                replication_factor: 1,
                observers: Vec::new(),
            })
        };
        for id in 0..3 {
            let t = node(id);
            for p in 0..7u64 {
                assert_eq!(t.replicas_of(p), vec![t.owner_of(p)]);
                assert_eq!(t.leader_of(p), t.owner_of(p));
                assert_eq!(t.is_replica(p), t.is_local(p));
            }
            assert_eq!(t.replica_partitions(), t.local_partitions());
        }
    }

    #[test]
    fn rf3_replica_set_is_consecutive_nodes() {
        // RF=3 over 3 nodes: every partition is hosted by all three nodes, the
        // set being the 3 consecutive nodes starting at the owner (wrap-around).
        let peers = vec!["a".into(), "b".into(), "c".into()];
        let t = Topology::genesis(ClusterSettings {
            node_id: 0,
            peers,
            num_partitions: 6,
            replication_factor: 3,
            observers: Vec::new(),
        });
        assert_eq!(t.replicas_of(0), vec![0, 1, 2]);
        assert_eq!(t.replicas_of(1), vec![1, 2, 0]);
        assert_eq!(t.replicas_of(2), vec![2, 0, 1]);
        assert_eq!(t.replicas_of(3), vec![0, 1, 2]);
        // Leader is always the replica-set head (the owner).
        for p in 0..6u64 {
            assert_eq!(t.leader_of(p), t.replicas_of(p)[0]);
        }
        // With RF == num_nodes every node replicates every partition.
        assert_eq!(t.replica_partitions(), vec![0, 1, 2, 3, 4, 5]);
    }

    #[test]
    fn rf_is_clamped_to_node_count() {
        // RF can never exceed the number of nodes (no duplicate replicas) nor
        // drop below 1.
        let peers = vec!["a".into(), "b".into()];
        let over = Topology::genesis(ClusterSettings {
            node_id: 0,
            peers: peers.clone(),
            num_partitions: 4,
            replication_factor: 9,
            observers: Vec::new(),
        });
        assert_eq!(over.effective_rf(), 2);
        assert_eq!(over.replicas_of(0), vec![0, 1]);
        let zero = Topology::genesis(ClusterSettings {
            node_id: 0,
            peers,
            num_partitions: 4,
            replication_factor: 0,
            observers: Vec::new(),
        });
        assert_eq!(zero.effective_rf(), 1);
        assert_eq!(zero.replicas_of(1), vec![zero.owner_of(1)]);
    }

    fn observer_topology(node_id: u32, rf: u32) -> Topology {
        // 3 voters (0, 1, 3) + 1 observer (2), deliberately not the last id.
        Topology::genesis(ClusterSettings {
            node_id,
            peers: vec!["a".into(), "b".into(), "c".into(), "d".into()],
            num_partitions: 7,
            replication_factor: rf,
            observers: vec![2],
        })
    }

    #[test]
    fn an_observer_never_owns_leads_or_replicates() {
        for rf in 1..=4 {
            let t = observer_topology(0, rf);
            assert_eq!(t.num_voters(), 3);
            assert!(t.effective_rf() <= 3, "RF is clamped to the voters");
            for p in 0..7u64 {
                assert_ne!(t.owner_of(p), 2, "observer owns p{p} at RF {rf}");
                assert_ne!(t.leader_of(p), 2, "observer leads p{p} at RF {rf}");
                let replicas = t.replicas_of(p);
                assert!(
                    !replicas.contains(&2),
                    "observer votes on p{p}: {replicas:?}"
                );
                assert_eq!(replicas.len() as u32, t.effective_rf());
                let mut dedup = replicas.clone();
                dedup.sort_unstable();
                dedup.dedup();
                assert_eq!(dedup.len(), replicas.len(), "no duplicate replicas");
                assert_eq!(t.learners_of(p), vec![2]);
                assert_eq!(t.members_of(p).last(), Some(&2));
            }
            let obs = observer_topology(2, rf);
            assert!(obs.is_local_observer());
            assert!(obs.local_partitions().is_empty());
            assert!(obs.replica_partitions().is_empty());
            assert_eq!(obs.hosted_partitions(), (0..7).collect::<Vec<_>>());
        }
    }

    #[test]
    fn observer_placement_round_robins_over_voters() {
        let t = observer_topology(0, 1);
        let owners: Vec<u32> = (0..7).map(|p| t.owner_of(p)).collect();
        assert_eq!(owners, vec![0, 1, 3, 0, 1, 3, 0]);
        assert_eq!(observer_topology(3, 1).local_partitions(), vec![2, 5]);
        assert_eq!(t.replicas_of(2), vec![3]);
        let rf3 = observer_topology(0, 3);
        assert_eq!(rf3.replicas_of(1), vec![1, 3, 0]);
    }

    #[test]
    fn no_observers_is_todays_placement() {
        // Equivalence with the pre-ADR-0072 formula for every shape up to a bound.
        for n in 1..=5u32 {
            for rf in 0..=6u32 {
                let t = Topology::genesis(ClusterSettings {
                    node_id: 0,
                    peers: (0..n).map(|i| i.to_string()).collect(),
                    num_partitions: 11,
                    replication_factor: rf,
                    observers: Vec::new(),
                });
                let old_rf = rf.clamp(1, n);
                for p in 0..11u64 {
                    let owner = (p % u64::from(n)) as u32;
                    assert_eq!(t.owner_of(p), owner);
                    let old: Vec<u32> = (0..old_rf).map(|i| (owner + i) % n).collect();
                    assert_eq!(t.replicas_of(p), old);
                    assert!(t.learners_of(p).is_empty());
                }
                assert_eq!(t.hosted_partitions(), t.replica_partitions());
            }
        }
    }

    #[test]
    fn observers_parse_canonically_and_refuse_bad_sets() {
        assert_eq!(parse_observers("", 3), Ok(vec![]));
        assert_eq!(parse_observers(" 2, 1,2 ,", 4), Ok(vec![1, 2]));
        assert!(parse_observers("x", 3).is_err());
        assert!(parse_observers("3", 3).is_err(), "out of range");
        assert!(parse_observers("0,1,2", 3).is_err(), "no voter left");
        assert_eq!(observers_header(&[1, 2]), "1,2");
        assert_eq!(observers_header(&[]), "");
    }

    /// V4: with a stored layout no answer comes from a formula. This layout has
    /// partitions where no settings would put them.
    #[test]
    fn a_stored_layout_is_the_only_source_of_placement() {
        let mut layout = genesis_placement(&[false, false, false, true], 2, 2).expect("layout");
        layout.partitions[0].voters = vec![2, 1];
        layout.partitions[0].preferred_leader = 1;
        layout.partitions[1].voters = vec![2];
        layout.partitions[1].preferred_leader = 2;
        layout.partitions[1].learners = Vec::new();
        let peers: Vec<String> = ["a", "b", "c", "d"].map(String::from).into();
        let node = |id| Topology::from_layout(id, peers.clone(), 2, layout.clone());
        let t = node(0);
        assert_eq!(t.num_partitions, 2);
        assert_eq!(t.observers, vec![3]);
        assert_eq!((t.owner_of(0), t.owner_of(1)), (1, 2));
        assert_eq!((t.leader_of(0), t.leader_of(1)), (1, 2));
        assert_eq!(t.replicas_of(0), vec![2, 1]);
        assert_eq!(t.members_of(0), vec![2, 1, 3]);
        assert_eq!(t.members_of(1), vec![2]);
        assert!(t.hosted_partitions().is_empty());
        assert_eq!(node(1).local_partitions(), vec![0]);
        assert_eq!(node(2).replica_partitions(), vec![0, 1]);
        assert_eq!(node(3).hosted_partitions(), vec![0]);
    }

    /// #4337: a node that grows to three voters tells every holder of its
    /// topology, and keeps the partitions it owns.
    #[test]
    fn every_clone_follows_a_newer_layout() {
        let t = Topology::genesis(ClusterSettings {
            node_id: 0,
            peers: (0..3).map(|i| format!("http://n{i}.example.com")).collect(),
            num_partitions: 1,
            replication_factor: 1,
            observers: Vec::new(),
        });
        let held = t.clone();
        assert_eq!(held.replicas_of(0), [0]);

        let mut grown = t.placement().to_vec();
        grown[0].voters = vec![0, 1, 2];
        assert!(t.follow_layout(&grown));
        assert_eq!(held.replicas_of(0), [0, 1, 2]);
        assert_eq!(held.effective_rf(), 3);
        assert!(held.has_remote_replicas());
        assert_eq!(held.local_partitions(), [0]);

        let mut moved = grown.clone();
        moved[0].preferred_leader = 1;
        assert!(!t.follow_layout(&moved));
        assert!(!t.follow_layout(&[]));
        assert_eq!(*held.placement(), *grown);
    }
}
