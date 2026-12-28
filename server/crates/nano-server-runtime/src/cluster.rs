//! Cluster topology: which node owns which partition, and how to reach peers.
//!
//! A nanobpmn deployment is one or more **nodes** (processes). Every node runs
//! two roles: a **broker** owning a subset of the cluster's partitions (an engine
//! actor + journal per owned partition), and a **gateway** that accepts client
//! connections and addresses the *whole* cluster, forwarding operations it does
//! not own to the node that does. See `docs/distributed-scaling-design.md`.
//!
//! Partitions are assigned to nodes deterministically (`partition_id %
//! num_nodes`), so every node computes the same ownership map from static config
//! with no coordinator. Because `createProcessInstance` round-robins partitions
//! and partitions round-robin nodes, fresh instances spread evenly across nodes.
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

/// The cluster's static topology, computed identically on every node.
#[derive(Clone, Debug)]
pub struct Topology {
    /// This node's id (index into [`peers`](Self::peers)).
    pub node_id: u32,
    /// Base URLs of every node, indexed by node id. `peers[node_id]` is self.
    pub peers: Vec<String>,
    /// Total number of partitions across the whole cluster.
    pub num_partitions: u64,
    /// Replication factor: how many nodes host each partition (the replica set).
    /// 1 = single-homed (today's behaviour). Always clamped to `[1, num_nodes]`.
    /// Defaults to 1 (use [`with_rf`](Self::with_rf) or `NANOBPMN_RF` to raise it).
    pub replication_factor: u32,
    /// Node ids of the non-voting **observer** nodes (ADR 0072), ascending and
    /// de-duplicated. Observers never own or lead a partition and are learners
    /// of every partition's group. Empty = every node votes (today's
    /// behaviour). Build it through [`parse_observers`] so it is canonical.
    pub observers: Vec<u32>,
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

impl Topology {
    /// A single-node cluster owning all `num_partitions` partitions — today's
    /// behaviour. `num_partitions` must be ≥ 1.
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

    /// Builds the topology from environment config. Falls back to a single-node
    /// topology (every partition local) when `NANOBPMN_NODES` is unset or names
    /// a single node, so the default deployment is unchanged.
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
    /// `NANOBPMN_OBSERVERS` is an error carrying the topology without it and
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
        let peers: Vec<String> = nodes
            .map(|v| {
                v.split(',')
                    .map(|s| s.trim().trim_end_matches('/').to_string())
                    .filter(|s| !s.is_empty())
                    .collect()
            })
            .unwrap_or_default();
        if peers.len() <= 1 {
            let single = Self::single(num_partitions);
            return match parse_observers(observers_raw, single.num_nodes()) {
                Ok(_) => Ok(single),
                Err(e) => Err((single, e)),
            };
        }
        let num_nodes = peers.len() as u32;
        let node_id = match node_id.map(str::trim).filter(|v| !v.is_empty()) {
            None => Ok(0),
            Some(raw) => raw
                .parse::<u32>()
                .ok()
                .filter(|id| *id < num_nodes)
                .ok_or_else(|| {
                    format!(
                        "NANOBPMN_NODE_ID={raw} is not a member of this cluster: NANOBPMN_NODES \
                         lists {num_nodes} nodes, so the id must be a number from 0 to {}",
                        num_nodes.saturating_sub(1)
                    )
                }),
        };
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

    /// The `k`-th voting node (0-based, ascending node id), skipping observers.
    /// `k` is taken modulo [`num_voters`](Self::num_voters). With no observers
    /// this is `k % num_nodes` — today's placement.
    fn nth_voter(&self, k: u64) -> u32 {
        let k = k % u64::from(self.num_voters());
        let mut seen = 0u64;
        let mut id = 0u32;
        while id < self.num_nodes() {
            if !self.is_observer(id) {
                if seen == k {
                    return id;
                }
                seen += 1;
            }
            id += 1;
        }
        0
    }

    /// The id of the node that owns partition `p`. Deterministic round-robin
    /// over the VOTING nodes (`voters[p % num_voters]`) so every node agrees
    /// with no coordination and an observer never owns a partition (ADR 0072).
    /// With no observers this is `p % num_nodes`.
    pub fn owner_of(&self, partition: u64) -> u32 {
        self.nth_voter(partition)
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

    /// The effective replication factor, clamped to `[1, num_voters]`. A literal
    /// `Topology` may carry any `replication_factor`; this is the value the
    /// placement functions actually use (you can never have more replicas than
    /// nodes, and never fewer than one).
    pub fn effective_rf(&self) -> u32 {
        self.replication_factor.clamp(1, self.num_voters())
    }

    /// True when some partition has a replica besides its leader: a follower
    /// (`RF > 1`) or an observer learner (ADR 0072). Gates every
    /// leader→replica cleanup signal (retirement digests, watermarks), so an
    /// RF=1 cluster with observers still reaps its observers' replica state.
    pub fn has_remote_replicas(&self) -> bool {
        self.effective_rf() > 1 || !self.observers.is_empty()
    }

    /// The replica set of partition `p`: the `RF` consecutive nodes
    /// `[owner, owner+1, …, owner+RF-1] (mod num_nodes)`, where `owner = p %
    /// num_nodes`. The first entry is the partition's leader at RF=1 and the
    /// initial/preferred leader at higher RF. Deterministic, so every node
    /// computes the same set with no coordination. At RF=1 this is just
    /// `[owner_of(p)]` — today's single-homed placement. The ring is the
    /// VOTING nodes only: an observer is never in a replica set (it is a
    /// learner of every group instead, see [`learners_of`](Self::learners_of)).
    pub fn replicas_of(&self, p: u64) -> Vec<u32> {
        let rf = u64::from(self.effective_rf());
        (0..rf).map(|i| self.nth_voter(p.wrapping_add(i))).collect()
    }

    /// The observer nodes that join partition `p`'s Raft group as non-voting
    /// learners (ADR 0072): every observer, for every partition. Disjoint from
    /// [`replicas_of`](Self::replicas_of). Empty without observers.
    pub fn learners_of(&self, _p: u64) -> Vec<u32> {
        self.observers.clone()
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

    /// The partitions this node hosts a Raft member for: its replica
    /// partitions, plus EVERY partition when it is an observer (a learner of
    /// every group, ADR 0072). The hosting loop iterates this; failover and
    /// reclaim keep iterating [`replica_partitions`](Self::replica_partitions),
    /// so an observer never takes part in them.
    pub fn hosted_partitions(&self) -> Vec<u64> {
        if self.is_local_observer() {
            (0..self.num_partitions).collect()
        } else {
            self.replica_partitions()
        }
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
                Topology::try_from_config(4, nodes, None, obs, None).is_err(),
                "NANOBPMN_OBSERVERS={obs:?} with nodes {nodes:?} must be refused"
            );
        }
        let t = Topology::try_from_config(4, None, None, "", None).expect("default is valid");
        assert!(t.is_single_node() && t.observers.is_empty());
    }

    /// Read as member 0, an invalid id would run a second member 0.
    #[test]
    fn a_node_id_outside_the_cluster_is_an_error() {
        let nodes = Some("http://a,http://b,http://c");
        for id in ["3", "-1", "one", "0x1"] {
            let (_, e) = Topology::try_from_config(3, nodes, Some(id), "", None)
                .expect_err("an invalid node id must be refused");
            assert!(e.contains("from 0 to 2"), "{id}: {e}");
        }
        for (id, want) in [(None, 0), (Some(" "), 0), (Some(" 2 "), 2)] {
            let t = Topology::try_from_config(3, nodes, id, "", None).expect("valid");
            assert_eq!(t.node_id, want, "{id:?}");
        }
        // Without peers the setting is not used.
        assert!(Topology::try_from_config(3, None, Some("7"), "", None).is_ok());
    }

    #[test]
    fn observers_count_as_remote_replicas_even_at_rf1() {
        let nodes = Some("http://a,http://b,http://c");
        let t = Topology::try_from_config(4, nodes, Some("0"), "", None).expect("valid");
        assert!(!t.has_remote_replicas(), "RF=1 without observers has none");
        let t = Topology::try_from_config(4, nodes, Some("0"), "2", None).expect("valid");
        assert_eq!(t.effective_rf(), 1);
        assert!(
            t.has_remote_replicas(),
            "an observer is a remote replica of every partition"
        );
        let t = Topology::try_from_config(4, nodes, Some("0"), "", Some("2")).expect("valid");
        assert!(t.has_remote_replicas());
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
        let node = |id: u32| Topology {
            node_id: id,
            peers: peers.clone(),
            num_partitions: 7,
            replication_factor: 1,
            observers: Vec::new(),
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
        let t = Topology {
            node_id: 0,
            peers: vec!["http://n0".into(), "http://n1".into()],
            num_partitions: 2,
            replication_factor: 1,
            observers: Vec::new(),
        };
        assert_eq!(t.peer_addr(1), Some("http://n1"));
        assert_eq!(t.peer_addr(9), None);
    }

    #[test]
    fn rf1_replica_set_is_single_homed() {
        // RF=1: a partition's replica set is just its owner; leader == owner;
        // replica_partitions == local_partitions. Byte-for-byte today's placement.
        let peers = vec!["a".into(), "b".into(), "c".into()];
        let node = |id: u32| Topology {
            node_id: id,
            peers: peers.clone(),
            num_partitions: 7,
            replication_factor: 1,
            observers: Vec::new(),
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
        let t = Topology {
            node_id: 0,
            peers,
            num_partitions: 6,
            replication_factor: 3,
            observers: Vec::new(),
        };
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
        let over = Topology {
            node_id: 0,
            peers: peers.clone(),
            num_partitions: 4,
            replication_factor: 9,
            observers: Vec::new(),
        };
        assert_eq!(over.effective_rf(), 2);
        assert_eq!(over.replicas_of(0), vec![0, 1]);
        let zero = Topology {
            node_id: 0,
            peers,
            num_partitions: 4,
            replication_factor: 0,
            observers: Vec::new(),
        };
        assert_eq!(zero.effective_rf(), 1);
        assert_eq!(zero.replicas_of(1), vec![zero.owner_of(1)]);
    }

    fn observer_topology(node_id: u32, rf: u32) -> Topology {
        // 3 voters (0, 1, 3) + 1 observer (2), deliberately not the last id.
        Topology {
            node_id,
            peers: vec!["a".into(), "b".into(), "c".into(), "d".into()],
            num_partitions: 7,
            replication_factor: rf,
            observers: vec![2],
        }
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
                let t = Topology {
                    node_id: 0,
                    peers: (0..n).map(|i| i.to_string()).collect(),
                    num_partitions: 11,
                    replication_factor: rf,
                    observers: Vec::new(),
                };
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
}
