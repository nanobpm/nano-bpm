//! What `GET /v2/topology` knows about the running cluster (#4888).
//!
//! Every node reports the state of its own replicas, and each gateway keeps the
//! latest report of every peer ([`PeerStatuses`]), refreshed in the background.
//! The request reads only that, so it never waits for a peer.
//!
//! It answers like a Camunda gateway, which also knows its brokers only from
//! what they announce (`BrokerTopologyManagerImpl`, `TopologyServices`):
//!
//! - A broker that is not heard from is not listed. `clusterSize` still counts
//!   it.
//! - The leader is the node that says it leads, the newest claim first. Without
//!   a claim every listed replica is a follower (or `inactive`).
//! - A listed replica whose health is not known is `unhealthy`.
//!
//! Only this view uses it. Routing keeps using the placement.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nano_server_runtime::cluster::Topology;
use openraft::Instant as _;
use openraft::async_runtime::WatchReceiver as _;
use serde::{Deserialize, Serialize};

use crate::ServerImpl;
use crate::raft::RaftConfig;

/// How often each peer is asked.
const REFRESH_INTERVAL: Duration = Duration::from_secs(1);
/// How long a peer may take to connect, and then to answer.
const REFRESH_BUDGET: Duration = Duration::from_secs(1);
/// How long a peer's last answer counts. Several refreshes, so that a loaded
/// but healthy peer does not vanish from the topology.
const STATUS_TTL: Duration = Duration::from_secs(5);
/// A leader that no quorum acknowledged for this long is not reported as one:
/// it may be cut off while the others elected a new leader.
const QUORUM_ACK_TTL: Duration = Duration::from_secs(5);

/// One node's replica of one partition, as the node itself reports it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ReplicaStatus {
    /// It leads the partition, with a quorum, and serves it.
    #[serde(default)]
    leads: bool,
    /// It takes part in the partition: its Raft member is installed.
    #[serde(default)]
    active: bool,
    #[serde(default)]
    healthy: bool,
    /// The promotion epoch and the Raft term, which order competing claims.
    #[serde(default)]
    epoch: u64,
    #[serde(default)]
    term: u64,
}

/// The body of a `ReplicaStatus` answer.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct NodeStatus {
    partitions: BTreeMap<u64, ReplicaStatus>,
}

/// What this gateway knows about a node it hears from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum NodeView {
    Reported(NodeStatus),
    /// It answers, but its release does not report its replicas (a rolling
    /// upgrade).
    Legacy,
}

/// The latest view of every peer, and when it was taken.
#[derive(Default)]
pub(crate) struct PeerStatuses(Mutex<HashMap<u32, (tokio::time::Instant, NodeView)>>);

impl PeerStatuses {
    fn record(&self, node: u32, view: NodeView) {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(node, (tokio::time::Instant::now(), view));
    }

    fn current(&self, node: u32) -> Option<NodeView> {
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&node)
            .filter(|(at, _)| at.elapsed() <= STATUS_TTL)
            .map(|(_, view)| view.clone())
    }
}

/// The `role` and `health` of one replica, in the values of the upstream
/// specification.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ReplicaView {
    pub(crate) role: &'static str,
    pub(crate) health: &'static str,
}

/// The cluster as this gateway knows it at one moment.
pub(crate) struct LiveTopology {
    /// By node id; `None` for a node that is not heard from.
    nodes: Vec<Option<NodeView>>,
    /// By partition.
    leaders: Vec<Option<u32>>,
}

impl LiveTopology {
    pub(crate) fn is_listed(&self, node: u32) -> bool {
        matches!(self.nodes.get(node as usize), Some(Some(_)))
    }

    pub(crate) fn replica(&self, node: u32, p: u64) -> ReplicaView {
        let status = match self.nodes.get(node as usize) {
            Some(Some(NodeView::Reported(status))) => {
                status.partitions.get(&p).copied().unwrap_or_default()
            }
            // It serves, but does not say how it is.
            _ => ReplicaStatus {
                active: true,
                ..ReplicaStatus::default()
            },
        };
        let leads = usize::try_from(p)
            .ok()
            .and_then(|p| self.leaders.get(p).copied().flatten())
            == Some(node);
        ReplicaView {
            role: match (leads, status.active) {
                (true, _) => "leader",
                (false, true) => "follower",
                (false, false) => "inactive",
            },
            health: if status.healthy {
                "healthy"
            } else {
                "unhealthy"
            },
        }
    }
}

/// The node (index) with the newest claim, given as `(epoch, term)`. On a tie
/// the lowest node wins, as in the promotion fence.
fn newest_claim(claims: &[Option<(u64, u64)>]) -> Option<usize> {
    let mut best: Option<(usize, (u64, u64))> = None;
    for (node, claim) in claims.iter().enumerate() {
        if let Some(claim) = *claim
            && best.is_none_or(|(_, b)| claim > b)
        {
            best = Some((node, claim));
        }
    }
    best.map(|(node, _)| node)
}

/// What a node reports for its replicas without Raft: the placement decides
/// who serves a partition, and a node that answers serves its own.
fn static_status(topology: &Topology, node: u32) -> NodeStatus {
    let partitions = (0..topology.num_partitions)
        .filter(|&p| topology.members_of(p).contains(&node))
        .map(|p| {
            let status = ReplicaStatus {
                leads: topology.leader_of(p) == node,
                active: true,
                healthy: true,
                epoch: 0,
                term: 0,
            };
            (p, status)
        })
        .collect();
    NodeStatus { partitions }
}

/// Whether a Raft member leads with a quorum, given what its core reports.
///
/// A sole voter is its own quorum. openraft stamps an acknowledgement only when
/// another member answers, so such a leader may have an old one, or none.
fn leads_with_quorum(metrics: &openraft::RaftMetrics<RaftConfig>, me: u64) -> bool {
    metrics.state == openraft::ServerState::Leader
        && crate::live_current_leader(metrics) == Some(me)
        && (metrics.membership_config.voter_ids().eq([me])
            || metrics
                .last_quorum_acked
                .is_some_and(|at| at.elapsed() <= QUORUM_ACK_TTL))
}

impl ServerImpl {
    /// This node's own replicas: the answer to a peer's `ReplicaStatus` request.
    pub(crate) fn own_replica_status(&self) -> NodeStatus {
        let topology = self.engine.topology();
        // A single node has no one to disagree with, also while it starts.
        if topology.is_single_node() || !self.raft_replicated() {
            return static_status(topology, topology.node_id);
        }
        let me = u64::from(topology.node_id);
        let partitions = topology
            .hosted_partitions()
            .into_iter()
            .map(|p| {
                let Some(part) = self.raft_registry().get(p) else {
                    return (p, ReplicaStatus::default());
                };
                let metrics = part.raft.metrics().borrow_watched().clone();
                let running = metrics.running_state.is_ok()
                    && metrics.state != openraft::ServerState::Shutdown;
                let claims = metrics.state == openraft::ServerState::Leader;
                // A promotion that can still be undone does not lead yet.
                let leads = leads_with_quorum(&metrics, me)
                    && self.serves_led_partition(p)
                    && !self.lineage_unpublished(p)
                    && !self.promotion_adoption_pending(p);
                let status = ReplicaStatus {
                    leads,
                    active: running,
                    // A leader that cannot lead is not healthy; a follower of
                    // a partition without a leader is, as in Camunda.
                    healthy: running && (leads || !claims),
                    epoch: self.current_app_epoch(p),
                    term: metrics.current_term,
                };
                (p, status)
            })
            .collect();
        NodeStatus { partitions }
    }

    /// The cluster as this gateway knows it now. Never waits for a peer.
    pub(crate) fn live_topology(&self) -> LiveTopology {
        let topology = self.engine.topology();
        let nodes: Vec<Option<NodeView>> = (0..topology.num_nodes())
            .map(|node| {
                if node == topology.node_id {
                    Some(NodeView::Reported(self.own_replica_status()))
                } else {
                    self.peer_statuses.current(node)
                }
            })
            .collect();
        let leaders = (0..topology.num_partitions)
            .map(|p| {
                let claims: Vec<Option<(u64, u64)>> = nodes
                    .iter()
                    .map(|view| match view {
                        Some(NodeView::Reported(status)) => status
                            .partitions
                            .get(&p)
                            .filter(|s| s.leads)
                            .map(|s| (s.epoch, s.term)),
                        _ => None,
                    })
                    .collect();
                newest_claim(&claims)
                    .and_then(|node| u32::try_from(node).ok())
                    .or_else(|| self.legacy_leader(p, &nodes))
            })
            .collect();
        LiveTopology { nodes, leaders }
    }

    /// The leader this node's own member follows, when that is a peer it
    /// hears from of a release that cannot say so itself.
    fn legacy_leader(&self, p: u64, nodes: &[Option<NodeView>]) -> Option<u32> {
        let leader = if self.raft_replicated() {
            let part = self.raft_registry().get(p)?;
            let leader = crate::live_current_leader(&part.raft.metrics().borrow_watched())?;
            u32::try_from(leader).ok()?
        } else {
            self.engine.topology().leader_of(p)
        };
        matches!(nodes.get(leader as usize), Some(Some(NodeView::Legacy))).then_some(leader)
    }

    /// Asks `node` for its replicas. A peer that does not answer keeps its last
    /// view until [`STATUS_TTL`] ends it.
    pub(crate) async fn refresh_peer_status(&self, node: u32) {
        let Ok(Ok(link)) = tokio::time::timeout(REFRESH_BUDGET, self.peers.raft_link(node)).await
        else {
            return;
        };
        if !link.supports(nano_falcon_protocol::cluster_join::FEATURE_REPLICA_STATUS) {
            // An open link is no sign of life: the peer must answer.
            if link.ping(REFRESH_BUDGET).await.is_ok() {
                self.peer_statuses.record(node, NodeView::Legacy);
            }
            return;
        }
        let answer =
            tokio::time::timeout(REFRESH_BUDGET, link.replica_status(REFRESH_BUDGET)).await;
        if let Ok(Ok(answer)) = answer
            && answer.status == 200
            && let Some(status) = answer
                .body
                .and_then(|body| serde_json::from_value(body).ok())
        {
            self.peer_statuses.record(node, NodeView::Reported(status));
        }
    }

    /// Keeps [`PeerStatuses`] current: one task per peer, so that a dead peer
    /// does not delay the others. A no-op on a single node.
    pub(crate) fn spawn_peer_status_refresh(&self) {
        let topology = self.engine.topology();
        for node in (0..topology.num_nodes()).filter(|&n| n != topology.node_id) {
            let server = self.clone();
            tokio::spawn(async move {
                let mut tick = tokio::time::interval(REFRESH_INTERVAL);
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    tick.tick().await;
                    server.refresh_peer_status(node).await;
                }
            });
        }
    }

    /// Records every peer as reporting exactly its placement: a healthy cluster
    /// for tests whose peers do not run.
    #[cfg(test)]
    pub(crate) fn assume_peers_follow_placement(&self) {
        let topology = self.engine.topology();
        for node in (0..topology.num_nodes()).filter(|&n| n != topology.node_id) {
            self.peer_statuses
                .record(node, NodeView::Reported(static_status(topology, node)));
        }
    }
}

/// The state behind [`ServerImpl::live_topology`], shared by its clones.
pub(crate) type SharedPeerStatuses = Arc<PeerStatuses>;

#[cfg(test)]
mod tests {
    use super::*;

    fn reported(p: u64, status: ReplicaStatus) -> Option<NodeView> {
        Some(NodeView::Reported(NodeStatus {
            partitions: BTreeMap::from([(p, status)]),
        }))
    }

    const HEALTHY: ReplicaStatus = ReplicaStatus {
        leads: false,
        active: true,
        healthy: true,
        epoch: 0,
        term: 1,
    };

    #[test]
    fn the_newest_claim_wins() {
        assert_eq!(newest_claim(&[]), None);
        assert_eq!(newest_claim(&[None, None]), None);
        assert_eq!(newest_claim(&[None, Some((0, 1))]), Some(1));
        assert_eq!(newest_claim(&[Some((0, 1)), Some((0, 2))]), Some(1));
        // A promotion restarts the log, so its epoch counts before the term.
        assert_eq!(newest_claim(&[Some((0, 9)), Some((1, 1))]), Some(1));
        assert_eq!(newest_claim(&[None, Some((1, 1)), Some((1, 1))]), Some(1));
    }

    #[test]
    fn an_unknown_node_is_not_listed_and_nothing_unknown_is_healthy() {
        let live = LiveTopology {
            nodes: vec![
                reported(0, HEALTHY),
                None,
                Some(NodeView::Legacy),
                Some(NodeView::Reported(NodeStatus::default())),
            ],
            leaders: vec![None],
        };
        let view = |role, health| ReplicaView { role, health };
        assert!(live.is_listed(0) && !live.is_listed(1) && live.is_listed(2));
        assert!(!live.is_listed(4));
        assert_eq!(live.replica(0, 0), view("follower", "healthy"));
        assert_eq!(live.replica(1, 0).health, "unhealthy");
        assert_eq!(live.replica(2, 0), view("follower", "unhealthy"));
        assert_eq!(live.replica(3, 0), view("inactive", "unhealthy"));
    }

    /// Metrics of member 1 leading a group of `voters`.
    fn leading(voters: &[u64]) -> openraft::RaftMetrics<RaftConfig> {
        let voters: std::collections::BTreeSet<u64> = voters.iter().copied().collect();
        let nodes: BTreeMap<u64, _> = (1..=3)
            .map(|n| (n, openraft::BasicNode::default()))
            .collect();
        let membership = crate::oraft::Membership::new(vec![voters], nodes).expect("known voters");
        let mut m = openraft::RaftMetrics::<RaftConfig>::new_initial(1);
        m.membership_config = Arc::new(crate::oraft::StoredMembership::new(None, membership));
        m.state = openraft::ServerState::Leader;
        m.current_leader = Some(1);
        m
    }

    /// Red before the fix on openraft 0.10: it never stamps an acknowledgement
    /// for a leader that is alone, such as a promoted observer.
    #[tokio::test]
    async fn a_sole_voter_is_its_own_quorum() {
        assert!(leads_with_quorum(&leading(&[1]), 1), "learners don't count");
        assert!(!leads_with_quorum(&leading(&[2]), 1), "no longer a voter");
    }

    #[tokio::test(start_paused = true)]
    async fn a_leader_needs_a_recent_quorum() {
        let mut m = leading(&[1, 2, 3]);
        let now = || Some(openraft::alias::InstantOf::<RaftConfig>::now().into());
        assert!(!leads_with_quorum(&m, 1), "never acknowledged");
        m.last_quorum_acked = now();
        tokio::time::advance(QUORUM_ACK_TTL).await;
        assert!(leads_with_quorum(&m, 1));
        assert!(!leads_with_quorum(&m, 2));
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(!leads_with_quorum(&m, 1), "cut off");
        m.last_quorum_acked = now();
        m.state = openraft::ServerState::Follower;
        assert!(!leads_with_quorum(&m, 1));
    }

    #[tokio::test(start_paused = true)]
    async fn a_silent_peer_is_forgotten() {
        let peers = PeerStatuses::default();
        assert_eq!(peers.current(1), None, "never heard from");
        peers.record(1, NodeView::Legacy);
        tokio::time::advance(STATUS_TTL).await;
        assert_eq!(peers.current(1), Some(NodeView::Legacy));
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(peers.current(1), None);
    }

    #[test]
    fn a_report_of_another_release_is_readable() {
        let status: NodeStatus = serde_json::from_value(serde_json::json!({
            "partitions": { "2": { "leads": true, "somethingNew": 1 } }
        }))
        .unwrap();
        let replica = status.partitions[&2];
        assert!(replica.leads && !replica.healthy);
    }

    /// A peer of a release without `ReplicaStatus`: it advertises no features
    /// and answers pings until `silent`, then keeps its sockets open.
    async fn legacy_peer(silent: tokio::sync::watch::Receiver<bool>) -> String {
        use futures_util::StreamExt as _;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let mut silent = silent.clone();
                tokio::spawn(async move {
                    let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
                    tokio::select! {
                        biased;
                        () = async { drop(silent.wait_for(|s| *s).await) } => {}
                        () = async { while let Some(Ok(_)) = ws.next().await {} } => return,
                    }
                    std::future::pending::<()>().await;
                });
            }
        });
        crate::test_peer_url::peer_url(port)
    }

    #[tokio::test]
    async fn an_open_link_does_not_keep_a_silent_legacy_peer_listed() {
        let (silence, silent) = tokio::sync::watch::channel(false);
        let topology = Topology::genesis(crate::cluster::ClusterSettings {
            node_id: 0,
            peers: vec!["http://n0".into(), legacy_peer(silent).await],
            num_partitions: 2,
            replication_factor: 1,
            observers: Vec::new(),
        });
        let journals = topology
            .local_partitions()
            .iter()
            .map(|p| crate::Journal::in_memory_partition(*p))
            .collect();
        let server = crate::build_server_in_memory(journals, topology);

        server.refresh_peer_status(1).await;
        assert_eq!(server.peer_statuses.current(1), Some(NodeView::Legacy));

        silence.send(true).unwrap();
        server.peer_statuses.0.lock().unwrap().clear();
        server.refresh_peer_status(1).await;
        assert!(
            server.peers.raft_link(1).await.unwrap().is_raft_connected(),
            "the link still looks connected"
        );
        assert_eq!(server.peer_statuses.current(1), None);
    }
}
