//! #3577 / ADR 0072: a non-voting observer node on a REAL in-process Raft
//! cluster — three voters (RF=3, `quorum`) plus one observer.
//!
//! - no partition is owned or led by the observer, and it is never a voter;
//! - it hosts a learner member of every partition's group, and every
//!   committed entry reaches its replica engine;
//! - cutting the observer off has no effect on availability: writes keep
//!   committing on the voters' quorum.
//! - #3653: a mixed-version peer that sends no observers header is refused,
//!   and a failover/reclaim while the observer is disconnected (both `quorum`
//!   and `leader-durable`) never moves ownership or leadership to the
//!   observer, re-adds it as a learner and lets it catch up once healed.

use nano_server_raft::raft_logstore::assert_no_open_files;

use super::*;

const OBSERVER: u32 = 3;

fn leader_view(node: &ServerImpl, p: u64) -> Option<u64> {
    node.raft_registry()
        .get(p)
        .and_then(|part| part.raft.metrics().borrow_watched().current_leader)
}

/// How long one step of a test's setup may take. It only tells a hang from a
/// starved host (#5077), so it is far above what the step needs.
const SETUP_WAIT: std::time::Duration = std::time::Duration::from_secs(60);

/// How long the boot of a restarted node may take. Like [`SETUP_WAIT`] it only
/// tells a hang from a starved host (#5102). It stays below the time after
/// which nextest kills a test, so that a hang is reported as one.
const BOOT_WAIT: std::time::Duration = std::time::Duration::from_secs(150);

/// Boots a restarted `node`; panics when that hangs.
async fn boot_restarted(node: &ServerImpl) {
    tokio::time::timeout(BOOT_WAIT, node.raft_bootstrap())
        .await
        .expect("the restarted node boots");
}

/// Polls `cond` for up to ~10 s.
async fn eventually(mut cond: impl FnMut() -> bool) -> bool {
    for _ in 0..500 {
        if cond() {
            return true;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    false
}

/// Starts three voters (RF=3, `quorum`) plus one observer, in process.
async fn start_observer_cluster() -> [ServerImpl; 4] {
    let nodes = start_cluster_with_observers(&[OBSERVER]).await;
    match <[ServerImpl; 4]>::try_from(nodes) {
        Ok(nodes) => nodes,
        Err(_) => panic!("four nodes"),
    }
}

/// Starts three voters (RF=3, `quorum`) plus the `observers` (node ids
/// `3..`), in process.
async fn start_cluster_with_observers(observers: &[u32]) -> Vec<ServerImpl> {
    start_served_cluster_with_observers(observers).await.nodes
}

/// Counts the open sockets a [`TrackedListener`] accepted. Each socket holds
/// its own count, so it stays counted until the last task owning any part of it
/// (the HTTP connection, the Falcon reader or its detached writer) lets go;
/// `falcon::Registry` forgets a connection before its writer has ended.
#[derive(Clone, Default)]
struct AcceptedSockets(Arc<std::sync::atomic::AtomicUsize>);

impl AcceptedSockets {
    fn open(&self) -> usize {
        self.0.load(std::sync::atomic::Ordering::Acquire)
    }
}

struct TrackedListener {
    listener: tokio::net::TcpListener,
    accepted: AcceptedSockets,
}

impl axum::serve::Listener for TrackedListener {
    type Io = TrackedSocket;
    type Addr = std::net::SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        let (stream, addr) = axum::serve::Listener::accept(&mut self.listener).await;
        self.accepted
            .0
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        let open = OpenSocket(self.accepted.clone());
        (
            TrackedSocket {
                stream,
                _open: open,
            },
            addr,
        )
    }

    fn local_addr(&self) -> std::io::Result<Self::Addr> {
        self.listener.local_addr()
    }
}

/// One counted socket of [`AcceptedSockets`].
struct OpenSocket(AcceptedSockets);

impl Drop for OpenSocket {
    fn drop(&mut self) {
        self.0.0.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

/// An accepted socket. `stream` is declared, so closed, before the count drops.
struct TrackedSocket {
    stream: tokio::net::TcpStream,
    _open: OpenSocket,
}

impl tokio::io::AsyncRead for TrackedSocket {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl tokio::io::AsyncWrite for TrackedSocket {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.stream).poll_write(cx, buf)
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

/// Serves `app` on `listener`, returning the serve task and the count of the
/// sockets it accepted.
fn serve_tracked(
    app: axum::Router,
    listener: tokio::net::TcpListener,
) -> (tokio::task::JoinHandle<()>, AcceptedSockets) {
    let accepted = AcceptedSockets::default();
    let listener = TrackedListener {
        listener,
        accepted: accepted.clone(),
    };
    let serving = tokio::spawn(async move {
        axum::serve(listener, app).await.ok();
    });
    (serving, accepted)
}

/// Serves `server`'s peer-facing app (Falcon `/cluster` included) on
/// `listener`, returning the serve task and the count of the sockets it
/// accepted.
fn serve_peer_facing(
    server: &ServerImpl,
    listener: tokio::net::TcpListener,
) -> (tokio::task::JoinHandle<()>, AcceptedSockets) {
    let registry = falcon::Registry::new();
    falcon::spawn_dispatcher(server.clone(), registry.clone());
    serve_tracked(peer_facing_app(server.clone(), registry), listener)
}

/// A second handle to `listener`'s socket. While it lives the port stays
/// bound, so a node can be stopped and served again on its address without a
/// parallel test claiming the port in between.
fn same_socket(listener: &std::net::TcpListener) -> tokio::net::TcpListener {
    let clone = listener.try_clone().expect("clone listener");
    clone.set_nonblocking(true).expect("nonblocking listener");
    tokio::net::TcpListener::from_std(clone).expect("register listener")
}

/// A served cluster, indexed by node id: what a test needs to stop one node's
/// process and serve a restarted one on the same address.
struct ServedCluster {
    nodes: Vec<ServerImpl>,
    /// A second handle to each node's listening socket ([`same_socket`]).
    listeners: Vec<std::net::TcpListener>,
    /// Each node's serve task.
    handles: Vec<tokio::task::JoinHandle<()>>,
    /// The sockets each node has accepted. They run on detached tasks, so they
    /// outlive an aborted serve task.
    accepted: Vec<AcceptedSockets>,
}

/// [`start_cluster_with_observers`], keeping what serves each node. Every
/// partition is led by its owner, which keeps the role until it is stopped.
async fn start_served_cluster_with_observers(observers: &[u32]) -> ServedCluster {
    start_served_cluster_in_mode(observers, ReplicationMode::Quorum).await
}

/// [`start_served_cluster_with_observers`] in replication `mode`.
async fn start_served_cluster_in_mode(observers: &[u32], mode: ReplicationMode) -> ServedCluster {
    start_served_cluster_replicated(observers, mode, 3).await
}

/// Builds a node. With one configured voter it is built in Raft mode, as
/// production is: otherwise the owner folds a deployment differently from the
/// observer's replica, which then stops on the divergence.
fn build_node_as_a_process(journals: Vec<Journal>, topology: cluster::Topology) -> ServerImpl {
    if topology.effective_rf() == 1 {
        crate::build_in_raft_mode(|| build_server_in_memory(journals, topology))
    } else {
        build_server_in_memory(journals, topology)
    }
}

/// [`start_served_cluster_in_mode`] with `replication_factor` 3, or 1: voter 0
/// is then the only configured voter of every partition.
async fn start_served_cluster_replicated(
    observers: &[u32],
    mode: ReplicationMode,
    replication_factor: u32,
) -> ServedCluster {
    let count = 3 + observers.len() as u32;
    let mut listeners = Vec::new();
    let mut ports = Vec::new();
    for i in 0..count {
        let l =
            std::net::TcpListener::bind("127.0.0.1:0").unwrap_or_else(|_| panic!("bind node {i}"));
        ports.push(l.local_addr().expect("addr").port());
        listeners.push(l);
    }
    let peers: Vec<String> = ports
        .iter()
        .map(|p| crate::test_peer_url::peer_url(*p))
        .collect();
    let build_node = |node_id: u32| {
        let is_observer: Vec<bool> = (0..count).map(|n| observers.contains(&n)).collect();
        let mut layout = nano_server_runtime::cluster_layout::genesis_placement(
            &is_observer,
            3,
            replication_factor,
        )
        .expect("a layout");
        if replication_factor == 1 {
            let on_voter_0 = layout.partitions[0].clone();
            layout.partitions.fill(on_voter_0);
        }
        let topology =
            cluster::Topology::from_layout(node_id, peers.clone(), replication_factor, layout);
        let journals: Vec<Journal> = topology
            .local_partitions()
            .iter()
            .map(|p| Journal::in_memory_partition(*p))
            .collect();
        // `raft_bootstrap` reads the mode: set it before serving.
        let mut node = build_node_as_a_process(journals, topology);
        node.replication_mode = mode;
        node
    };
    let nodes: Vec<ServerImpl> = (0..count).map(build_node).collect();
    let (handles, accepted) = nodes
        .iter()
        .zip(&listeners)
        .map(|(server, listener)| serve_peer_facing(server, same_socket(listener)))
        .unzip();
    futures_util::future::join_all(nodes.iter().map(|n| n.raft_bootstrap())).await;
    // #5077: a test reads a partition's leader once and then works through it.
    // On a starved host a missed heartbeat would depose that leader in between,
    // so each owner leads its partition and keeps the role. No test built on
    // this needs its voters to elect a successor.
    for p in (0..3u64).filter(|_| replication_factor > 1) {
        let owner = nodes[0].engine.topology().owner_of(p) as usize;
        rf3_transfer_leadership([&nodes[0], &nodes[1], &nodes[2]], p, owner).await;
    }

    ServedCluster {
        nodes,
        listeners,
        handles,
        accepted,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn observer_learns_every_partition_and_never_votes_owns_or_leads() {
    let nodes = start_observer_cluster().await;
    let observer = &nodes[OBSERVER as usize];
    assert!(
        observer.engine.topology().local_partitions().is_empty(),
        "the observer owns nothing"
    );

    // Every partition elects a voter as leader, and the observer hosts a
    // learner member of every group.
    assert!(
        eventually(|| (0..3).all(|p| leader_view(&nodes[0], p).is_some())).await,
        "every partition elects a leader"
    );
    for p in 0..3u64 {
        let leader = leader_view(&nodes[0], p).expect("leader");
        assert_ne!(leader, u64::from(OBSERVER), "the observer leads p{p}");
        assert_eq!(leader, u64::from(nodes[0].engine.topology().owner_of(p)));
        let leader_node = &nodes[leader as usize];
        let part = leader_node.raft_registry().get(p).expect("leader hosts p");
        assert!(
            await_observer_learner(leader_node, p).await,
            "the observer is a learner of p{p}"
        );
        let m = part
            .raft
            .metrics()
            .borrow_watched()
            .membership_config
            .clone();
        assert!(
            !m.membership().voter_ids().any(|v| v == u64::from(OBSERVER)),
            "the observer is never a voter of p{p}"
        );
        assert!(
            observer.raft_registry().get(p).is_some(),
            "observer hosts p{p}"
        );
    }

    // Cluster-wide reads (identity, cluster variables, tenant validation)
    // resolve through the observer's partition-0 replica: it owns no actor,
    // so indexing the owned set would panic.
    let _ = observer.cluster_variable_state().await;
    let _ = observer
        .reject_tenant_when_multi_tenancy_disabled(None, "observer read")
        .await;
    assert!(!observer.is_process_definition_key(1).await);

    // Writes commit and reach the observer's replica engine.
    let proc = ProcessBuilder::new("obs")
        .start_event("s")
        .service_task("t", "obs-job")
        .end_event("e")
        .connect("s", "t")
        .connect("t", "e")
        .build()
        .expect("valid process");
    let mut names = std::collections::HashMap::new();
    names.insert("obs".to_string(), "obs.bpmn".to_string());
    let p0_leader = &nodes[leader_view(&nodes[0], 0).expect("p0 leader") as usize];
    p0_leader
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy through partition 0's leader");

    let create_on_every_partition = || async {
        for p in 0..3u64 {
            let leader = &nodes[leader_view(&nodes[0], p).expect("leader") as usize];
            let part = leader.raft_registry().get(p).expect("leader hosts p");
            // The deployment reaches p's log asynchronously; retry until the
            // create resolves the definition.
            let mut created = false;
            for _ in 0..500 {
                let item = tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    part.propose_result(
                        Command::create_instance_full(
                            "obs",
                            std::collections::BTreeMap::new(),
                            Vec::new(),
                            None,
                        ),
                        now_millis(),
                    ),
                )
                .await
                .expect("a write never waits on the observer")
                .expect("create commits on the voters' quorum");
                if item.error.is_none() {
                    created = true;
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            assert!(created, "create on p{p} resolves the deployment");
        }
    };
    create_on_every_partition().await;
    let applied_to_leader_index = || async {
        for p in 0..3u64 {
            let leader = &nodes[leader_view(&nodes[0], p).expect("leader") as usize];
            let idx = leader
                .raft_registry()
                .get(p)
                .expect("leader hosts p")
                .raft
                .metrics()
                .borrow_watched()
                .last_log_index;
            observer
                .raft_registry()
                .get(p)
                .expect("observer hosts p")
                .raft
                .wait(Some(std::time::Duration::from_secs(30)))
                .applied_index_at_least(idx, "the observer applies the leader's log")
                .await
                .unwrap_or_else(|e| panic!("observer p{p} up to {idx:?}: {e}"));
        }
    };
    applied_to_leader_index().await;
    for p in 0..3u64 {
        let jobs = observer
            .engine_handle_for(p)
            .expect("observer replica engine for p")
            .with(|j| {
                j.state()
                    .jobs
                    .values()
                    .filter(|job| job.job_type == "obs-job")
                    .count()
            })
            .await;
        assert_eq!(jobs, 1, "the observer's replica of p{p} holds the instance");
    }

    // Cut the observer off: writes keep committing on the voters.
    for i in 0..3u32 {
        nodes[i as usize].peers.fail_node(OBSERVER).await;
        observer.peers.fail_node(i).await;
    }
    create_on_every_partition().await;
    for p in 0..3u64 {
        let leader = leader_view(&nodes[0], p).expect("a leader without the observer");
        assert_ne!(leader, u64::from(OBSERVER));
    }
    // #3620 item 1: the per-request capability admission of a gateway write
    // ignores the unreachable observer on every voter.
    for voter in &nodes[..3] {
        assert!(
            voter.fail_job_variables_cluster_ready(true).await.is_ok(),
            "an unreachable observer must not refuse gateway writes"
        );
    }
    // Heal: the observer catches up again.
    for i in 0..3u32 {
        nodes[i as usize].peers.heal_node(OBSERVER).await;
        observer.peers.heal_node(i).await;
    }
    applied_to_leader_index().await;

    // #3591: the observer's lag is exported by each partition's leader — as a
    // `/metrics` gauge, in `GET /v2/topology` and in the console topology.
    for p in 0..3u64 {
        let leader = leader_view(&nodes[0], p).expect("leader") as usize;
        assert!(
            eventually(|| crate::observer_replication_lag(&nodes[leader], p, OBSERVER).is_some())
                .await,
            "the leader of p{p} reports the observer's lag"
        );
        for (i, node) in nodes.iter().enumerate() {
            assert_eq!(
                crate::observer_replication_lag(node, p, i as u32),
                None,
                "node {i} is not an observer (p{p})"
            );
            if i != leader {
                assert_eq!(
                    crate::observer_replication_lag(node, p, OBSERVER),
                    None,
                    "only p{p}'s leader knows the lag, not node {i}"
                );
            }
        }
        let body = crate::metrics_body(&nodes[leader]).await;
        assert!(
            body.contains(&format!(
                "nanobpm_observer_replication_lag_entries{{partition=\"{p}\",observer=\"{OBSERVER}\"}} "
            )),
            "the leader of p{p} exports the lag gauge"
        );
    }
    assert!(
        !crate::metrics_body(observer)
            .await
            .contains("nanobpm_observer_replication_lag_entries{"),
        "the observer leads nothing, so it exports no lag series"
    );

    use apis::cluster::GetTopologyResponse as Resp;
    let gateway = &nodes[0];
    let led_by_gateway: Vec<u64> = (0..3u64)
        .filter(|p| leader_view(gateway, *p) == Some(0))
        .collect();
    assert!(!led_by_gateway.is_empty(), "node 0 leads a partition");
    for peer in 1..=OBSERVER {
        // A real node answers the ping that stands in for a report of a release
        // without one.
        let link = gateway.peers.raft_link(peer).await.expect("link");
        link.ping(std::time::Duration::from_secs(5))
            .await
            .expect("pong");
        gateway.refresh_peer_status(peer).await;
    }
    let t = match gateway.get_topology_impl().await.expect("topology") {
        Resp::Status200_ObtainsTheCurrentTopologyOfTheClusterTheGatewayIsPartOf(t) => t,
        other => panic!("expected 200 topology, got {other:?}"),
    };
    assert_eq!(t.brokers.len(), 4, "the observer is a broker");
    for b in &t.brokers {
        if b.node_id == OBSERVER as i32 {
            assert_eq!(b.nano_observer, Some(true));
            assert_eq!(
                b.partitions
                    .iter()
                    .map(|p| p.partition_id)
                    .collect::<Vec<_>>(),
                vec![1, 2, 3],
                "the observer lists every partition"
            );
            for part in &b.partitions {
                assert_eq!(part.role, "follower", "an observer never leads");
                let led = led_by_gateway.contains(&((part.partition_id - 1) as u64));
                assert_eq!(
                    part.nano_replication_lag.is_some(),
                    led,
                    "lag is reported exactly for partitions the gateway leads"
                );
            }
        } else {
            assert_eq!(b.nano_observer, None);
            assert!(
                b.partitions
                    .iter()
                    .all(|p| p.nano_replication_lag.is_none())
            );
        }
    }

    #[cfg(feature = "console")]
    {
        let console = serde_json::to_value(nano_server_console::topology(gateway)).expect("json");
        let nodes_json = console["nodes"].as_array().expect("nodes");
        for n in nodes_json {
            assert_eq!(
                n["is_observer"].as_bool(),
                Some(n["node_id"] == OBSERVER),
                "console node {n}"
            );
        }
        for part in console["partitions"].as_array().expect("partitions") {
            let p = part["partition_id"].as_u64().expect("id") - 1;
            assert!(
                !part["replicas"]
                    .as_array()
                    .expect("replicas")
                    .contains(&serde_json::json!(OBSERVER)),
                "an observer is never a replica of p{p}"
            );
            let observers = part["observers"].as_array().expect("observers");
            assert_eq!(observers.len(), 1);
            assert_eq!(observers[0]["node_id"], OBSERVER);
            assert_eq!(
                observers[0]["replication_lag"].is_u64(),
                led_by_gateway.contains(&p),
                "console lag for p{p}"
            );
        }
    }

    // #3620 item 4: definition reads served BY the observer (it owns no
    // read-model shard) see the deployment through its definition mirror.
    let mut last = None;
    observer.sync_observer_definition_mirror(&mut last).await;
    use apis::process_definition::{
        GetProcessDefinitionResponse as GetResp, GetProcessDefinitionXmlResponse as XmlResp,
        SearchProcessDefinitionsResponse as SearchResp,
    };
    match observer.search_process_definitions_impl(&None).await {
        Ok(SearchResp::Status200_TheProcessDefinitionSearchResult(r)) => {
            assert_eq!(r.items.len(), 1, "the observer sees the deployment");
        }
        other => panic!("observer definition search: {other:?}"),
    }
    let key = observer
        .store
        .process_definitions()
        .first()
        .expect("mirrored definition")
        .key;
    let path = models::GetProcessDefinitionPathParams {
        process_definition_key: key.to_string(),
    };
    assert!(matches!(
        observer.get_process_definition_impl(&path).await,
        Ok(GetResp::Status200_TheProcessDefinitionIsSuccessfullyReturned(_))
    ));
    let path = models::GetProcessDefinitionXmlPathParams {
        process_definition_key: key.to_string(),
    };
    assert!(!matches!(
        observer.get_process_definition_xml_impl(&path).await,
        Ok(XmlResp::Status404_TheProcessDefinitionWithTheGivenKeyWasNotFound(_))
    ));

    // #3620 item 2: a membership naming a configured observer a VOTER (a
    // former voter whose wiped data was re-replicated that membership) is
    // demoted by the leader's reconcile; `add_learner` alone never would.
    let leader = &nodes[leader_view(&nodes[0], 0).expect("p0 leader") as usize];
    let part = leader.raft_registry().get(0).expect("leader hosts p0");
    let mut voters: Vec<u64> = part
        .raft
        .metrics()
        .borrow_watched()
        .membership_config
        .membership()
        .voter_ids()
        .collect();
    voters.push(u64::from(OBSERVER));
    part.change_voters_to(voters)
        .await
        .expect("promote the observer to voter (the hazard)");
    let observer_votes = || {
        part.raft
            .metrics()
            .borrow_watched()
            .membership_config
            .membership()
            .voter_ids()
            .any(|v| v == u64::from(OBSERVER))
    };
    assert!(observer_votes(), "setup: the observer is a voter");
    leader
        .reconcile_leader_durable_learners(0, &leader.engine.topology().clone())
        .await;
    assert!(
        eventually(|| !observer_votes()).await,
        "the leader demotes the observer from the voter set"
    );
    assert!(
        part.raft
            .metrics()
            .borrow_watched()
            .membership_config
            .membership()
            .non_write_voter_ids()
            .any(|l| l == u64::from(OBSERVER)),
        "the demoted observer stays a learner"
    );

    for node in &nodes {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

/// ADR 0072: an observer whose recovered Raft log names it a VOTER must be
/// refused (a restart does not demote it); a learner/absent observer is fine.
#[test]
fn observer_recovered_as_voter_is_refused() {
    assert!(crate::observer_recovered_as_voter(3, 0, &[0, 1, 3]).is_some());
    assert!(crate::observer_recovered_as_voter(3, 0, &[0, 1, 2]).is_none());
    assert!(crate::observer_recovered_as_voter(3, 0, &[]).is_none());
}

/// A failover leader re-adds every member that missed its promotion —
/// observers included — and never itself or a present voter/learner.
#[test]
fn failover_reconcile_targets_only_missing_members() {
    // Partition replicas {1, 2} + observer 3; node 2 leads by failover.
    let members = [1, 2, 3];
    assert_eq!(
        crate::missing_failover_members(&members, 2, &[2]),
        vec![1, 3]
    );
    assert_eq!(
        crate::missing_failover_members(&members, 2, &[2, 1]),
        vec![3]
    );
    assert!(crate::missing_failover_members(&members, 2, &[2, 1, 3]).is_empty());
}

/// ADR 0072 reconcile dispatch keys on the promotion epoch, not ownership: a
/// reclaimed owner (epoch > 0) leads a fresh lineage, so a member (e.g. an
/// observer disconnected across the reclaim) still hosting the previous
/// lineage must be re-added through the step-down barrier.
#[test]
fn reconcile_dispatch_routes_reclaimed_owner_through_stepdown() {
    use crate::LeaderDurableReconcile::{Bootstrap, ThroughStepdown};
    // Reclaimed owner: promoted lineage -> barrier (the regression).
    assert_eq!(
        crate::leader_durable_reconcile_path(true, false, 3),
        Some(ThroughStepdown)
    );
    // Failover leader: promoted lineage -> barrier.
    assert_eq!(
        crate::leader_durable_reconcile_path(false, false, 2),
        Some(ThroughStepdown)
    );
    // Never-promoted owned lineage -> direct add.
    assert_eq!(
        crate::leader_durable_reconcile_path(true, false, 0),
        Some(Bootstrap)
    );
    assert_eq!(
        crate::leader_durable_reconcile_path(true, true, 0),
        Some(Bootstrap)
    );
    // Promoted lineage still in hold-down -> wait.
    assert_eq!(crate::leader_durable_reconcile_path(true, true, 3), None);
    assert_eq!(crate::leader_durable_reconcile_path(false, true, 3), None);
    // Not owned and never promoted -> nothing to heal.
    assert_eq!(crate::leader_durable_reconcile_path(false, false, 0), None);
}

// ---------------------------------------------------------------------------
// #3653: mixed-version join and reclaim-while-observer-disconnected coverage.
// ---------------------------------------------------------------------------

/// A served RF=3 cluster of three voters plus observer [`OBSERVER`], in
/// `mode`, bootstrapped. Returns the nodes, their peer URLs and serve tasks.
async fn boot_observer_cluster(
    mode: ReplicationMode,
) -> (
    Vec<ServerImpl>,
    Vec<String>,
    Vec<tokio::task::JoinHandle<()>>,
) {
    let (nodes, peers, handles) = serve_observer_cluster(mode).await;
    tokio::join!(
        nodes[0].raft_bootstrap(),
        nodes[1].raft_bootstrap(),
        nodes[2].raft_bootstrap(),
        nodes[3].raft_bootstrap()
    );
    assert!(
        eventually(|| (0..3).all(|p| leader_view(&nodes[0], p).is_some())).await,
        "every partition elects a leader"
    );
    (nodes, peers, handles)
}

/// The nodes of [`boot_observer_cluster`], serving their peers but before
/// their Raft bootstrap: none hosts a core yet.
async fn serve_observer_cluster(
    mode: ReplicationMode,
) -> (
    Vec<ServerImpl>,
    Vec<String>,
    Vec<tokio::task::JoinHandle<()>>,
) {
    let mut listeners = Vec::new();
    let mut ports = Vec::new();
    for i in 0..4u32 {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap_or_else(|_| panic!("bind node {i}"));
        ports.push(l.local_addr().expect("addr").port());
        listeners.push(l);
    }
    let peers: Vec<String> = ports
        .iter()
        .map(|p| crate::test_peer_url::peer_url(*p))
        .collect();
    let mut nodes: Vec<ServerImpl> = (0..4u32)
        .map(|node_id| {
            let topology = cluster::Topology::genesis(cluster::ClusterSettings {
                node_id,
                peers: peers.clone(),
                num_partitions: 3,
                replication_factor: 3,
                observers: vec![OBSERVER],
            });
            let journals: Vec<Journal> = topology
                .local_partitions()
                .iter()
                .map(|p| Journal::in_memory_partition(*p))
                .collect();
            build_server_in_memory(journals, topology)
        })
        .collect();
    // `replication_mode` is read by `raft_bootstrap`: set it before serving.
    for node in &mut nodes {
        node.replication_mode = mode;
    }
    let mut handles = Vec::new();
    for server in &nodes {
        let listener = listeners.remove(0);
        let registry = falcon::Registry::new();
        falcon::spawn_dispatcher(server.clone(), registry.clone());
        let app = peer_facing_app(server.clone(), registry);
        handles.push(tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        }));
    }
    (nodes, peers, handles)
}

async fn shutdown_cluster(nodes: &[ServerImpl], handles: Vec<tokio::task::JoinHandle<()>>) {
    for node in nodes {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
    for h in handles {
        h.abort();
    }
}

fn observer_is_learner(node: &ServerImpl, p: u64) -> bool {
    node.raft_registry().get(p).is_some_and(|part| {
        let m = part
            .raft
            .metrics()
            .borrow_watched()
            .membership_config
            .clone();
        m.membership()
            .non_write_voter_ids()
            .any(|l| l == u64::from(OBSERVER))
    })
}

fn observer_is_voter(node: &ServerImpl, p: u64) -> bool {
    node.raft_registry().get(p).is_some_and(|part| {
        let m = part
            .raft
            .metrics()
            .borrow_watched()
            .membership_config
            .clone();
        m.membership().voter_ids().any(|v| v == u64::from(OBSERVER))
    })
}

/// Waits (~10 s) until `leader` holds the observer as a learner of `p`,
/// running the same learner reconcile as the production self-heal loops
/// (`spawn_observer_learner_reconcile` / the leader-durable recovery tick),
/// which tests do not spawn: a bootstrap `add_learner` that did not land
/// under load is re-added, exactly as in production.
async fn await_observer_learner(leader: &ServerImpl, p: u64) -> bool {
    let topology = leader.engine.topology().clone();
    for _ in 0..100 {
        if observer_is_learner(leader, p) {
            return true;
        }
        leader.reconcile_leader_durable_learners(p, &topology).await;
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    observer_is_learner(leader, p)
}

/// Cuts the observer off from every voter (both directions).
async fn isolate_observer(nodes: &[ServerImpl]) {
    for i in 0..3u32 {
        nodes[i as usize].peers.fail_node(OBSERVER).await;
        nodes[OBSERVER as usize].peers.fail_node(i).await;
    }
}

async fn heal_observer(nodes: &[ServerImpl]) {
    for i in 0..3u32 {
        nodes[i as usize].peers.heal_node(OBSERVER).await;
        nodes[OBSERVER as usize].peers.heal_node(i).await;
    }
}

/// Waits until the observer's replica of `p` has applied `leader`'s log.
async fn observer_catches_up(nodes: &[ServerImpl], leader: &ServerImpl, p: u64) {
    let idx = leader
        .raft_registry()
        .get(p)
        .expect("leader hosts p")
        .raft
        .metrics()
        .borrow_watched()
        .last_log_index;
    nodes[OBSERVER as usize]
        .raft_registry()
        .get(p)
        .expect("observer hosts p")
        .raft
        .wait(Some(std::time::Duration::from_secs(30)))
        .applied_index_at_least(idx, "the observer applies the leader's log")
        .await
        .unwrap_or_else(|e| panic!("observer p{p} up to {idx:?}: {e}"));
    assert_replica_state_matches(leader, &nodes[OBSERVER as usize], p).await;
}

/// The replica-state fingerprint compared by [`assert_replica_state_matches`]:
/// the keys of every live instance and job of partition `p`.
async fn replica_state_fingerprint(node: &ServerImpl, p: u64) -> (Vec<u64>, Vec<u64>) {
    node.engine_handle_for(p)
        .expect("replica engine for p")
        .with(|j| {
            let s = j.state();
            (
                s.instances.keys().copied().collect(),
                s.jobs.keys().copied().collect(),
            )
        })
        .await
}

/// Defect-class guard (#3689): a replica that has applied the leader's log up
/// to the leader's last index must hold the leader's state. An equal applied
/// `LogId` over a different state is a silent divergence (a member that
/// missed an intermediate lineage and replayed only the new one).
async fn assert_replica_state_matches(leader: &ServerImpl, replica: &ServerImpl, p: u64) {
    let want = replica_state_fingerprint(leader, p).await;
    let got = replica_state_fingerprint(replica, p).await;
    assert_eq!(
        got, want,
        "p{p}: the replica applied the leader's log but its state differs from the leader's"
    );
}

/// Mixed-version rolling upgrade (ADR 0072): a pre-#3577 peer sends no
/// `x-nano-cluster-observers` header, which reads as "no observers". Next to
/// members configured with an observer it would place partitions on that
/// observer, so the observer-aware member refuses the link; a dialer that
/// presents the agreed set is admitted. The refused peer never moves
/// ownership or leadership onto the observer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mixed_version_peer_without_observers_header_is_refused() {
    let (nodes, peers, handles) = boot_observer_cluster(ReplicationMode::Quorum).await;
    let agreed = crate::cluster::observers_header(&[OBSERVER]);
    for (i, url) in peers.iter().enumerate() {
        // Pre-#3577 binary: topology-aware (sends its partition count) but
        // sends no observers header at all.
        let legacy =
            nano_server_raft::peer::PeerLink::connect_member(url, Some(3), None, &[]).await;
        let err = legacy
            .err()
            .unwrap_or_else(|| panic!("node {i} admitted a peer without the observers header"));
        assert!(
            err.to_string().contains("NANOBPMN_OBSERVERS"),
            "node {i} refuses on the observer mismatch: {err}"
        );
        // An observer-aware peer configured with no observers is refused too.
        assert!(
            nano_server_raft::peer::PeerLink::connect_member(url, Some(3), Some(""), &[])
                .await
                .is_err(),
            "node {i} admitted a peer configured with no observers"
        );
        // Control: the agreed observer set is admitted.
        nano_server_raft::peer::PeerLink::connect_member(url, Some(3), Some(&agreed), &[])
            .await
            .unwrap_or_else(|e| panic!("node {i} refused the agreed observer set: {e}"));
    }
    for p in 0..3u64 {
        let leader = leader_view(&nodes[0], p).expect("leader");
        assert_ne!(leader, u64::from(OBSERVER), "the observer leads p{p}");
        assert_eq!(leader, u64::from(nodes[0].engine.topology().owner_of(p)));
        assert!(!observer_is_voter(&nodes[leader as usize], p));
    }
    shutdown_cluster(&nodes, handles).await;
}

/// Deploys the one-service-task `obs` process through partition 0's leader.
async fn deploy_obs(leader0: &ServerImpl) {
    let proc = ProcessBuilder::new("obs")
        .start_event("s")
        .service_task("t", "obs-job")
        .end_event("e")
        .connect("s", "t")
        .connect("t", "e")
        .build()
        .expect("valid process");
    let mut names = std::collections::HashMap::new();
    names.insert("obs".to_string(), "obs.bpmn".to_string());
    leader0
        .deploy_resources_locally(
            vec![proc],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy through partition 0's leader");
    complete_deferred_installs(leader0).await;
}

/// Delivers a deployment that a partition could not take in time during the
/// deploy (#5077). The deploy succeeds anyway and leaves the rest to the
/// deployment-log reconciler, which in-process nodes do not run: without this,
/// the definition would never reach that partition.
async fn complete_deferred_installs(leader0: &ServerImpl) {
    let deferred = || {
        leader0
            .deployment_log_reconcile
            .pending
            .load(std::sync::atomic::Ordering::SeqCst)
    };
    let deadline = std::time::Instant::now() + SETUP_WAIT;
    while deferred() {
        assert!(
            std::time::Instant::now() < deadline,
            "a partition never took the deployment"
        );
        leader0.reconcile_deployment_logs().await;
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

/// Commits one `obs` instance on `p` through its current `leader`, retrying
/// until the deployment has reached `p`'s log.
async fn create_obs_on(leader: &ServerImpl, p: u64) {
    let part = leader.raft_registry().get(p).expect("leader hosts p");
    create_obs_instance(&part, p).await;
}

async fn obs_jobs(node: &ServerImpl, p: u64) -> usize {
    node.engine_handle_for(p)
        .expect("replica engine for p")
        .with(|j| {
            j.state()
                .jobs
                .values()
                .filter(|job| job.job_type == "obs-job")
                .count()
        })
        .await
}

/// `quorum` failover with the observer disconnected: partition 0's owner is
/// cut off, the remaining voters elect a successor (never the observer),
/// writes commit without the observer, and once healed the successor holds
/// the observer as a learner (`bootstrap_learners`) and the observer catches
/// up on everything committed while it was away.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quorum_failover_while_observer_disconnected_keeps_it_a_learner() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::Quorum).await;
    let topology = nodes[0].engine.topology().clone();
    assert_eq!(topology.owner_of(0), 0);
    deploy_obs(&nodes[0]).await;

    isolate_observer(&nodes).await;
    // Fail partition 0's owner: cut node 0 off from the other voters.
    for i in 1..3u32 {
        nodes[0].peers.fail_node(i).await;
        nodes[i as usize].peers.fail_node(0).await;
    }
    let mut successor = None;
    assert!(
        eventually(|| {
            successor = leader_view(&nodes[1], 0).filter(|&l| l != 0);
            successor.is_some() && leader_view(&nodes[2], 0) == successor
        })
        .await,
        "the surviving voters elect a successor for p0"
    );
    let successor = successor.expect("successor");
    assert_ne!(successor, u64::from(OBSERVER), "the observer never leads");
    assert!(successor == 1 || successor == 2);
    assert_eq!(
        topology.owner_of(0),
        0,
        "ownership never moves (and never to the observer)"
    );
    let leader = &nodes[successor as usize];
    create_obs_on(leader, 0).await;
    assert!(!observer_is_voter(leader, 0), "the observer never votes");

    // Heal the observer: the successor (re)adds it as a learner — the same
    // reconcile the quorum self-heal loop runs — and it catches up.
    heal_observer(&nodes).await;
    assert!(
        crate::bootstrap_learners(&topology, 0, false).contains(&OBSERVER),
        "the observer is a bootstrap learner of p0"
    );
    assert!(
        await_observer_learner(leader, 0).await,
        "the successor holds the observer as a learner of p0"
    );
    assert!(!observer_is_voter(leader, 0));
    observer_catches_up(&nodes, leader, 0).await;
    assert_eq!(
        obs_jobs(&nodes[OBSERVER as usize], 0).await,
        1,
        "the write committed while the observer was away reaches it"
    );
    shutdown_cluster(&nodes, handles).await;
}

/// `leader-durable` failover AND reclaim with the observer disconnected
/// throughout: the deterministic successor promotes (never the observer, whose
/// own recovery tick must not promote either), the owner rejoins and reclaims
/// at a higher epoch, and once the observer heals the reclaimed owner re-adds
/// it as a learner of the fresh lineage and it catches up with the leader's
/// log.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leader_durable_reclaim_while_observer_disconnected_readds_it() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::LeaderDurable).await;
    let topology = nodes[0].engine.topology().clone();
    assert_eq!(topology.owner_of(0), 0);
    let observer = &nodes[OBSERVER as usize];
    assert!(
        await_observer_learner(&nodes[0], 0).await,
        "the observer starts as a learner of p0"
    );
    deploy_obs(&nodes[0]).await;
    create_obs_on(&nodes[0], 0).await;
    // The survivor must promote from a warm replica, and the observer must
    // hold the initial instance before it is isolated: receiver seeding of a
    // fresh lineage is not yet full-state (#3689), so an observer that missed
    // it could end up with only the post-reclaim instance.
    // Drive node 0's learner reconcile each poll (as the production recovery
    // loop would): bootstrap may have exhausted its `add_learner` retries for
    // a voter learner even though the observer was added.
    let mut warm = false;
    for _ in 0..LEADER_SHIP_POLL_ITERS {
        if obs_jobs(&nodes[1], 0).await == 1 && obs_jobs(observer, 0).await == 1 {
            warm = true;
            break;
        }
        nodes[0]
            .reconcile_leader_durable_learners(0, &topology)
            .await;
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        warm,
        "the create ships to node 1 and the observer before the outage"
    );

    isolate_observer(&nodes).await;
    // Owner outage (dial-able afterwards so it can rejoin).
    for p in 0..3u64 {
        if let Some(part) = nodes[0].raft_registry().get(p) {
            part.raft.shutdown().await.ok();
        }
    }
    nodes[1].peers.fail_node(0).await;
    nodes[2].peers.fail_node(0).await;

    let mut states: Vec<RecoveryState> = (0..4).map(|_| RecoveryState::default()).collect();
    let mut promoted = false;
    for _ in 0..200 {
        for i in 1..4usize {
            nodes[i]
                .leader_durable_recovery_tick(1, &mut states[i])
                .await;
        }
        assert_ne!(
            leader_view(observer, 0),
            Some(u64::from(OBSERVER)),
            "the observer never promotes itself"
        );
        if leader_view(&nodes[1], 0) == Some(1) {
            promoted = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(promoted, "node 1 fails over partition 0");
    assert!(!observer_is_voter(&nodes[1], 0));
    create_obs_on(&nodes[1], 0).await;

    // Owner rejoins as a learner of the failover leader, then reclaims.
    nodes[1].peers.heal_node(0).await;
    nodes[2].peers.heal_node(0).await;
    nodes[0].handle_promotion(0, 1, 1).await;
    let node0_addr = topology.peer_addr(0).expect("node 0 address").to_string();
    nodes[1]
        .raft_registry()
        .get(0)
        .expect("node 1 leads partition 0")
        .add_learner(0, openraft::BasicNode::new(node0_addr))
        .await
        .ok();
    assert!(
        eventually(|| leader_view(&nodes[0], 0) == Some(1)).await,
        "the rejoined owner follows the failover leader"
    );
    // Let the owner apply the failover write before it reclaims, so the
    // reclaimed lineage carries every acknowledged write.
    let failover_idx = nodes[1]
        .raft_registry()
        .get(0)
        .expect("node 1 leads p0")
        .raft
        .metrics()
        .borrow_watched()
        .last_log_index;
    nodes[0]
        .raft_registry()
        .get(0)
        .expect("node 0 hosts p0")
        .raft
        .wait(Some(std::time::Duration::from_secs(30)))
        .applied_index_at_least(failover_idx, "the owner applies the failover log")
        .await
        .expect("the rejoined owner catches up with the failover leader");
    assert_eq!(obs_jobs(&nodes[0], 0).await, 2);
    states[0].established.insert(0u64);
    let mut reclaimed = false;
    for _ in 0..600 {
        nodes[0]
            .leader_durable_recovery_tick(1, &mut states[0])
            .await;
        if leader_view(&nodes[0], 0) == Some(0) {
            reclaimed = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(reclaimed, "the owner reclaims partition 0");
    assert_ne!(leader_view(observer, 0), Some(u64::from(OBSERVER)));
    create_obs_on(&nodes[0], 0).await;

    // Heal the observer: the reclaimed owner's recovery tick re-adds it as a
    // learner of the fresh lineage (through the step-down barrier) and the
    // observer catches up on every write it missed.
    heal_observer(&nodes).await;
    assert!(crate::bootstrap_learners(&topology, 0, true).contains(&OBSERVER));
    let mut readded = false;
    for _ in 0..1500 {
        for i in 0..4usize {
            nodes[i]
                .leader_durable_recovery_tick(1, &mut states[i])
                .await;
        }
        assert_ne!(leader_view(observer, 0), Some(u64::from(OBSERVER)));
        if leader_view(&nodes[0], 0) == Some(0)
            && observer_is_learner(&nodes[0], 0)
            && leader_view(observer, 0) == Some(0)
        {
            readded = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        readded,
        "the reclaimed owner re-adds the observer as a learner"
    );
    assert!(!observer_is_voter(&nodes[0], 0));
    observer_catches_up(&nodes, &nodes[0], 0).await;
    // The observer is on the reclaimed lineage and holds every write: the
    // pre-outage one, the failover-lineage one it missed while disconnected
    // (installed from the promoter's snapshot, #3689) and the post-reclaim one.
    assert_eq!(
        obs_jobs(observer, 0).await,
        3,
        "the observer holds the full state, including the missed failover lineage"
    );
    shutdown_cluster(&nodes, handles).await;
}

/// #3682: the observer's gateway leads no partition (ADR 0072), so
/// `apply_or_forward_instance_less_create` takes its `led_partitions().is_empty()`
/// branch and forwards a standalone decision evaluation and an unkeyed
/// conditional start evaluation to a voter partition leader over
/// `ForwardInstanceLessCreate` (#3680). Both answer 200 and commit on a
/// voter's partition.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn observer_gateway_forwards_decision_and_conditional_evaluations_to_a_voter() {
    use apis::conditional::EvaluateConditionalsResponse as CondResp;
    use apis::decision_definition::EvaluateDecisionResponse as DecResp;
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::Quorum).await;
    let observer = &nodes[OBSERVER as usize];
    assert!(
        observer.led_partitions().is_empty(),
        "the observer leads no partition"
    );

    let mut bpmn_names = std::collections::HashMap::new();
    bpmn_names.insert("cond-start".to_string(), "cond-start.bpmn".to_string());
    let mut drg_names = std::collections::HashMap::new();
    drg_names.insert("greet-drg".to_string(), "greet.dmn".to_string());
    nodes[0]
        .deploy_resources_locally(
            vec![super::instance_less_forward_rf3::conditional_start_process()],
            &bpmn_names,
            vec![issue_1292_drg("hallo")],
            &drg_names,
            "<default>",
        )
        .await
        .expect("deploy through partition 0's leader");
    for p in 0..3u64 {
        let leader = &nodes[leader_view(&nodes[0], p).expect("leader") as usize];
        assert!(
            await_observer_learner(leader, p).await,
            "the observer is a learner of p{p}"
        );
        observer_catches_up(&nodes, leader, p).await;
    }

    // Readiness is read-only: wait until every partition leader's engine
    // holds both deployed definitions, so each evaluation below is invoked
    // exactly once and must answer 200 on its first call.
    for p in 0..3u64 {
        let leader = &nodes[leader_view(&nodes[0], p).expect("leader") as usize];
        let handle = leader.engine_handle_for(p).expect("leader engine");
        let mut deployed = false;
        for _ in 0..250 {
            if handle
                .with(|j| {
                    let state = j.engine().state();
                    state.latest_active_process("cond-start").is_some()
                        && state.drg_version("greet-drg", 1).is_some()
                })
                .await
            {
                deployed = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(deployed, "p{p}'s leader holds the deployed definitions");
    }

    // Decision evaluation through the observer's gateway.
    let mut variables = std::collections::HashMap::new();
    variables.insert(
        "lang".to_string(),
        nanobpm_gateway_rest::types::Object(serde_json::json!("de")),
    );
    let mut by_id = models::DecisionEvaluationById::new("root".to_string());
    by_id.variables = Some(variables);
    let decision_key = match observer
        .evaluate_decision_impl(
            &models::DecisionEvaluationInstruction::DecisionEvaluationById(by_id),
        )
        .await
        .expect("evaluate returns a response")
    {
        DecResp::Status200_TheDecisionWasEvaluated(r) => {
            r.decision_evaluation_key.0.parse::<u64>().expect("key")
        }
        other => panic!("the observer's decision evaluation forwards and 200s, got {other:?}"),
    };
    let p = nanobpmn_engine_core::partition_of(decision_key);
    let voter = leader_view(&nodes[0], p).expect("leader");
    assert_ne!(
        voter,
        u64::from(OBSERVER),
        "committed on a voter's partition"
    );
    assert!(
        eventually(|| nodes.iter().any(|n| !n
            .store
            .decision_instances_by_evaluation_key(decision_key)
            .is_empty()))
        .await,
        "the forwarded evaluation is committed on a voter's partition"
    );

    // Unkeyed conditional evaluation through the observer's gateway.
    let body = models::ConditionalEvaluationInstruction {
        tenant_id: None,
        process_definition_key: None,
        variables: [(
            "amount".to_string(),
            nanobpm_gateway_rest::types::Object(serde_json::json!(1000)),
        )]
        .into_iter()
        .collect(),
    };
    let instance_key = match observer
        .evaluate_conditionals_impl(&body)
        .await
        .expect("evaluate returns a response")
    {
        CondResp::Status200_SuccessfullyEvaluatedRoot(r) => {
            assert_eq!(r.process_instances.len(), 1, "exactly one instance starts");
            r.process_instances[0]
                .process_instance_key
                .0
                .parse::<u64>()
                .expect("key")
        }
        other => panic!("the observer's conditional evaluation forwards and 200s, got {other:?}"),
    };
    let p = nanobpmn_engine_core::partition_of(instance_key);
    let leader = &nodes[leader_view(&nodes[0], p).expect("leader") as usize];
    assert!(
        !leader.led_partitions().is_empty() && leader.led_partitions().contains(&p),
        "a voter leads the instance's partition"
    );
    let handle = leader.engine_handle_for(p).expect("leader engine");
    let mut present = false;
    for _ in 0..250 {
        if handle
            .with(move |j| j.engine().instance(instance_key).is_some())
            .await
        {
            present = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        present,
        "the forwarded conditional start is committed on a voter's partition"
    );

    shutdown_cluster(&nodes, handles).await;
}

/// #3620 item 2: the leader's membership validation demotes exactly the
/// configured observers from a voter set, and never empties it.
#[test]
fn voters_without_observers_demotes_only_observers() {
    use crate::voters_without_observers as v;
    assert_eq!(v(&[0, 1, 2], &[], 0, &[3]), None);
    assert_eq!(v(&[0, 1, 3], &[], 0, &[3]), Some(vec![0, 1]));
    assert_eq!(v(&[], &[], 0, &[3]), None);
    // Sole voter is an observer, no eligible learner: never empty the set.
    assert_eq!(v(&[3], &[], 9, &[3]), None);
    assert_eq!(v(&[3], &[(4, 9)], 9, &[3, 4]), None);
    // Sole voter is an observer: transfer voting to a fully caught-up
    // non-observer learner (ties to the lowest id), never to an observer.
    assert_eq!(
        v(&[3], &[(1, 5), (2, 9), (4, 99)], 9, &[3, 4]),
        Some(vec![2])
    );
    assert_eq!(v(&[3], &[(2, 7), (1, 7)], 7, &[3]), Some(vec![1]));
    // #3620 review: a lagging or never-replicated learner (likely
    // unreachable) is not eligible; the group stays fenced instead.
    assert_eq!(v(&[3], &[(1, 5), (2, 8)], 9, &[3]), None);
    assert_eq!(v(&[3], &[(1, 0)], 0, &[3]), None);
}

#[test]
fn only_a_live_observer_leader_blocks_automatic_leadership_moves() {
    // #3590: the peer-side kernel of the manual-promotion guard. A dead
    // promoted observer falls back to leader-durable recovery; a voter
    // leader never blocks it.
    assert!(crate::live_promoted_observer_leads(true, true));
    assert!(!crate::live_promoted_observer_leads(true, false));
    assert!(!crate::live_promoted_observer_leads(false, true));
    assert!(!crate::live_promoted_observer_leads(false, false));
}

/// #3620 review: a configured observer never serves its led partitions, so a
/// stale sole-voter observer that cannot yet hand off voting is fenced from
/// proposing mutations (clock tick, activation). Red before the fix:
/// `led_partitions` had no observer gate.
#[test]
fn observer_never_serves_led_partitions() {
    // (is_observer, my_epoch, staged) -> may serve.
    // A voter always serves what it leads.
    assert!(crate::node_may_serve_led_partition(false, 0, false));
    assert!(crate::node_may_serve_led_partition(false, 7, true));
    // A stale voting observer membership (no register naming it) never does.
    assert!(!crate::node_may_serve_led_partition(true, 0, false));
    assert!(!crate::node_may_serve_led_partition(true, 0, true));
    // #3590: a STAGED manual promotion does not serve yet ...
    assert!(!crate::node_may_serve_led_partition(true, 7, true));
    // ... a PUBLISHED one does: it is the partition's sole voter.
    assert!(crate::node_may_serve_led_partition(true, 7, false));
    // The shared predicate the reconciliation loop also keys on.
    assert!(crate::published_manual_promotion(true, 7, false));
    assert!(!crate::published_manual_promotion(false, 7, false));
    assert!(!crate::published_manual_promotion(true, 0, false));
    assert!(!crate::published_manual_promotion(true, 7, true));
}

/// #3620 review: the observer reconciliation (whose first step demotes
/// observer voters) must also run on an observer, and in BOTH replication
/// modes, so a stale-voting observer that wins an election demotes itself.
/// Red before the fix: leader-durable mode was excluded, and its recovery
/// tick iterates `replica_partitions()` (empty on an observer), so an
/// observer leader was never validated. Leader-durable stays demote-only:
/// learner adds, promotion and reclaim remain the voting-only recovery tick's.
#[test]
fn observer_reconcile_runs_on_any_node_with_observers_in_both_modes() {
    use crate::{ObserverReconcile as A, ReplicationMode as M, observer_reconcile_action as act};
    assert_eq!(act(true, true, M::Quorum), Some(A::Full));
    assert_eq!(act(true, true, M::LeaderDurable), Some(A::DemoteOnly));
    assert_eq!(act(false, true, M::Quorum), None);
    assert_eq!(act(true, false, M::Quorum), None);
    assert_eq!(act(false, true, M::LeaderDurable), None);
    assert_eq!(act(true, false, M::LeaderDurable), None);
}

/// #3620 review: the reconciliation must scan partitions an OBSERVER leads.
/// Red before the fix: it iterated `replica_partitions()`, empty on an
/// observer, so a stale-voting observer leader never demoted itself.
#[test]
fn observer_learner_reconcile_scans_every_partition_an_observer_hosts() {
    let topo = |node_id: u32| {
        cluster::Topology::genesis(cluster::ClusterSettings {
            node_id,
            peers: (0..4)
                .map(|i| format!("http://localhost:{}", 9000 + i))
                .collect(),
            num_partitions: 3,
            replication_factor: 3,
            observers: vec![3],
        })
    };
    assert_eq!(
        crate::observer_learner_reconcile_partitions(&topo(3)),
        vec![0, 1, 2]
    );
    assert_eq!(
        crate::observer_learner_reconcile_partitions(&topo(0)),
        topo(0).replica_partitions()
    );
}

// ---------------------------------------------------------------------------
// #3719: former-voter demotion across a durable restart, and a partitioned
// stale observer that still believes it votes — in both replication modes,
// with the observer reconciliation running on its own production schedule.
// ---------------------------------------------------------------------------

/// The configured observer of the [`FormerVoterGroup`].
const FORMER_VOTER: u32 = 2;

/// Partition 0 hosted on three served nodes, each with a DURABLE Raft log
/// under its own directory, formed with voters `{0, 1, 2}` although node 2 is
/// a configured observer: the state of a former voter reconfigured as an
/// observer (#3620 item 2). Node 0 leads.
struct FormerVoterGroup {
    nodes: Vec<ServerImpl>,
    dirs: Vec<tempfile::TempDir>,
    handles: Vec<tokio::task::JoinHandle<()>>,
}

async fn host_durable_p0(
    node: &ServerImpl,
    dir: &std::path::Path,
) -> Arc<crate::raft::RaftPartition> {
    let part = Arc::new(
        crate::raft::RaftPartition::bootstrap_member(
            u64::from(node.engine.topology().node_id),
            0,
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            node.raft_transport(),
            Some(dir.to_path_buf()),
        )
        .await
        .expect("host a durable p0 member"),
    );
    node.raft_registry().insert(part.clone());
    part
}

async fn boot_former_voter_group(mode: ReplicationMode) -> FormerVoterGroup {
    let mut listeners = Vec::new();
    let mut ports = Vec::new();
    for i in 0..3u32 {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap_or_else(|_| panic!("bind node {i}"));
        ports.push(l.local_addr().expect("addr").port());
        listeners.push(l);
    }
    let peers: Vec<String> = ports
        .iter()
        .map(|p| crate::test_peer_url::peer_url(*p))
        .collect();
    let mut nodes: Vec<ServerImpl> = (0..3u32)
        .map(|node_id| {
            let topology = cluster::Topology::genesis(cluster::ClusterSettings {
                node_id,
                peers: peers.clone(),
                num_partitions: 4,
                replication_factor: 2,
                observers: vec![FORMER_VOTER],
            });
            let journals: Vec<Journal> = topology
                .local_partitions()
                .iter()
                .map(|p| Journal::in_memory_partition(*p))
                .collect();
            build_server_in_memory(journals, topology)
        })
        .collect();
    for node in &mut nodes {
        node.replication_mode = mode;
    }
    let mut handles = Vec::new();
    for server in &nodes {
        let listener = listeners.remove(0);
        let registry = falcon::Registry::new();
        falcon::spawn_dispatcher(server.clone(), registry.clone());
        let app = peer_facing_app(server.clone(), registry);
        handles.push(tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        }));
    }
    let dirs: Vec<tempfile::TempDir> = (0..3)
        .map(|_| tempfile::tempdir().expect("raft log dir"))
        .collect();
    let mut parts = Vec::new();
    for (node, dir) in nodes.iter().zip(&dirs) {
        parts.push(host_durable_p0(node, dir.path()).await);
    }
    let mut members = std::collections::BTreeMap::new();
    for (i, url) in peers.iter().enumerate() {
        members.insert(i as u64, openraft::BasicNode::new(url.clone()));
    }
    parts[0].initialize(members).await.expect("form group");
    assert!(
        eventually(|| leader_view(&nodes[0], 0) == Some(0)).await,
        "node 0 leads p0"
    );
    assert!(
        eventually(|| nodes.iter().all(|n| is_voter(n, 0, FORMER_VOTER))).await,
        "setup: every member holds the membership naming the observer a voter"
    );
    FormerVoterGroup {
        nodes,
        dirs,
        handles,
    }
}

fn p0_part(node: &ServerImpl) -> Arc<crate::raft::RaftPartition> {
    node.raft_registry().get(0).expect("node hosts p0")
}

fn is_voter(node: &ServerImpl, p: u64, n: u32) -> bool {
    node.raft_registry().get(p).is_some_and(|part| {
        let m = part
            .raft
            .metrics()
            .borrow_watched()
            .membership_config
            .clone();
        m.membership().voter_ids().any(|v| v == u64::from(n))
    })
}

fn is_learner(node: &ServerImpl, p: u64, n: u32) -> bool {
    node.raft_registry().get(p).is_some_and(|part| {
        let m = part
            .raft
            .metrics()
            .borrow_watched()
            .membership_config
            .clone();
        m.membership()
            .non_write_voter_ids()
            .any(|l| l == u64::from(n))
    })
}

fn voters_of(node: &ServerImpl, p: u64) -> Vec<u64> {
    node.raft_registry().get(p).map_or_else(Vec::new, |part| {
        part.raft
            .metrics()
            .borrow_watched()
            .membership_config
            .membership()
            .voter_ids()
            .collect()
    })
}

/// Starts the production observer reconciliation loop on every node, with
/// the action the production gate picks for `mode` (raft on, observers set),
/// on a short period so the test does not wait the full production interval.
fn spawn_scheduled_reconcile(
    nodes: &[ServerImpl],
    mode: ReplicationMode,
) -> Vec<tokio::task::JoinHandle<()>> {
    let action = crate::observer_reconcile_action(true, true, mode)
        .expect("the reconciliation runs with observers in both modes");
    nodes
        .iter()
        .map(|n| n.spawn_observer_reconcile_loop(action, std::time::Duration::from_millis(100)))
        .collect()
}

/// Waits until `node`'s own p0 member has applied `leader`'s last log entry.
async fn applies_leader_log(node: &ServerImpl, leader: &ServerImpl) {
    let idx = p0_part(leader)
        .raft
        .metrics()
        .borrow_watched()
        .last_log_index;
    p0_part(node)
        .raft
        .wait(Some(std::time::Duration::from_secs(30)))
        .applied_index_at_least(idx, "the member applies the leader's log")
        .await
        .unwrap_or_else(|e| panic!("p0 up to {idx:?}: {e}"));
}

async fn shutdown_former_voter_group(g: FormerVoterGroup, loops: Vec<tokio::task::JoinHandle<()>>) {
    for h in loops {
        h.abort();
    }
    for node in &g.nodes {
        if let Some(part) = node.raft_registry().get(0) {
            part.raft.shutdown().await.ok();
        }
    }
    for h in g.handles {
        h.abort();
    }
    drop(g.dirs);
}

/// (1) The scheduled reconciliation demotes a former voter; restarted from
/// its durable log it recovers the LEARNER membership (so the observer
/// startup guard admits it), rejoins and catches up, and is not counted in
/// quorum: with the other voter cut off, a write does not commit.
async fn demoted_former_voter_restarts_and_rejoins_as_learner(mode: ReplicationMode) {
    let g = boot_former_voter_group(mode).await;
    let nodes = &g.nodes;
    p0_part(&nodes[0])
        .propose(deploy_cmd("before-demotion"), 1_000)
        .await
        .expect("commit before demotion");
    let loops = spawn_scheduled_reconcile(nodes, mode);
    assert!(
        eventually(|| !is_voter(&nodes[0], 0, FORMER_VOTER)
            && is_learner(&nodes[0], 0, FORMER_VOTER)
            && !is_voter(&nodes[FORMER_VOTER as usize], 0, FORMER_VOTER))
        .await,
        "{mode:?}: the scheduled reconcile demotes the former voter to a learner, \
         and the demotion reaches it"
    );
    assert_eq!(voters_of(&nodes[0], 0), vec![0, 1]);
    applies_leader_log(&nodes[FORMER_VOTER as usize], &nodes[0]).await;

    // Restart the former voter from its durable log.
    let observer = &nodes[FORMER_VOTER as usize];
    p0_part(observer).raft.shutdown().await.expect("stop");
    let restarted = host_durable_p0(observer, g.dirs[FORMER_VOTER as usize].path()).await;
    // The same read the observer startup guard makes (#3719: not the
    // metrics, which can still be the empty initial snapshot here).
    let recovered = restarted
        .effective_voter_ids()
        .await
        .expect("read the recovered membership");
    assert_eq!(
        recovered,
        vec![0, 1],
        "{mode:?}: the durable log recovers the post-demotion membership"
    );
    assert_eq!(
        crate::observer_membership_guard(u64::from(FORMER_VOTER), 0, &restarted).await,
        Ok(()),
        "{mode:?}: the observer startup guard admits the restarted learner"
    );
    assert!(eventually(|| is_learner(observer, 0, FORMER_VOTER)).await);

    // It rejoins: new writes reach it, and it never votes or leads.
    p0_part(&nodes[0])
        .propose(deploy_cmd("after-restart"), 2_000)
        .await
        .expect("commit after the restart");
    applies_leader_log(observer, &nodes[0]).await;
    assert!(!is_voter(&nodes[0], 0, FORMER_VOTER));
    assert_ne!(leader_view(observer, 0), Some(u64::from(FORMER_VOTER)));

    // Not counted in quorum: leader + the learner alone cannot commit.
    nodes[0].peers.fail_node(1).await;
    nodes[1].peers.fail_node(0).await;
    let stalled = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        p0_part(&nodes[0]).propose(deploy_cmd("without-voter-1"), 3_000),
    )
    .await;
    assert!(
        !matches!(stalled, Ok(Ok(_))),
        "{mode:?}: a write commits without voter 1, so the learner counted in quorum"
    );
    assert_ne!(leader_view(observer, 0), Some(u64::from(FORMER_VOTER)));
    nodes[0].peers.heal_node(1).await;
    nodes[1].peers.heal_node(0).await;

    shutdown_former_voter_group(g, loops).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn demoted_former_voter_restarts_as_learner_in_quorum_mode() {
    demoted_former_voter_restarts_and_rejoins_as_learner(ReplicationMode::Quorum).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn demoted_former_voter_restarts_as_learner_in_leader_durable_mode() {
    demoted_former_voter_restarts_and_rejoins_as_learner(ReplicationMode::LeaderDurable).await;
}

/// The production observer startup guard refuses an UNDEMOTED former voter
/// restarted from its durable log. It runs immediately after
/// `bootstrap_member` returns, the window where `metrics()` can still be the
/// empty initial snapshot (#3719): a guard reading metrics would see no
/// voters and admit it.
async fn undemoted_former_voter_restart_is_refused(mode: ReplicationMode) {
    let g = boot_former_voter_group(mode).await;
    let observer = &g.nodes[FORMER_VOTER as usize];
    p0_part(observer).raft.shutdown().await.expect("stop");
    let restarted = host_durable_p0(observer, g.dirs[FORMER_VOTER as usize].path()).await;
    let verdict = crate::observer_membership_guard(u64::from(FORMER_VOTER), 0, &restarted).await;
    assert!(
        verdict.as_ref().is_err_and(|e| e.contains("VOTER")),
        "{mode:?}: the guard must refuse a recovered voting membership, got {verdict:?}"
    );
    shutdown_former_voter_group(g, Vec::new()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn undemoted_former_voter_restart_is_refused_in_quorum_mode() {
    undemoted_former_voter_restart_is_refused(ReplicationMode::Quorum).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn undemoted_former_voter_restart_is_refused_in_leader_durable_mode() {
    undemoted_former_voter_restart_is_refused(ReplicationMode::LeaderDurable).await;
}

/// (2) The former voter is partitioned off before the scheduled
/// reconciliation demotes it, so it keeps the stale voting membership. While
/// cut off it campaigns, but it never leads or wins an election; once healed
/// it learns the demotion and stays a learner.
async fn stale_observer_never_leads(mode: ReplicationMode) {
    let g = boot_former_voter_group(mode).await;
    let nodes = &g.nodes;
    let observer = &nodes[FORMER_VOTER as usize];
    for i in 0..2u32 {
        nodes[i as usize].peers.fail_node(FORMER_VOTER).await;
        observer.peers.fail_node(i).await;
    }
    let loops = spawn_scheduled_reconcile(nodes, mode);
    assert!(
        eventually(|| !is_voter(&nodes[0], 0, FORMER_VOTER)).await,
        "{mode:?}: the voters demote the cut-off observer"
    );
    assert_eq!(voters_of(&nodes[0], 0), vec![0, 1]);
    assert!(
        is_voter(observer, 0, FORMER_VOTER),
        "{mode:?}: setup: the cut-off observer still believes it votes"
    );
    p0_part(&nodes[0])
        .propose(deploy_cmd("while-stale"), 1_000)
        .await
        .expect("the voters commit without the stale observer");

    // Push it to campaign: it must not win, and no one follows it.
    for _ in 0..3 {
        p0_part(observer).raft.trigger().elect(false).await.ok();
        for _ in 0..50 {
            assert_ne!(
                leader_view(observer, 0),
                Some(u64::from(FORMER_VOTER)),
                "{mode:?}: the stale observer leads"
            );
            for voter in &nodes[..2] {
                assert_ne!(
                    leader_view(voter, 0),
                    Some(u64::from(FORMER_VOTER)),
                    "{mode:?}: a voter follows the stale observer"
                );
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    // Heal: its election attempts still fail (its log is behind), and it
    // learns the demotion from the leader.
    for i in 0..2u32 {
        nodes[i as usize].peers.heal_node(FORMER_VOTER).await;
        observer.peers.heal_node(i).await;
    }
    p0_part(observer).raft.trigger().elect(false).await.ok();
    let mut demoted = false;
    for _ in 0..1500 {
        for n in nodes {
            assert_ne!(
                leader_view(n, 0),
                Some(u64::from(FORMER_VOTER)),
                "{mode:?}: the healed stale observer wins an election"
            );
        }
        let leader = leader_view(&nodes[0], 0);
        if leader.is_some_and(|l| l < 2)
            && leader_view(observer, 0) == leader
            && !is_voter(observer, 0, FORMER_VOTER)
            && is_learner(observer, 0, FORMER_VOTER)
        {
            demoted = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        demoted,
        "{mode:?}: the healed observer follows a voter and learns its demotion"
    );
    let leader = &nodes[leader_view(&nodes[0], 0).expect("leader") as usize];
    applies_leader_log(observer, leader).await;
    assert!(!is_voter(leader, 0, FORMER_VOTER));

    shutdown_former_voter_group(g, loops).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stale_observer_never_leads_in_quorum_mode() {
    stale_observer_never_leads(ReplicationMode::Quorum).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stale_observer_never_leads_in_leader_durable_mode() {
    stale_observer_never_leads(ReplicationMode::LeaderDurable).await;
}

/// Proposes a create of `obs` on partition `p` through `part`, retrying until
/// the deployment has reached `p`'s log.
async fn create_obs_instance(part: &crate::raft::RaftPartition, p: u64) {
    for _ in 0..500 {
        let item = tokio::time::timeout(
            SETUP_WAIT,
            part.propose_result(
                Command::create_instance_full(
                    "obs",
                    std::collections::BTreeMap::new(),
                    Vec::new(),
                    None,
                ),
                now_millis(),
            ),
        )
        .await
        .expect("the create does not hang")
        .expect("the create commits");
        if item.error.is_none() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("create on p{p} never resolved the deployment");
}
/// #3590 / ADR 0072: 3 voters + 1 observer; every voter dies; the operator
/// promotes the observer, and every partition recovers up to the observer's
/// last applied entry and takes writes again. Promotion is refused while a
/// voter is reachable, and on a voter.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn manual_observer_promotion_recovers_every_partition_after_losing_all_voters() {
    use nano_server_runtime::observer_promotion::PromotionRefusal;
    let nodes = start_observer_cluster().await;
    let observer = &nodes[OBSERVER as usize];
    assert!(
        eventually(|| (0..3).all(|p| leader_view(&nodes[0], p).is_some())).await,
        "every partition elects a leader"
    );
    let proc = ProcessBuilder::new("obs")
        .start_event("s")
        .service_task("t", "obs-job")
        .end_event("e")
        .connect("s", "t")
        .connect("t", "e")
        .build()
        .expect("valid process");
    // #3590 review: a timer process, so the promoted lineage's timer serving
    // is exercised through the production clock tick.
    let timed = ProcessBuilder::new("obs-timed")
        .start_event("s")
        .timer_intermediate_catch_event("wait", 1)
        .end_event("e")
        .connect("s", "wait")
        .connect("wait", "e")
        .build()
        .expect("valid timer process");
    let mut names = std::collections::HashMap::new();
    names.insert("obs".to_string(), "obs.bpmn".to_string());
    names.insert("obs-timed".to_string(), "obs-timed.bpmn".to_string());
    nodes[leader_view(&nodes[0], 0).expect("p0 leader") as usize]
        .deploy_resources_locally(
            vec![proc, timed],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy through partition 0's leader");
    let mut applied_before = Vec::new();
    for p in 0..3u64 {
        let leader = &nodes[leader_view(&nodes[0], p).expect("leader") as usize];
        // In-process nodes run no observer reconcile loop: drive the
        // learner add instead of relying on bootstrap's best-effort one.
        assert!(
            await_observer_learner(leader, p).await,
            "the observer is a learner of p{p}"
        );
        let part = leader.raft_registry().get(p).expect("leader hosts p");
        create_obs_instance(&part, p).await;
        let idx = part.raft.metrics().borrow_watched().last_log_index;
        observer
            .raft_registry()
            .get(p)
            .expect("observer hosts p")
            .raft
            .wait(Some(std::time::Duration::from_secs(30)))
            .applied_index_at_least(idx, "the observer applies the leader's log")
            .await
            .unwrap_or_else(|e| panic!("observer p{p} up to {idx:?}: {e}"));
        applied_before.push(idx.unwrap_or(0));
    }

    // Refused on a voter, and while the voters are reachable.
    assert_eq!(
        nodes[0].promote_observer(1).await.err(),
        Some(crate::ObserverPromotionError::Refused(
            PromotionRefusal::NotAnObserver
        ))
    );
    assert!(matches!(
        observer.promote_observer(1).await.err(),
        Some(crate::ObserverPromotionError::Refused(
            PromotionRefusal::VoterReachable(_)
        ))
    ));
    // Never automatic: the observer still leads nothing.
    for p in 0..3u64 {
        assert_ne!(leader_view(&nodes[0], p), Some(u64::from(OBSERVER)));
    }

    // Kill every voter.
    for i in 0..3u32 {
        observer.peers.fail_node(i).await;
        for j in 0..3u32 {
            if i != j {
                nodes[j as usize].peers.fail_node(i).await;
            }
        }
        nodes[i as usize].peers.fail_node(OBSERVER).await;
        for p in 0..3u64 {
            if let Some(part) = nodes[i as usize].raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }

    // #3590 review: a generation whose epoch does not supersede a register
    // this observer already saw is refused before any lineage changes, and
    // the refusal names the minimum generation to choose.
    let seen = 5 * crate::fence::RECOVERY_EPOCH_STRIDE;
    observer
        .promotion_epoch
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(1, (seen, 1));
    assert_eq!(
        observer.promote_observer(5).await.err(),
        Some(crate::ObserverPromotionError::Generation(
            crate::fence::RecoveryGenerationError::NotAbove {
                seen_epoch: seen,
                min: 6
            }
        ))
    );
    for p in 0..3u64 {
        assert!(
            !observer.i_lead_raft(p),
            "a refused generation changes nothing"
        );
    }
    observer
        .promotion_epoch
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(&1);

    // #3590 review: a local promotion whose reservation a newer lineage
    // superseded before it took the installation lock leaves the installed
    // member alone and reports failure, never an obsolete lineage.
    let installed = observer.raft_registry().get(1).expect("observer hosts p1");
    observer
        .promotion_epoch
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(1, (seen, 1));
    assert!(
        observer
            .promote_partition_local(1, crate::fence::RECOVERY_EPOCH_STRIDE, true)
            .await
            .is_none(),
        "a superseded reservation is refused under the installation lock"
    );
    assert!(
        Arc::ptr_eq(
            &installed,
            &observer.raft_registry().get(1).expect("observer hosts p1")
        ),
        "the newer lineage's member is preserved"
    );
    observer
        .promotion_epoch
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(&1);

    // All-or-nothing: a failure on the last partition rolls back the ones
    // already promoted, so none is left promoted and writable.
    *observer
        .rebuild_depth_probe
        .fail_observer_promotion_at
        .lock()
        .expect("probe lock") = Some(2);
    assert_eq!(
        observer.promote_observer(1).await.err(),
        Some(crate::ObserverPromotionError::Failed {
            partition: 2,
            rolled_back: vec![0, 1, 2],
        })
    );
    // #3590 review: the partitions promoted before the failure were held
    // (no proposal, no background serving) while staged.
    assert_eq!(
        *observer
            .rebuild_depth_probe
            .staged_held_at_failure
            .lock()
            .expect("probe lock"),
        vec![true, true],
        "a staged lineage accepts no write before every partition is published"
    );
    for p in 0..3u64 {
        assert!(
            !observer.i_lead_raft(p),
            "p{p} is not left promoted after a failed promotion"
        );
    }
    *observer
        .rebuild_depth_probe
        .fail_observer_promotion_at
        .lock()
        .expect("probe lock") = None;

    // A replica rebuilt EMPTY (its engine died or was fenced, so the rollback
    // or the liveness supervisor reconstructed a fresh replica) is never
    // promoted: a retry would otherwise lead an empty partition and lose its
    // applied data. The rebuild marks it; the preflight refuses it until a
    // leader reseeds it.
    observer
        .unseeded_replicas
        .lock()
        .expect("unseeded lock")
        .insert(1, None);
    assert_eq!(
        observer.promote_observer(1).await.err(),
        Some(crate::ObserverPromotionError::Refused(
            PromotionRefusal::PartitionUnseeded(1)
        ))
    );
    for p in 0..3u64 {
        assert!(
            !observer.i_lead_raft(p),
            "a refused promotion changes nothing"
        );
    }
    observer
        .unseeded_replicas
        .lock()
        .expect("unseeded lock")
        .remove(&1);

    // A request overlapping one in flight is refused, never interleaved.
    {
        let _in_flight = observer.observer_promotion.lock().await;
        assert_eq!(
            observer.promote_observer(1).await.err(),
            Some(crate::ObserverPromotionError::InProgress)
        );
    }

    // The retry promotes every partition, even when the HTTP request is
    // cancelled right away: the promotion runs in its own task.
    let _cancelled = tokio::time::timeout(
        std::time::Duration::from_millis(1),
        crate::promote_observer_handler(observer.clone(), Some("1")),
    )
    .await;
    // #4491: wait for the in-flight promotion itself (its node-wide guard),
    // never a wall-clock deadline, which a loaded host overran. At most one
    // promotion (the cancelled request's) can hold the guard here.
    let report = loop {
        match observer.promote_observer(1).await {
            Err(crate::ObserverPromotionError::InProgress) => {
                drop(observer.observer_promotion.lock().await);
            }
            other => break other.expect("promotion allowed once every voter is lost"),
        }
    };
    // A repeated request returns the completed promotion, rebuilding nothing.
    let again = observer.promote_observer(1).await.expect("idempotent");
    assert_eq!(
        again
            .iter()
            .map(|r| (r.partition, r.epoch))
            .collect::<Vec<_>>(),
        report
            .iter()
            .map(|r| (r.partition, r.epoch))
            .collect::<Vec<_>>()
    );
    assert_eq!(report.len(), 3);
    for (p, r) in report.iter().enumerate() {
        assert_eq!(r.partition, p as u64);
        assert!(r.promoted, "the observer leads p{p}: {r:?}");
        // A recovery epoch supersedes promotions a stale observer missed.
        assert!(r.epoch >= crate::fence::RECOVERY_EPOCH_STRIDE, "{r:?}");
        assert_eq!(leader_view(observer, p as u64), Some(u64::from(OBSERVER)));
        let m = observer
            .raft_registry()
            .get(p as u64)
            .expect("promoted group")
            .raft
            .metrics()
            .borrow_watched()
            .membership_config
            .clone();
        assert_eq!(
            m.membership().voter_ids().collect::<Vec<_>>(),
            vec![u64::from(OBSERVER)],
            "the observer is the sole voter of p{p}"
        );
        // Recovered up to the observer's last applied entry.
        assert_eq!(obs_jobs(observer, p as u64).await, 1, "p{p} state kept");
        // A rolled-back partition is a fresh receiver, so the retry no
        // longer knows the lost lineage's applied index; the state is kept.
        assert!(
            r.applied_index.is_none_or(|i| i >= applied_before[p]),
            "p{p} recovered up to the observer's applied entry: {r:?}"
        );
    }

    // The promoted lineage takes writes.
    for p in 0..3u64 {
        let part = observer.raft_registry().get(p).expect("promoted group");
        create_obs_instance(&part, p).await;
        assert_eq!(obs_jobs(observer, p).await, 2, "p{p} takes writes");
    }

    // A different generation is refused while the promotion is live.
    assert_eq!(
        observer.promote_observer(2).await.err(),
        Some(crate::ObserverPromotionError::AlreadyPromoted { generation: 1 })
    );

    // #3590 review: a promoted lineage's core that shuts down is NOT rebuilt
    // as an uninitialized receiver (it would sit leaderless while reporting
    // recovered), and the stale report is no longer returned as success.
    observer
        .raft_registry()
        .get(0)
        .expect("promoted group")
        .raft
        .shutdown()
        .await
        .ok();
    let recovered = observer.recover_shutdown_partitions_once().await;
    assert!(
        !recovered.contains(&0),
        "a promoted lineage is never demoted to a receiver: {recovered:?}"
    );
    assert!(
        observer
            .raft_registry()
            .get(0)
            .is_some_and(|p| p.is_shutdown()),
        "the dead core is left for the operator"
    );
    assert_eq!(
        observer.promote_observer(1).await.err(),
        Some(crate::ObserverPromotionError::Generation(
            crate::fence::RecoveryGenerationError::NotAbove {
                seen_epoch: crate::fence::RECOVERY_EPOCH_STRIDE,
                min: 2
            }
        )),
        "the stale report is not returned as success"
    );
    let repaired = observer
        .promote_observer(2)
        .await
        .expect("re-promotion at a higher generation repairs the lineage");
    assert!(repaired.iter().all(|r| r.promoted), "{repaired:?}");
    for p in 0..3u64 {
        assert!(observer.i_lead_raft(p), "the observer leads p{p} again");
        assert_eq!(obs_jobs(observer, p).await, 2, "p{p} state kept");
    }

    // #3590 review: the PUBLISHED promotion is served through the normal
    // server paths. Red before the fix: the observer serving fence emptied
    // `led_partitions`, so a create was forwarded to a dead voter, activation
    // returned nothing and the clock tick fired no timer.
    let mut created = 0;
    for _ in 0..3 {
        observer
            .create_via_raft(Some("obs".into()), None, std::collections::BTreeMap::new())
            .await
            .expect("a create is served by the promoted observer");
        created += 1;
    }
    let mut total = 0;
    for p in 0..3u64 {
        total += obs_jobs(observer, p).await;
    }
    assert_eq!(
        total,
        6 + created,
        "every create landed on a promoted lineage"
    );
    let activated = observer
        .try_activate("obs-job", "w", 100, 60_000, None, false)
        .await;
    assert!(
        !activated.is_empty(),
        "job activation is served by the promoted observer"
    );
    observer
        .create_via_raft(
            Some("obs-timed".into()),
            None,
            std::collections::BTreeMap::new(),
        )
        .await
        .expect("a timer create is served by the promoted observer");
    let outcomes = observer
        .clock_tick(crate::TickPath::Raft, now_millis() + 60_000, true)
        .await;
    assert!(
        outcomes.iter().any(|(produced, _)| *produced),
        "the clock tick fires the promoted lineage's timer: {outcomes:?}"
    );

    // #3590 review: with the production reconciliation loop running, a
    // returning voter rejoins as a learner and is NOT handed voting back:
    // that hand-back stays an operator action. Red before the fix: the loop
    // demoted the promoted observer to the caught-up learner.
    let loops = spawn_scheduled_reconcile(std::slice::from_ref(observer), ReplicationMode::Quorum);
    nodes[0].peers.heal_node(OBSERVER).await;
    observer.peers.heal_node(0).await;
    let learner_of = |p: u64| {
        observer.raft_registry().get(p).is_some_and(|part| {
            part.raft
                .metrics()
                .borrow_watched()
                .membership_config
                .membership()
                .non_write_voter_ids()
                .any(|n| n == 0)
        })
    };
    assert!(
        eventually(|| (0..3).all(learner_of)).await,
        "the returning voter rejoins every promoted lineage as a learner"
    );
    for p in 0..3u64 {
        let idx = observer
            .raft_registry()
            .get(p)
            .expect("promoted group")
            .raft
            .metrics()
            .borrow_watched()
            .last_log_index;
        nodes[0]
            .raft_registry()
            .get(p)
            .expect("the returning voter hosts p")
            .raft
            .wait(Some(std::time::Duration::from_secs(30)))
            .applied_index_at_least(idx, "the returning voter catches up")
            .await
            .unwrap_or_else(|e| panic!("returning voter p{p} up to {idx:?}: {e}"));
    }
    // Several reconcile periods with an eligible caught-up learner.
    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
    for p in 0..3u64 {
        assert_eq!(
            voters_of(observer, p),
            vec![u64::from(OBSERVER)],
            "the promoted observer stays the sole voter of p{p}"
        );
        assert!(observer.i_lead_raft(p), "the observer still leads p{p}");
    }

    // #3590 review (r5019881064): the returning owner's leader-durable
    // recovery supervisor must not take a partition back from the live
    // promoted observer, neither by reclaim (self-promote at the adopted
    // epoch + 1) nor by hand-off. Red before the guard: node 0 owns p0 and
    // treated "a peer leads a partition I own" as not live, so it reclaimed.
    let mut state = RecoveryState::default();
    for _ in 0..20 {
        nodes[0].leader_durable_recovery_tick(1, &mut state).await;
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    // The acceptance side refuses an automatic hand-off request too, so an
    // older or unaware node cannot take the partition either.
    for p in 0..3u64 {
        observer
            .handle_handoff_request(p, 0, "localhost:1".to_string())
            .await;
    }
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    for p in 0..3u64 {
        assert_eq!(
            voters_of(observer, p),
            vec![u64::from(OBSERVER)],
            "no automatic path takes p{p} back from the promoted observer"
        );
        assert!(observer.i_lead_raft(p), "the observer still leads p{p}");
        assert!(
            !nodes[0].i_lead_raft(p),
            "the returning owner does not reclaim p{p}"
        );
    }

    // #4104: the operator hand-back is the one path that bypasses the guard.
    // While the guard still refuses every automatic path above, the command
    // hands each promoted partition's vote to the caught-up returning voter.
    assert_eq!(
        nodes[0].hand_back_observer_promotion().await.err(),
        Some(crate::observer_hand_back::ObserverHandBackError::NotPromoted),
        "a node that is not the promoted observer refuses the hand-back"
    );
    // A vote never moves from disk to memory (#4673), nor to a voter that does
    // not say where its log is: the whole hand-back is refused, nothing changes.
    use crate::observer_hand_back::ObserverHandBackError;
    let disk = tempfile::tempdir().expect("tempdir");
    set_promotion_root(observer, disk.path());
    assert_hand_back_refused(observer, ObserverHandBackError::VolatileVoter { node: 0 }).await;
    *observer
        .rebuild_depth_probe
        .promotion_data_root
        .lock()
        .expect("probe lock") = None;
    let authoritative = &nodes[0].lineage_discovery_authoritative;
    authoritative.store(false, std::sync::atomic::Ordering::Release);
    assert_hand_back_refused(observer, ObserverHandBackError::StorageUnknown { node: 0 }).await;
    authoritative.store(true, std::sync::atomic::Ordering::Release);
    let handed = observer
        .hand_back_observer_promotion()
        .await
        .expect("the operator hand-back succeeds");
    assert_eq!(
        handed.iter().map(|h| h.partition).collect::<Vec<_>>(),
        vec![0, 1, 2],
        "every promoted partition is handed back: {handed:?}"
    );
    for h in &handed {
        assert_eq!(
            h.voters,
            vec![0],
            "p{} goes to the returning voter",
            h.partition
        );
    }
    for p in 0..3u64 {
        assert!(
            eventually(|| voters_of(observer, p) == vec![0] && nodes[0].i_lead_raft(p)).await,
            "the returning voter holds and leads p{p} after the hand-back"
        );
        assert!(
            !observer.i_lead_raft(p),
            "the observer no longer leads p{p}"
        );
    }
    // The guard no longer applies once handed back, and the state survived.
    for p in 0..3u64 {
        assert!(
            !observer.partition_led_by_live_promoted_observer(p).await,
            "p{p} is no longer led by a promoted observer"
        );
    }
    assert_eq!(
        observer.hand_back_observer_promotion().await.err(),
        Some(crate::observer_hand_back::ObserverHandBackError::NotPromoted),
        "a repeated hand-back finds nothing left to hand back"
    );
    for h in loops {
        h.abort();
    }

    for node in &nodes {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

/// #3590: with TWO observers, once observer A is promoted and observer B
/// follows A's lineage, A is the sole voter even though it is no configured
/// voter. While the original voters stay down, promoting B must be refused
/// (A is reachable): it would replace a healthy lineage and discard writes B
/// has not applied.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_observer_is_not_promoted_over_a_reachable_promoted_observer() {
    use nano_server_runtime::observer_promotion::PromotionRefusal;
    let nodes = start_cluster_with_observers(&[3, 4]).await;
    assert!(
        eventually(|| (0..3).all(|p| leader_view(&nodes[0], p).is_some())).await,
        "every partition elects a leader"
    );
    // Kill every voter; the two observers keep talking to each other.
    for i in 0..3u32 {
        for (j, node) in nodes.iter().enumerate() {
            if j as u32 != i {
                node.peers.fail_node(i).await;
            }
        }
        for o in [3u32, 4] {
            nodes[i as usize].peers.fail_node(o).await;
        }
        for p in 0..3u64 {
            if let Some(part) = nodes[i as usize].raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
    let (a, b) = (&nodes[3], &nodes[4]);
    let report = a
        .promote_observer(1)
        .await
        .expect("observer A is promoted once every voter is lost");
    assert!(report.iter().all(|r| r.promoted), "{report:?}");
    // B learns A's promotion of every partition.
    assert!(
        eventually(|| {
            let map = b.promotion_epoch.lock().unwrap_or_else(|e| e.into_inner());
            (0..3u64).all(|p| map.get(&p).is_some_and(|&(_, l)| l == 3))
        })
        .await,
        "observer B adopts A's lineage"
    );
    assert_eq!(
        b.promote_observer(2).await.err(),
        Some(crate::ObserverPromotionError::Refused(
            PromotionRefusal::VoterReachable(3)
        )),
        "B must not replace A's reachable lineage"
    );
    for p in 0..3u64 {
        assert!(a.i_lead_raft(p), "A still leads p{p}");
        assert!(!b.i_lead_raft(p), "B leads nothing");
    }

    // #3590 review: a lineage a promotion only STAGED (promoted locally, not
    // yet published) is never advertised to a soliciting peer, so a later
    // partition's failure can roll it back without any peer holding it.
    {
        let staged = crate::StagedObserverLineages::new(a.staged_observer_lineages.clone());
        assert!(staged.stage_unless_handing_off(&a.handoff_gated, 0));
        {
            let mut map = b.promotion_epoch.lock().unwrap_or_else(|e| e.into_inner());
            map.remove(&0);
            map.remove(&1);
        }
        a.answer_promotion_solicit(4).await;
        assert!(
            eventually(|| b
                .promotion_epoch
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&1)
                .is_some_and(|&(_, l)| l == 3))
            .await,
            "a published lineage is advertised"
        );
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert_eq!(
            b.promotion_epoch
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&0),
            None,
            "a staged lineage is not advertised"
        );
    }
    // Published (the guard dropped): advertised again.
    a.answer_promotion_solicit(4).await;
    assert!(
        eventually(|| b
            .promotion_epoch
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&0)
            .is_some_and(|&(_, l)| l == 3))
        .await,
        "the lineage is advertised once published"
    );
    for node in &nodes {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

/// #3782: a second observer that MISSED an earlier observer's promotion
/// (cut off from it while it promoted) still lists only the original voters.
/// Reconnected before it adopted the promoted lineage, it must discover that
/// lineage from the promoted observer and refuse, never replace it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_observer_that_missed_a_promotion_discovers_it_before_promoting() {
    use nano_server_runtime::observer_promotion::PromotionRefusal;
    let nodes = start_cluster_with_observers(&[3, 4]).await;
    let (a, b) = (&nodes[3], &nodes[4]);
    observer_a_promotes_while_b_is_cut_off(&nodes).await;
    forget_a_promotion_on_b(b).await;
    b.peers.heal_node(3).await;
    // While A's boot lineage recovery is not authoritative (bootstrap paused
    // before restoring its marker), it must not report an empty list: B
    // refuses as inconclusive instead of dropping A from its witnesses.
    a.lineage_discovery_authoritative
        .store(false, std::sync::atomic::Ordering::Release);
    assert_eq!(a.promotion_lineages_report().0, 503);
    assert_eq!(
        b.promote_observer(2).await.err(),
        Some(crate::ObserverPromotionError::Refused(
            PromotionRefusal::LineageDiscoveryInconclusive(3)
        )),
        "B never trusts A's pre-recovery lineage report"
    );
    a.lineage_discovery_authoritative
        .store(true, std::sync::atomic::Ordering::Release);
    assert_eq!(
        b.promote_observer(2).await.err(),
        Some(crate::ObserverPromotionError::Refused(
            PromotionRefusal::VoterReachable(3)
        )),
        "B discovers A's lineage from A and refuses to replace it"
    );
    assert_b_knows_a_only_by_discovery(b);
    for p in 0..3u64 {
        assert!(a.i_lead_raft(p), "A still leads p{p}");
        assert!(!b.i_lead_raft(p), "B leads nothing");
    }
    for node in &nodes {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

/// Observers A (node 3) and B (node 4) on a cluster from
/// [`start_cluster_with_observers`]`(&[3, 4])`: cuts A and B apart, kills
/// every voter, and promotes A. B misses the promotion; A stays unable to
/// reach B, so it never announces its lineage to it.
async fn observer_a_promotes_while_b_is_cut_off(nodes: &[ServerImpl]) {
    assert!(
        eventually(|| (0..3).all(|p| leader_view(&nodes[0], p).is_some())).await,
        "every partition elects a leader"
    );
    let (a, b) = (&nodes[3], &nodes[4]);
    a.peers.fail_node(4).await;
    b.peers.fail_node(3).await;
    for i in 0..3u32 {
        for (j, node) in nodes.iter().enumerate() {
            if j as u32 != i {
                node.peers.fail_node(i).await;
            }
        }
        for o in [3u32, 4] {
            nodes[i as usize].peers.fail_node(o).await;
        }
        for p in 0..3u64 {
            if let Some(part) = nodes[i as usize].raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
    let report = a
        .promote_observer(1)
        .await
        .expect("observer A is promoted once every voter is lost");
    assert!(report.iter().all(|r| r.promoted), "{report:?}");
}

/// B has not adopted A's lineage: it knows only the original voters, so
/// only discovery from A can tell it about A's promotion.
async fn forget_a_promotion_on_b(b: &ServerImpl) {
    let mut map = b.promotion_epoch.lock().unwrap_or_else(|e| e.into_inner());
    for p in 0..3u64 {
        map.remove(&p);
    }
}

/// B's own state does not name A as an incumbent, so a refusal naming A can
/// only have come from asking A. Checked after the refusal: an announcement
/// from A that reached B at any point before it would still show here.
fn assert_b_knows_a_only_by_discovery(b: &ServerImpl) {
    let known = b.current_lineage_incumbents(3);
    assert!(
        !known.contains(&3),
        "B learned A's lineage without discovery: {known:?}"
    );
}

async fn shutdown_partitions(nodes: &[&ServerImpl]) {
    for node in nodes {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

/// Stops node `i`'s process on a cluster whose nodes are all cut off from each
/// other, and checks that nothing of it survives to act on its successor: it
/// serves nothing, no peer socket is open, and nothing holds `root` (#4677).
async fn stop_isolated_process(cluster: &mut ServedCluster, i: usize, root: &std::path::Path) {
    cluster.handles[i].abort();
    let _ = (&mut cluster.handles[i]).await;

    // Every link was cut, but a dial then under way may have cached its link
    // since: cut again until no node has an accepted socket left. A socket
    // is dialled by one node and accepted by another, so that covers both ends.
    let mut open = Vec::new();
    for _ in 0..500 {
        for (from, node) in cluster.nodes.iter().enumerate() {
            for to in (0..cluster.nodes.len()).filter(|to| *to != from) {
                node.peers.fail_node(to as u32).await;
            }
        }
        open = cluster.accepted.iter().map(AcceptedSockets::open).collect();
        if open.iter().all(|n| *n == 0) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(
        open.iter().all(|n| *n == 0),
        "peer sockets outlive the stopped process (open per node): {open:?}"
    );

    let node = &cluster.nodes[i];
    {
        // Under the rebuild locks, so no rebuild is writing to `root` now, and
        // a later one finds neither a member nor a data root to reopen.
        let mut rebuilds = Vec::new();
        for p in 0..3u64 {
            rebuilds.push(node.partition_rebuild_lock(p).lock_owned().await);
        }
        crash_members(node).await;
        for p in 0..3u64 {
            node.raft_registry().remove_for_test(p);
        }
        *node
            .rebuild_depth_probe
            .promotion_data_root
            .lock()
            .expect("probe lock") = None;
    }
    assert!(
        node.raft_registry().is_empty(),
        "the old node hosts nothing"
    );
    assert_eq!(node.observer_promotion_root(), None);
    assert_no_open_files(&root.canonicalize().expect("promotion root"));
}

/// #4677: a socket counts as open from its accept until its last owner is gone,
/// not only while `falcon::Registry` lists its connection: before the upgrade,
/// and while a detached writer outlives the connection's handler.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_accepted_socket_is_open_until_its_last_task_lets_go() {
    use futures_util::StreamExt;

    let bind = || tokio::net::TcpListener::bind("127.0.0.1:0");

    // Accepted, but never upgraded: no Falcon connection is registered.
    let listener = bind().await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let (serving, accepted) = serve_peer_facing(&ServerImpl::default(), listener);
    let client = tokio::net::TcpStream::connect(addr).await.expect("connect");
    assert!(eventually(|| accepted.open() == 1).await, "accepted");
    drop(client);
    assert!(eventually(|| accepted.open() == 0).await, "closed");
    serving.abort();

    // Upgraded, and its handler gone, but a detached task holds the write half.
    let (hand_over, mut halves) = tokio::sync::mpsc::unbounded_channel();
    let app = axum::Router::new().route(
        "/",
        axum::routing::get(move |ws: axum::extract::ws::WebSocketUpgrade| async move {
            ws.on_upgrade(move |socket| async move {
                let (write_half, _read_half) = socket.split();
                hand_over.send(write_half).expect("the test is listening");
            })
        }),
    );
    let listener = bind().await.expect("bind");
    let url = format!("ws://{}/", listener.local_addr().expect("addr"));
    let (serving, accepted) = serve_tracked(app, listener);
    let (client, _) = tokio_tungstenite::connect_async(url)
        .await
        .expect("upgrade");
    let write_half = halves.recv().await.expect("the write half");
    drop(client);
    serving.abort();
    let _ = serving.await;
    // The handler and the HTTP connection task have ended by then.
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert_eq!(accepted.open(), 1, "the writer still owns the socket");
    drop(write_half);
    assert!(eventually(|| accepted.open() == 0).await, "closed");
}

/// #4443: a REAL restart of the promoted observer A, not a toggled flag. The
/// restarted process serves the cluster channel before its bootstrap has
/// recovered the durable promoted lineage: B's promotion must refuse as
/// inconclusive then, and must find A's recovered lineage (and refuse to
/// replace it) once A has booted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarting_observer_is_inconclusive_until_its_durable_lineage_recovers() {
    use nano_server_runtime::observer_promotion::PromotionRefusal;
    let mut cluster = start_served_cluster_with_observers(&[3, 4]).await;
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(&cluster.nodes[3], root.path());
    observer_a_promotes_while_b_is_cut_off(&cluster.nodes).await;
    assert!(
        crate::promoted_lineage::read_marker(root.path())
            .expect("readable marker")
            .is_some(),
        "A's promotion is durable"
    );

    // Stop A's process. `listeners` keeps A's port bound until the restarted
    // process serves it.
    stop_isolated_process(&mut cluster, 3, root.path()).await;
    let ServedCluster {
        nodes,
        listeners,
        mut handles,
        ..
    } = cluster;
    let (a, b) = (&nodes[3], &nodes[4]);
    // Restart it over the same data root and address, serving the cluster
    // channel before its bootstrap runs (as a booting process does).
    // Built in Raft mode, as production observers are: its lineage state then
    // starts out non-authoritative.
    let restarted = crate::build_in_raft_mode(|| {
        build_server_in_memory(Vec::new(), a.engine.topology().clone())
    });
    set_promotion_root(&restarted, root.path());
    // The voters are dead, and A still cannot dial B, so it never announces
    // its resumed lineage to it; B can dial A.
    for i in [0u32, 1, 2, 4] {
        restarted.peers.fail_node(i).await;
    }
    (handles[3], _) = serve_peer_facing(&restarted, same_socket(&listeners[3]));

    forget_a_promotion_on_b(b).await;
    b.peers.heal_node(3).await;
    // The boot-readiness gate answers B, not the separate check for
    // partitions that are not hosted yet.
    let reply = b
        .peers
        .link(3)
        .await
        .expect("B dials the restarted A")
        .promotion_lineages()
        .await
        .expect("A answers the lineage request");
    assert_eq!(reply.status, 503);
    assert_eq!(
        reply.body,
        Some(serde_json::json!({ "detail": "lineage recovery in progress" }))
    );
    assert_eq!(
        b.promote_observer(2).await.err(),
        Some(crate::ObserverPromotionError::Refused(
            PromotionRefusal::LineageDiscoveryInconclusive(3)
        )),
        "B never trusts a restarting A before its lineage recovery"
    );
    for p in 0..3u64 {
        assert!(!b.i_lead_raft(p), "B leads nothing");
    }

    boot_restarted(&restarted).await;
    for p in 0..3u64 {
        assert!(
            eventually(|| leader_view(&restarted, p) == Some(u64::from(3u32))).await,
            "the restarted A leads p{p} again"
        );
    }
    assert_eq!(restarted.promotion_lineages_report().0, 200);
    forget_a_promotion_on_b(b).await;
    assert_eq!(
        b.promote_observer(2).await.err(),
        Some(crate::ObserverPromotionError::Refused(
            PromotionRefusal::VoterReachable(3)
        )),
        "B discovers the restarted A's recovered lineage and refuses"
    );
    assert_b_knows_a_only_by_discovery(b);
    for p in 0..3u64 {
        assert!(restarted.i_lead_raft(p), "A still leads p{p}");
        assert!(!b.i_lead_raft(p), "B leads nothing");
    }
    let mut all: Vec<&ServerImpl> = nodes.iter().collect();
    all.push(&restarted);
    shutdown_partitions(&all).await;
    for h in handles {
        h.abort();
    }
}

/// The peer on `port` answers `promotionLineages` on the wire exactly as the
/// real decode-failure path answers a frame type nobody knows: an uncorrelated
/// (`corr: 0`) `malformed frame` 400. B's refusal alone cannot show this, as
/// discovery treats a dropped request and any non-200 reply alike.
async fn assert_answers_lineages_like_an_unknown_frame(port: u16) {
    use futures_util::SinkExt;
    let (mut ws, _) = tokio_tungstenite::connect_async(versioned_cluster_request(&format!(
        "ws://127.0.0.1:{port}/cluster"
    )))
    .await
    .expect("dial the peer's cluster channel");
    for frame_type in ["frameTypeNobodyKnows", "promotionLineages"] {
        let frame = serde_json::json!({ "type": frame_type, "corr": 7 });
        ws.send(tokio_tungstenite::tungstenite::Message::Text(
            frame.to_string().into(),
        ))
        .await
        .expect("send frame");
        let reply = next_command_result(&mut ws).await;
        assert_eq!(reply["corr"], 0, "{frame_type}: {reply}");
        assert_eq!(reply["status"], 400, "{frame_type}: {reply}");
        let expected = format!("malformed frame: unknown variant `{frame_type}`");
        assert!(
            reply["body"]
                .as_str()
                .is_some_and(|b| b.starts_with(&expected)),
            "{frame_type}: {reply}"
        );
    }
}

/// #4443: a peer observer running a binary that predates the
/// `PromotionLineages` frame answers the dial but cannot report its lineage.
/// B must refuse as inconclusive, never read the missing report as "no
/// incumbents" and promote beside A's lineage.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_without_promotion_lineages_makes_discovery_inconclusive() {
    use nano_server_runtime::observer_promotion::PromotionRefusal;
    let ServedCluster {
        nodes, listeners, ..
    } = start_served_cluster_with_observers(&[3, 4]).await;
    let (a, b) = (&nodes[3], &nodes[4]);
    observer_a_promotes_while_b_is_cut_off(&nodes).await;
    a.rebuild_depth_probe
        .pre_promotion_lineages_peer
        .store(true, std::sync::atomic::Ordering::Release);
    assert_answers_lineages_like_an_unknown_frame(
        listeners[3].local_addr().expect("A's address").port(),
    )
    .await;
    forget_a_promotion_on_b(b).await;
    b.peers.heal_node(3).await;
    assert_eq!(
        b.promote_observer(2).await.err(),
        Some(crate::ObserverPromotionError::Refused(
            PromotionRefusal::LineageDiscoveryInconclusive(3)
        )),
        "a peer that cannot report its lineage is inconclusive"
    );
    for p in 0..3u64 {
        assert!(a.i_lead_raft(p), "A still leads p{p}");
        assert!(!b.i_lead_raft(p), "B leads nothing");
    }
    // Control: the same peer, upgraded, reports and B refuses on it.
    a.rebuild_depth_probe
        .pre_promotion_lineages_peer
        .store(false, std::sync::atomic::Ordering::Release);
    b.peers.drop_link(3).await;
    assert_eq!(
        b.promote_observer(2).await.err(),
        Some(crate::ObserverPromotionError::Refused(
            PromotionRefusal::VoterReachable(3)
        )),
    );
    assert_b_knows_a_only_by_discovery(b);
    let all: Vec<&ServerImpl> = nodes.iter().collect();
    shutdown_partitions(&all).await;
}

#[test]
fn cluster_admin_cli_parses_promote_observer() {
    let args = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    let path = "/debug/cluster/promote-observer";
    assert_eq!(
        crate::parse_cluster_admin_args(&args(&[]), "8080"),
        Ok(None)
    );
    assert_eq!(
        crate::parse_cluster_admin_args(
            &args(&["cluster", "promote-observer", "--generation", "3"]),
            "9"
        ),
        Ok(Some(format!("http://127.0.0.1:9{path}?generation=3")))
    );
    assert_eq!(
        crate::parse_cluster_admin_args(
            &args(&[
                "cluster",
                "promote-observer",
                "--url",
                "https://dr.example.com/",
                "--generation",
                "1",
            ]),
            "9"
        ),
        Ok(Some(format!("https://dr.example.com{path}?generation=1")))
    );
    assert!(crate::parse_cluster_admin_args(&args(&["cluster", "nope"]), "9").is_err());
    assert!(
        crate::parse_cluster_admin_args(
            &args(&["cluster", "promote-observer", "--generation", "1", "--url"]),
            "9"
        )
        .is_err()
    );
}

/// #4104: `cluster hand-back [--url <u>]` POSTs the hand-back endpoint.
#[test]
fn cluster_admin_cli_parses_hand_back() {
    let args = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    assert_eq!(
        crate::parse_cluster_admin_args(&args(&["cluster", "hand-back"]), "9"),
        Ok(Some(
            "http://127.0.0.1:9/debug/cluster/hand-back".to_string()
        ))
    );
    assert_eq!(
        crate::parse_cluster_admin_args(
            &args(&["cluster", "hand-back", "--url", "https://dr.example.com/"]),
            "9"
        ),
        Ok(Some(
            "https://dr.example.com/debug/cluster/hand-back".to_string()
        ))
    );
    assert!(
        crate::CLUSTER_ADMIN_USAGE.contains("Works with and without data directories"),
        "the help covers disk-backed nodes"
    );
    for bad in [
        &["cluster", "hand-back", "--url"][..],
        &["cluster", "hand-back", "--generation", "1"],
    ] {
        assert!(
            crate::parse_cluster_admin_args(&args(bad), "9").is_err(),
            "{bad:?}"
        );
    }
}

/// #4104: the hand-back endpoint refuses (409) on a node that is no promoted
/// observer, changing nothing.
#[tokio::test]
async fn hand_back_endpoint_refuses_without_a_promotion() {
    let server = build_server_in_memory(vec![Journal::in_memory()], cluster::Topology::single(1));
    let resp = crate::observer_hand_back::observer_hand_back_handler(server).await;
    assert_eq!(resp.status(), http::StatusCode::CONFLICT);
    let body = axum::body::to_bytes(resp.into_body(), 1 << 16)
        .await
        .expect("body");
    assert!(
        String::from_utf8_lossy(&body).contains("leads no partition"),
        "the refusal says why"
    );
}

/// #3590 review: the recovery generation is never guessed. Without one (or
/// with 0, a non-number, or a repeated flag) the CLI refuses and says how to
/// choose it.
#[test]
fn cluster_admin_cli_requires_an_explicit_generation() {
    let args = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    for bad in [
        &["cluster", "promote-observer"][..],
        &["cluster", "promote-observer", "--url", "http://localhost:9"],
        &["cluster", "promote-observer", "--generation", "0"],
        &["cluster", "promote-observer", "--generation", "-1"],
        &["cluster", "promote-observer", "--generation", "two"],
        &["cluster", "promote-observer", "--generation"],
        &[
            "cluster",
            "promote-observer",
            "--generation",
            "1",
            "--generation",
            "2",
        ],
    ] {
        let err = crate::parse_cluster_admin_args(&args(bad), "9")
            .expect_err("a missing or invalid generation is refused");
        assert!(err.contains("--generation"), "{bad:?}: {err}");
    }
    let missing = crate::parse_cluster_admin_args(&args(&["cluster", "promote-observer"]), "9")
        .expect_err("refused");
    assert!(
        missing.contains("higher than every generation used in an earlier"),
        "the error says how to choose a generation: {missing}"
    );
}

/// #3590 review: the endpoint refuses (400) a request without a valid
/// generation before touching anything, with the same guidance.
#[tokio::test]
async fn promote_observer_endpoint_requires_an_explicit_generation() {
    let server = build_server_in_memory(vec![Journal::in_memory()], cluster::Topology::single(1));
    for raw in [None, Some("0"), Some("x"), Some("")] {
        let resp = crate::promote_observer_handler(server.clone(), raw).await;
        assert_eq!(resp.status(), http::StatusCode::BAD_REQUEST, "{raw:?}");
        let body = axum::body::to_bytes(resp.into_body(), 1 << 16)
            .await
            .expect("body");
        let body = String::from_utf8_lossy(&body);
        assert!(body.contains("recovery generation"), "{raw:?}: {body}");
    }
}

/// #3590 review: the promotion preflight counts a voter that ANSWERED and
/// refused this observer's handshake (version, observer-set, feature
/// mismatch, an HTTP rejection) as reachable, so the promotion fails closed
/// beside a running voting cluster. Only a definite non-answer is unreachable.
#[test]
fn a_voter_refusing_the_handshake_counts_as_reachable() {
    use nano_server_raft::peer::PeerError;
    assert!(crate::promotion_witness_answered(&Ok(())));
    assert!(crate::promotion_witness_answered(&Err(PeerError::Refused(
        "observer set mismatch".into()
    ))));
    // A local setup failure (bad header, underivable URL) never dialled the
    // voter: the probe must not count it as lost (#3590 review).
    assert!(crate::promotion_witness_answered(&Err(PeerError::Local(
        "invalid cluster secret".into()
    ))));
    for e in [
        PeerError::Connect("connection refused".into()),
        PeerError::Closed,
        PeerError::Timeout,
        PeerError::NotSent,
    ] {
        assert!(!crate::promotion_witness_answered(&Err(e)));
    }
}

/// #3590 closer look: a fresh probe whose handshake completed proves the voter
/// answered, even if its lane closed before the verdict was read. Counting it
/// as lost would let the promotion proceed beside a live voter (fail open).
#[test]
fn a_completed_handshake_whose_lane_has_since_closed_counts_as_answered() {
    let probe: Result<(), nano_server_raft::peer::PeerError> = Ok(());
    assert!(crate::promotion_witness_answered(&probe));
}

/// Kills every voter of the observer cluster: cuts every link to and from
/// them and shuts their Raft cores down.
async fn kill_every_voter(nodes: &[ServerImpl]) {
    let observer = &nodes[OBSERVER as usize];
    for i in 0..3u32 {
        observer.peers.fail_node(i).await;
        for j in 0..3u32 {
            if i != j {
                nodes[j as usize].peers.fail_node(i).await;
            }
        }
        nodes[i as usize].peers.fail_node(OBSERVER).await;
        for p in 0..3u64 {
            if let Some(part) = nodes[i as usize].raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

pub(super) fn set_promotion_root(node: &ServerImpl, root: &std::path::Path) {
    *node
        .rebuild_depth_probe
        .promotion_data_root
        .lock()
        .expect("probe lock") = Some(root.to_path_buf());
}

/// Cuts (or heals) the link between nodes `a` and `b`, both directions.
async fn set_link(nodes: &[ServerImpl], a: u32, b: u32, up: bool) {
    for (x, y) in [(a, b), (b, a)] {
        if up {
            nodes[x as usize].peers.heal_node(y).await;
        } else {
            nodes[x as usize].peers.fail_node(y).await;
        }
    }
}

/// Cuts every voter off from every other node; the observers keep talking.
async fn lose_every_voter(nodes: &[ServerImpl]) {
    for a in 0..3u32 {
        for b in (a + 1)..nodes.len() as u32 {
            set_link(nodes, a, b, false).await;
        }
    }
}

/// `node`'s promotion register of every partition.
fn registers_of(node: &ServerImpl) -> Vec<Option<(u64, u64)>> {
    let map = node
        .promotion_epoch
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    (0..3u64).map(|p| map.get(&p).copied()).collect()
}

/// Whether `node`'s member applied the whole log of `leader`'s, which must lead.
/// An equal `last_applied` is not enough (#5101): a new leader has already
/// appended the blank entry of its term, and on a starved host it applies that
/// one late. Until then both stand at the end of the previous term, and a test
/// that cuts the link there leaves `node` without the leader's last entry.
fn applied_whole_log(
    node: &openraft::RaftMetrics<crate::raft::RaftConfig>,
    leader: &openraft::RaftMetrics<crate::raft::RaftConfig>,
) -> bool {
    let applied = leader.last_applied.as_ref();
    applied.is_some()
        && applied.map(|l| l.index) == leader.last_log_index
        && node.last_applied.as_ref() == applied
}

/// [`applied_whole_log`] of two running members.
fn member_applied_whole_log(
    node: &crate::raft::RaftPartition,
    leader: &crate::raft::RaftPartition,
) -> bool {
    let node = node.raft.metrics().borrow_watched().clone();
    let leader = leader.raft.metrics().borrow_watched().clone();
    applied_whole_log(&node, &leader)
}

/// #5101: the leader's blank entry of its own term is part of its log before
/// it is applied. Red before the fix: only the applied entries were compared.
#[test]
fn a_replica_lacks_the_entry_its_new_leader_has_not_applied() {
    let log_id = |term: u64, node: u64, index: u64| {
        openraft::LogId::new(crate::oraft::leader_id(term, node), index)
    };
    let at = |id: u64, last: Option<u64>, applied: Option<crate::oraft::LogId>| {
        let mut m = openraft::RaftMetrics::new_initial(id);
        m.last_log_index = last;
        m.last_applied = applied;
        m
    };
    let handed_back = Some(log_id(1, 3, 5));
    let blank = Some(log_id(2, 0, 6));
    let replica = at(4, Some(5), handed_back);
    assert!(!applied_whole_log(&replica, &at(0, Some(6), handed_back)));
    assert!(!applied_whole_log(&replica, &at(0, Some(6), blank)));
    assert!(applied_whole_log(
        &at(4, Some(6), blank),
        &at(0, Some(6), blank)
    ));
    // Equal indexes of two logs are not one log.
    let other = Some(log_id(1, 3, 6));
    assert!(!applied_whole_log(
        &at(4, Some(6), other),
        &at(0, Some(6), blank)
    ));
    assert!(!applied_whole_log(&at(4, None, None), &at(0, None, None)));
}

/// Waits until `node`'s member of every partition applied `leader`'s log
/// ([`applied_whole_log`]).
async fn applies_every_log(node: &ServerImpl, leader: &ServerImpl) -> bool {
    let t0 = std::time::Instant::now();
    let mut next = 2.0;
    let mut log = Vec::new();
    loop {
        let all = (0..3u64).all(|p| {
            let (Some(n), Some(l)) = (node.raft_registry().get(p), leader.raft_registry().get(p))
            else {
                return false;
            };
            member_applied_whole_log(&n, &l)
        });
        let el = t0.elapsed().as_secs_f64();
        if all {
            if el > 10.0 { eprintln!("DIAG SLOW ok after {el:.1}\n{}", log.join("\n")); }
            return el <= 10.0;
        }
        if el > next {
            next += 2.0;
            for p in 0..3u64 {
                let d = |x: &ServerImpl| x.raft_registry().get(p).map(|m| {
                    let f = m.last_rpc_failed(0);
                    let c = m.raft.metrics().borrow_watched().clone();
                    format!("id={} t={} st={:?} ldr={:?} last={:?} app={:?} snap={:?} purged={:?} fail0={f} repl={:?} held={} vote={}", c.id, c.current_term, c.state, c.current_leader, c.last_log_index, c.last_applied.map(|l| l.to_string()), c.snapshot.map(|l| l.to_string()), c.purged.map(|l| l.to_string()), c.replication.map(|r| r.iter().map(|(k,v)| format!("{k}:{:?}", v.as_ref().map(|l| l.to_string()))).collect::<Vec<_>>()), !m.outbound_released(), c.vote)
                });
                log.push(format!("DIAG {el:.1} p{p} N[{:?}] L[{:?}]", d(node), d(leader)));
            }
        }
        if el > 60.0 { eprintln!("DIAG STALL\n{}", log.join("\n")); return false; }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

/// [`applies_every_log`] for a `node` that refuses the snapshot `leader` holds
/// and waits for a newer one. On an idle partition only the compaction governor
/// takes it, at the second tick after the last entry, so that wait comes on top
/// of the usual one.
async fn applies_every_log_after_a_newer_snapshot(node: &ServerImpl, leader: &ServerImpl) -> bool {
    let quiescence = std::time::Duration::from_millis(2 * crate::raft::compaction_tick_ms());
    let deadline = tokio::time::Instant::now() + quiescence;
    while tokio::time::Instant::now() < deadline {
        if applies_every_log(node, leader).await {
            return true;
        }
    }
    applies_every_log(node, leader).await
}

/// Hands every partition of the promoted observer back to voter 0.
async fn hand_back_to_voter_0(nodes: &[ServerImpl]) {
    let observer = &nodes[OBSERVER as usize];
    // The command reads the leader's view of the learner (its matched index),
    // which trails the learner's own applied index: wait on that view.
    let observers = &observer.engine.topology().observers;
    assert!(
        eventually(|| (0..3u64).all(|p| {
            observer.raft_registry().get(p).is_some_and(|part| {
                let (voters, learners, last) =
                    crate::observer_hand_back::observer_voting_view(&part);
                crate::voters_without_observers(&voters, &learners, last, observers)
                    == Some(vec![0])
            })
        }))
        .await,
        "the observer sees voter 0 caught up in every partition"
    );
    let handed = observer
        .hand_back_observer_promotion()
        .await
        .expect("the operator hand-back succeeds");
    assert!(handed.iter().all(|h| h.voters == vec![0]), "{handed:?}");
    assert_eq!(handed.len(), 3);
    assert!(
        eventually(|| (0..3u64).all(|p| nodes[0].i_lead_raft(p))).await,
        "voter 0 leads every partition after the hand-back"
    );
}

/// #4104 review: the hand-back moves the promotion identity with the vote on
/// EVERY node, not only on the two it involves. A second recovery works: once
/// the voter that took the vote is lost too, another observer is promoted
/// although the first promoted observer (now a learner) is still reachable.
/// Red before the fix: the register still named it as the incumbent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_observer_is_promoted_after_a_hand_back_and_a_second_loss() {
    use nano_server_runtime::observer_promotion::PromotionRefusal;
    let nodes = start_cluster_with_observers(&[3, 4]).await;
    assert!(
        eventually(|| (0..3).all(|p| leader_view(&nodes[0], p).is_some())).await,
        "every partition elects a leader"
    );
    lose_every_voter(&nodes).await;
    let (a, b) = (&nodes[3], &nodes[4]);
    let report = a.promote_observer(1).await.expect("A is promoted");
    assert!(report.iter().all(|r| r.promoted), "{report:?}");
    let promoted = registers_of(a);
    assert!(
        eventually(|| registers_of(b) == promoted).await,
        "B follows A's lineage"
    );
    for o in [3, 4] {
        set_link(&nodes, 0, o, true).await;
    }
    assert!(applies_every_log(b, a).await, "B catches up");
    assert!(applies_every_log(&nodes[0], a).await, "voter 0 catches up");
    hand_back_to_voter_0(&nodes).await;
    assert!(applies_every_log(b, &nodes[0]).await, "B follows voter 0");

    // Voter 0 is the incumbent now: reachable, it still refuses B.
    assert_eq!(
        b.promote_observer(2).await.err(),
        Some(crate::ObserverPromotionError::Refused(
            PromotionRefusal::VoterReachable(0)
        )),
    );
    for o in [3, 4] {
        set_link(&nodes, 0, o, false).await;
    }
    let report = b
        .promote_observer(2)
        .await
        .expect("B is promoted although A, now a learner, is reachable");
    assert!(report.iter().all(|r| r.promoted), "{report:?}");
    // The identity moved at the superseding epoch on every node that holds
    // the membership change, without any message.
    let moved: Vec<_> = promoted
        .iter()
        .map(|r| r.map(|(epoch, _)| (epoch + 1, 0)))
        .collect();
    nodes[0].follow_moved_votes();
    assert_eq!(registers_of(&nodes[0]), moved);
    shutdown_cluster(&nodes, Vec::new()).await;
}

/// #4104 review: replicas that return after the hand-back pass the step-down
/// barrier of the voter that took the vote. Voter 1 missed the promotion and
/// still hosts the lost lineage; voter 2 followed the promoted observer but
/// missed the hand-back, so it still refuses every other leader. Red before
/// the fix: voter 0 held no promotion epoch, so neither ever followed it.
async fn replicas_returning_after_a_hand_back_follow_the_new_voter(mode: ReplicationMode) {
    let (nodes, _peers, handles) = boot_observer_cluster(mode).await;
    lose_every_voter(&nodes).await;
    let observer = &nodes[OBSERVER as usize];
    let report = observer.promote_observer(1).await.expect("promoted");
    assert!(report.iter().all(|r| r.promoted), "{report:?}");
    let promoted = registers_of(observer);
    for v in [0, 2] {
        set_link(&nodes, v, OBSERVER, true).await;
    }
    for v in [0usize, 2] {
        assert!(
            applies_every_log(&nodes[v], observer).await,
            "voter {v} rejoins"
        );
    }
    set_link(&nodes, 2, OBSERVER, false).await;
    hand_back_to_voter_0(&nodes).await;
    let loops = spawn_scheduled_reconcile(&nodes[..1], mode);
    let mut state = RecoveryState::default();
    if mode == ReplicationMode::LeaderDurable {
        nodes[0].leader_durable_recovery_tick(1, &mut state).await;
    }
    let moved: Vec<_> = promoted
        .iter()
        .map(|r| r.map(|(epoch, _)| (epoch + 1, 0)))
        .collect();
    assert!(
        eventually(|| registers_of(&nodes[0]) == moved).await,
        "voter 0 holds the promotion identity: {:?}",
        registers_of(&nodes[0])
    );
    for v in [1, 2] {
        set_link(&nodes, 0, v, true).await;
    }
    for v in [1usize, 2] {
        assert!(
            applies_every_log(&nodes[v], &nodes[0]).await,
            "voter {v} follows voter 0's lineage: {:?}",
            registers_of(&nodes[v])
        );
        assert_eq!(registers_of(&nodes[v]), moved, "voter {v}");
        for p in 0..3u64 {
            assert_replica_state_matches(&nodes[0], &nodes[v], p).await;
        }
    }
    for p in 0..3u64 {
        assert!(nodes[0].i_lead_raft(p), "voter 0 still leads p{p}");
    }
    for h in loops {
        h.abort();
    }
    shutdown_cluster(&nodes, handles).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replicas_returning_after_a_hand_back_follow_the_new_voter_leader_durable() {
    replicas_returning_after_a_hand_back_follow_the_new_voter(ReplicationMode::LeaderDurable).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replicas_returning_after_a_hand_back_follow_the_new_voter_quorum() {
    replicas_returning_after_a_hand_back_follow_the_new_voter(ReplicationMode::Quorum).await;
}

/// Hands `node` the entries `entries` of observer `leader`'s log of `p`, as
/// that leader would, with `commit` as its commit index. Deterministic: no
/// network, no timing.
async fn append_as(
    node: &ServerImpl,
    p: u64,
    leader: &crate::raft::RaftPartition,
    entries: Vec<crate::oraft::Entry>,
    commit: Option<crate::oraft::LogId>,
) {
    let (vote, last) = {
        let m = leader.raft.metrics();
        let m = m.borrow_watched();
        (m.vote, m.last_log_index.and_then(|_| m.last_applied))
    };
    let part = node.raft_registry().get(p).expect("member");
    part.raft
        .append_entries(openraft::raft::AppendEntriesRequest {
            vote,
            prev_log_id: last,
            entries,
            leader_commit: commit,
        })
        .await
        .expect("a running core")
        .expect("append accepted");
}

/// #4104 closer look: a bystander moves the promotion identity only once the
/// final membership of a hand-back is committed. Voter 2 holds the final
/// `[0]` entry appended but not committed, voter 0 only the joint
/// configuration, and the promoted observer is lost. Voter 2 keeps its
/// register, so voter 0's self-promotion of a fresh log of p0 rebuilds it. Red
/// before the fix: voter 2 moved early to the same `(epoch, leader)` and took
/// the announcement for a duplicate.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bystander_waits_for_the_hand_back_to_commit() {
    let mode = ReplicationMode::LeaderDurable;
    let (nodes, _peers, handles) = boot_observer_cluster(mode).await;
    lose_every_voter(&nodes).await;
    let observer = &nodes[OBSERVER as usize];
    let report = observer.promote_observer(1).await.expect("promoted");
    assert!(report.iter().all(|r| r.promoted), "{report:?}");
    let promoted = registers_of(observer);
    for v in [0, 2] {
        set_link(&nodes, v, OBSERVER, true).await;
    }
    for v in [0usize, 2] {
        assert!(
            applies_every_log(&nodes[v], observer).await,
            "voter {v} rejoins"
        );
    }
    lose_every_voter(&nodes).await;
    for p in 0..3u64 {
        let part = observer.raft_registry().get(p).expect("promoted group");
        part.raft.shutdown().await.ok();
        let (last, membership) = {
            let m = part.raft.metrics();
            let m = m.borrow_watched();
            (
                m.last_applied.expect("applied"),
                m.membership_config.membership().clone(),
            )
        };
        let nodes_map: std::collections::BTreeMap<u64, _> =
            membership.nodes().map(|(id, n)| (*id, n.clone())).collect();
        let entry =
            |index: u64, voters: Vec<std::collections::BTreeSet<u64>>| crate::oraft::Entry {
                log_id: openraft::LogId::new(last.leader_id, index),
                payload: openraft::EntryPayload::Membership(
                    openraft::Membership::new(voters, nodes_map.clone()).expect("known voters"),
                ),
            };
        let set = |n: u64| std::collections::BTreeSet::from([n]);
        let joint = entry(last.index + 1, vec![set(3), set(0)]);
        let fin = entry(last.index + 2, vec![set(0)]);
        let commit = Some(joint.log_id);
        append_as(&nodes[2], p, &part, vec![joint.clone(), fin], commit).await;
        append_as(&nodes[0], p, &part, vec![joint], commit).await;
    }
    nodes[2].follow_moved_votes();
    assert_eq!(
        registers_of(&nodes[2]),
        promoted,
        "an uncommitted final membership does not move the register"
    );
    nodes[0].follow_moved_votes();
    assert_eq!(registers_of(&nodes[0]), promoted, "voter 0 is joint only");

    set_link(&nodes, 0, 2, true).await;
    let loops = spawn_scheduled_reconcile(&nodes[..1], mode);
    let mut state = RecoveryState::default();
    // Partition 0, which voter 0 owns, is the one it recovers.
    let p0 = |n: &ServerImpl| registers_of(n)[0];
    // A fresh log skips the hand-back's epoch.
    let moved = promoted[0].map(|(epoch, _)| (epoch + 2, 0));
    assert!(moved.is_some());
    // Voter 2 holds one entry more, so voter 0 leaves the takeover to it while
    // it answers (#4684).
    for _ in 0..3 {
        nodes[0].leader_durable_recovery_tick(1, &mut state).await;
    }
    assert_eq!(p0(&nodes[0]), promoted[0], "voter 2 ranks higher");
    // Out of voter 2's reach, voter 0 self-promotes a fresh log.
    set_link(&nodes, 0, 2, false).await;
    for _ in 0..10 {
        if p0(&nodes[0]) == moved {
            break;
        }
        nodes[0].leader_durable_recovery_tick(1, &mut state).await;
    }
    assert_eq!(p0(&nodes[0]), moved, "voter 0 self-promotes p0");
    // Voter 2 missed the announcement: the recovery tick, which a live node
    // keeps running, takes it through the step-down barrier.
    set_link(&nodes, 0, 2, true).await;
    let recovering = nodes[0].clone();
    let recovery = tokio::spawn(async move {
        loop {
            recovering.leader_durable_recovery_tick(1, &mut state).await;
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
    });
    let followed = eventually(|| {
        p0(&nodes[2]) == moved && member_applied_whole_log(&p0_part(&nodes[2]), &p0_part(&nodes[0]))
    })
    .await;
    recovery.abort();
    assert_eq!(p0(&nodes[0]), moved, "voter 0 claims no further epoch");
    assert!(
        followed,
        "voter 2 rebuilds and applies voter 0's fresh log: {:?}",
        registers_of(&nodes[2])
    );
    assert_replica_state_matches(&nodes[0], &nodes[2], 0).await;
    for h in loops {
        h.abort();
    }
    shutdown_cluster(&nodes, handles).await;
}

/// #4104 closer look: a fresh self-promoted log never carries the identity a
/// hand-back assigns. Voter 0 cannot dial the promoted observer (whose appends
/// still reach it) and is paused between reserving its self-promotion epoch of
/// p0 and retiring its old core. That old core acknowledges a real operator
/// hand-back, which commits, and bystander voter 2 applies it: its register
/// moves in place to `(e + 1, 0)`, naming the handed-back log it holds. Then
/// voter 0 resumes and forms a FRESH log. Voter 2 must rebuild as its receiver.
/// Red before the fix: the fresh log was `(e + 1, 0)` too, so voter 2 took the
/// announcement for a duplicate and confirmed on the abandoned log.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_self_promotion_racing_a_hand_back_forms_a_distinct_lineage() {
    let mode = ReplicationMode::LeaderDurable;
    let (nodes, _peers, handles) = boot_observer_cluster(mode).await;
    lose_every_voter(&nodes).await;
    let observer = &nodes[OBSERVER as usize];
    let report = observer.promote_observer(1).await.expect("promoted");
    assert!(report.iter().all(|r| r.promoted), "{report:?}");
    let p0 = |n: &ServerImpl| registers_of(n)[0];
    let (epoch, _) = p0(observer).expect("promoted p0");
    for v in [0, 2] {
        set_link(&nodes, v, OBSERVER, true).await;
    }
    set_link(&nodes, 0, 2, true).await;
    for v in [0usize, 2] {
        assert!(
            applies_every_log(&nodes[v], observer).await,
            "voter {v} rejoins"
        );
    }
    // One way only: the observer still dials voter 0.
    nodes[0].peers.fail_node(OBSERVER).await;

    // The pause: `promote_partition_local` takes this lock after the epoch is
    // reserved and before the old core is retired.
    let paused = nodes[0].partition_rebuild_lock(0).lock_owned().await;
    let voter = nodes[0].clone();
    let recovery = tokio::spawn(async move {
        let mut state = RecoveryState::default();
        voter.leader_durable_recovery_tick(1, &mut state).await;
    });
    assert!(
        eventually(|| p0(&nodes[0]).is_some_and(|(_, leader)| leader == 0)).await,
        "voter 0 reserves its self-promotion of p0: {:?}",
        p0(&nodes[0])
    );

    hand_back_to_voter_0(&nodes).await;
    let bystander = p0_part(&nodes[2]);
    assert!(
        eventually(|| {
            nodes[2].follow_moved_votes();
            p0(&nodes[2]) == Some((epoch + 1, 0))
        })
        .await,
        "voter 2 applies the committed hand-back: {:?}",
        p0(&nodes[2])
    );
    assert!(
        Arc::ptr_eq(&bystander, &p0_part(&nodes[2])) && nodes[2].adopted_receiver_live(0),
        "voter 2 moved in place, on the receiver of the observer's log"
    );
    let handed_back = p0_part(&nodes[0]);

    drop(paused);
    recovery.await.expect("the recovery tick completes");
    assert!(
        !Arc::ptr_eq(&handed_back, &p0_part(&nodes[0])),
        "voter 0 formed a fresh log"
    );
    let loops = spawn_scheduled_reconcile(&nodes[..1], mode);
    assert!(
        eventually(|| {
            let part = p0_part(&nodes[2]);
            !Arc::ptr_eq(&bystander, &part) && member_applied_whole_log(&part, &p0_part(&nodes[0]))
        })
        .await,
        "voter 2 rebuilds as a receiver of voter 0's fresh log: voter 0 {:?}, voter 2 {:?}",
        p0(&nodes[0]),
        p0(&nodes[2])
    );
    // `e + 1` names the handed-back log, so the fresh one is past it.
    assert_eq!(p0(&nodes[0]), Some((epoch + 2, 0)));
    assert_eq!(p0(&nodes[2]), Some((epoch + 2, 0)));
    assert!(nodes[0].i_lead_raft(0), "voter 0 leads the fresh log");
    assert_replica_state_matches(&nodes[0], &nodes[2], 0).await;
    for h in loops {
        h.abort();
    }
    shutdown_cluster(&nodes, handles).await;
}

/// #4104 review: a bystander decides from the COMMITTED membership. Observer B
/// applied the committed hand-back `[0]`, then receives an uncommitted
/// learner-only membership (same voter) before its next follow tick, and voter
/// 0 is lost. B still moves the register, so A, now a reachable learner, does
/// not block B's promotion. Red before the fix: only the effective membership
/// was read, whose entry is not applied, so B kept naming A the incumbent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_uncommitted_learner_change_does_not_hide_a_committed_hand_back() {
    let nodes = start_cluster_with_observers(&[3, 4]).await;
    assert!(
        eventually(|| (0..3).all(|p| leader_view(&nodes[0], p).is_some())).await,
        "every partition elects a leader"
    );
    lose_every_voter(&nodes).await;
    let (a, b) = (&nodes[3], &nodes[4]);
    let report = a.promote_observer(1).await.expect("A is promoted");
    assert!(report.iter().all(|r| r.promoted), "{report:?}");
    let promoted = registers_of(a);
    assert!(
        eventually(|| registers_of(b) == promoted).await,
        "B follows A's lineage"
    );
    for o in [3, 4] {
        set_link(&nodes, 0, o, true).await;
    }
    assert!(applies_every_log(b, a).await, "B catches up");
    assert!(applies_every_log(&nodes[0], a).await, "voter 0 catches up");
    hand_back_to_voter_0(&nodes).await;
    assert!(applies_every_log(b, &nodes[0]).await, "B follows voter 0");
    for o in [3, 4] {
        set_link(&nodes, 0, o, false).await;
    }
    assert_eq!(registers_of(b), promoted, "B has not ticked yet");

    for p in 0..3u64 {
        let leader = nodes[0].raft_registry().get(p).expect("voter 0's group");
        let (last, membership) = {
            let m = leader.raft.metrics();
            let m = m.borrow_watched();
            (
                m.last_applied.expect("applied"),
                m.membership_config.membership().clone(),
            )
        };
        let mut members: std::collections::BTreeMap<u64, _> =
            membership.nodes().map(|(id, n)| (*id, n.clone())).collect();
        members.insert(9, openraft::BasicNode::default());
        let learner_only = crate::oraft::Entry {
            log_id: openraft::LogId::new(last.leader_id, last.index + 1),
            payload: openraft::EntryPayload::Membership(
                openraft::Membership::new(vec![std::collections::BTreeSet::from([0])], members)
                    .expect("known voters"),
            ),
        };
        append_as(b, p, &leader, vec![learner_only], Some(last)).await;
        let part = b.raft_registry().get(p).expect("B's member");
        assert!(
            eventually(|| {
                let m = part.raft.metrics();
                let m = m.borrow_watched();
                m.membership_config.log_id().map(|l| l.index) == Some(last.index + 1)
                    && m.last_applied == Some(last)
            })
            .await,
            "B holds the learner change of partition {p} uncommitted: last {last:?}\nB {:?}\nvoter {:?}",
            part.raft.metrics().borrow_watched().clone(),
            leader.raft.metrics().borrow_watched().clone(),
        );
    }

    let report = b
        .promote_observer(2)
        .await
        .expect("B is promoted although A, now a learner, is reachable");
    assert!(report.iter().all(|r| r.promoted), "{report:?}");
    shutdown_cluster(&nodes, Vec::new()).await;
}

/// #4104 review: the promoted observer keeps refusing the lost lineage after
/// it handed back. As a learner of voter 0 it holds no sole-voter membership,
/// so only the lineage pin keeps voter 1, which never saw the promotion, out.
/// Covered: right after the hand-back, before the register moved (the window
/// in which a transfer is in flight), and on the empty receiver a shutdown
/// recovery installs. Red before the fix: every one of them accepted voter 1.
async fn a_handed_back_observer_refuses_the_lost_lineage(mode: ReplicationMode) {
    async fn refuses_only_the_lost_lineage(observer: &ServerImpl, p: u64, when: &str) {
        for req in [vote_from(1, 1_000), append_from(1, 1_000)] {
            let refused = dispatch_to(observer, p, req).await;
            assert!(
                refused.as_ref().is_err_and(|(_, e)| e.contains("#3704")),
                "{when}: p{p} refuses voter 1: {refused:?}"
            );
        }
        let part = observer.raft_registry().get(p).expect("member");
        assert_eq!(
            observer
                .refuse_unadopted_raft_sender(p, &part, &vote_from(0, 1_000))
                .await,
            Ok(()),
            "{when}: p{p} admits voter 0"
        );
    }
    let (nodes, _peers, handles) = boot_observer_cluster(mode).await;
    lose_every_voter(&nodes).await;
    let observer = &nodes[OBSERVER as usize];
    let report = observer.promote_observer(1).await.expect("promoted");
    assert!(report.iter().all(|r| r.promoted), "{report:?}");
    let promoted = registers_of(observer);
    set_link(&nodes, 0, OBSERVER, true).await;
    assert!(
        applies_every_log(&nodes[0], observer).await,
        "voter 0 rejoins"
    );
    hand_back_to_voter_0(&nodes).await;
    for p in 0..3u64 {
        let moved = promoted[p as usize].map(|(epoch, _)| (epoch + 1, 0));
        assert_eq!(observer.receiver_adopted_for(p), moved, "p{p} is pinned");
        assert!(observer.adopted_receiver_live(p), "p{p} is bound");
        refuses_only_the_lost_lineage(observer, p, "after the hand-back").await;

        // Rewind to the state between the commit and the register's move.
        let set_register = |to: Option<(u64, u64)>| {
            let mut map = observer
                .promotion_epoch
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.insert(p, to.expect("register"));
        };
        observer.clear_adoption_pin(p);
        set_register(promoted[p as usize]);
        refuses_only_the_lost_lineage(observer, p, "before the register moves").await;
        observer.follow_moved_vote(p);
        assert_eq!(observer.receiver_adopted_for(p), moved, "p{p} is pinned");

        // A recovery that classified the core before the pin existed still
        // binds the replacement it publishes.
        let part = observer.raft_registry().get(p).expect("member");
        observer
            .receiver_adopted_member
            .lock()
            .expect("binding lock")
            .remove(&p);
        observer.publish_recovered_group(p, &part, 0, false, false);
        assert!(observer.adopted_receiver_live(p), "p{p} is bound again");
    }

    // The replacement of a shut-down core has an empty membership.
    set_link(&nodes, 0, OBSERVER, false).await;
    for p in 0..3u64 {
        let old = observer.raft_registry().get(p).expect("member");
        old.raft.shutdown().await.expect("shutdown");
        assert!(
            observer.recover_shutdown_partition(p).await,
            "p{p} recovers"
        );
        assert_eq!(voters_of(observer, p), Vec::<u64>::new(), "p{p} is empty");
        assert!(observer.adopted_receiver_live(p), "p{p} is bound");
        refuses_only_the_lost_lineage(observer, p, "after the recovery").await;
    }
    set_link(&nodes, 0, OBSERVER, true).await;
    // The leader meets the reverted (empty) log on its next entry.
    for p in 0..3u64 {
        let process = ProcessBuilder::new(format!("after-recovery-{p}"))
            .start_event("s")
            .end_event("e")
            .connect("s", "e")
            .build()
            .expect("valid process");
        let leader = nodes[0].raft_registry().get(p).expect("leader");
        leader
            .propose(Command::DeployProcess(process), 9_000)
            .await
            .expect("voter 0 commits");
        // Voter 0 purged the start of its log, so the empty observer needs a
        // snapshot. The compaction governor takes one only after two of its 5 s
        // ticks, which is as long as the wait below.
        leader.raft.trigger().snapshot().await.expect("snapshot");
    }
    assert!(
        applies_every_log_after_a_newer_snapshot(observer, &nodes[0]).await,
        "the recovered observer follows voter 0"
    );
    // Red before the fix: seeded with the snapshot voter 0 inherited, whose
    // sole voter is the observer, it elected itself beside voter 0.
    for p in 0..3u64 {
        assert_eq!(voters_of(observer, p), vec![0], "p{p} has one voter");
        assert!(!observer.i_lead_raft(p), "p{p} is not led twice");
    }
    shutdown_cluster(&nodes, handles).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handed_back_observer_refuses_the_lost_lineage_leader_durable() {
    a_handed_back_observer_refuses_the_lost_lineage(ReplicationMode::LeaderDurable).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handed_back_observer_refuses_the_lost_lineage_quorum() {
    a_handed_back_observer_refuses_the_lost_lineage(ReplicationMode::Quorum).await;
}

/// #4104 review: a hand-back whose final membership was appended but never
/// committed is still owed. OpenRaft then no longer reports the observer as
/// leader of p0, so a retry must not skip it: it fails naming p0, touches no
/// other partition and keeps the completed-promotion record. Once the entry
/// commits, a retry hands back the rest. Red before the fix: the retry
/// skipped p0, reported success for p1 and p2 and cleared the record.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hand_back_retry_waits_for_an_uncommitted_transfer() {
    use crate::observer_hand_back::ObserverHandBackError;
    let nodes = start_cluster_with_observers(&[OBSERVER]).await;
    assert!(
        eventually(|| (0..3).all(|p| leader_view(&nodes[0], p).is_some())).await,
        "every partition elects a leader"
    );
    lose_every_voter(&nodes).await;
    let observer = &nodes[OBSERVER as usize];
    let report = observer.promote_observer(1).await.expect("promoted");
    assert!(report.iter().all(|r| r.promoted), "{report:?}");
    set_link(&nodes, 0, OBSERVER, true).await;
    assert!(
        applies_every_log(&nodes[0], observer).await,
        "voter 0 rejoins"
    );
    assert!(
        eventually(|| (1..3u64).all(|p| {
            observer.raft_registry().get(p).is_some_and(|part| {
                let (voters, learners, last) =
                    crate::observer_hand_back::observer_voting_view(&part);
                crate::voters_without_observers(&voters, &learners, last, &[OBSERVER])
                    == Some(vec![0])
            })
        }))
        .await,
        "the observer sees voter 0 caught up"
    );

    // Build the timed-out state deterministically: p0's joint configuration
    // is committed, its final `[0]` entry only appended.
    let part = p0_part(observer);
    // A voter whose removal is not committed may still campaign (openraft
    // 0.10.2) and would finish the transfer by itself: keep it unfinished.
    part.raft.runtime_config().elect(false);
    let (last, term, membership) = {
        let m = part.raft.metrics();
        let m = m.borrow_watched();
        assert_eq!(m.last_log_index, m.last_applied.map(|l| l.index));
        (
            m.last_applied.expect("applied"),
            m.current_term,
            m.membership_config.membership().clone(),
        )
    };
    let nodes_map: std::collections::BTreeMap<u64, _> =
        membership.nodes().map(|(id, n)| (*id, n.clone())).collect();
    let vote = crate::oraft::Vote::new_committed(term + 1, 0);
    let entry = |index: u64, voters: &[u64]| crate::oraft::Entry {
        log_id: openraft::LogId::new(crate::oraft::leader_id(term + 1, 0), index),
        payload: openraft::EntryPayload::Membership(
            openraft::Membership::new(
                voters
                    .iter()
                    .map(|v| std::collections::BTreeSet::from([*v]))
                    .collect(),
                nodes_map.clone(),
            )
            .expect("known voters"),
        ),
    };
    let joint = entry(last.index + 1, &[u64::from(OBSERVER), 0]);
    let fin = entry(last.index + 2, &[0]);
    let (joint_id, fin_id) = (joint.log_id, fin.log_id);
    let append = |prev, entries, commit| openraft::raft::AppendEntriesRequest {
        vote,
        prev_log_id: Some(prev),
        entries,
        leader_commit: Some(commit),
    };
    part.raft
        .append_entries(append(last, vec![joint, fin], joint_id))
        .await
        .expect("a running core")
        .expect("append accepted");
    assert!(
        eventually(|| voters_of(observer, 0) == vec![0] && !observer.i_lead_raft(0)).await,
        "the observer no longer leads p0"
    );

    let outcome = observer.hand_back_observer_promotion().await;
    assert!(
        matches!(
            &outcome,
            Err(ObserverHandBackError::Failed { partition: 0, handed_back, .. })
                if handed_back.is_empty()
        ),
        "the unfinished transfer is reported: {outcome:?}"
    );
    assert!(
        observer.observer_promotion.lock().await.is_some(),
        "the promotion record stands while a transfer is unfinished"
    );
    for p in 1..3u64 {
        assert!(observer.i_lead_raft(p), "p{p} is untouched");
    }

    part.raft
        .append_entries(append(fin_id, Vec::new(), fin_id))
        .await
        .expect("a running core")
        .expect("commit accepted");
    assert_eq!(
        crate::promoted_lineage_server::voting_role_evidence(&part, u64::from(OBSERVER)).await,
        Some(false)
    );
    let handed = observer
        .hand_back_observer_promotion()
        .await
        .expect("the retry hands back the rest");
    assert_eq!(
        handed.iter().map(|h| h.partition).collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert!(observer.observer_promotion.lock().await.is_none());
    shutdown_cluster(&nodes, Vec::new()).await;
}

/// #4104: the promoted observer refuses the hand-back with `want`, as a 409
/// naming the way forward, and no membership, promotion marker or
/// completed-promotion record changes.
async fn assert_hand_back_refused(
    observer: &ServerImpl,
    want: crate::observer_hand_back::ObserverHandBackError,
) {
    async fn state(observer: &ServerImpl) -> impl PartialEq + std::fmt::Debug + use<> {
        let members: Vec<_> = (0..3u64)
            .map(|p| {
                let part = observer.raft_registry().get(p).expect("promoted group");
                let membership = part
                    .raft
                    .metrics()
                    .borrow_watched()
                    .membership_config
                    .clone();
                (observer.i_lead_raft(p), membership)
            })
            .collect();
        let marker = observer
            .observer_promotion_root()
            .map(|root| std::fs::read(crate::promoted_lineage::marker_path(&root)).ok());
        let completed = observer
            .observer_promotion
            .lock()
            .await
            .as_ref()
            .map(|d| (d.generation, d.report.len()));
        assert!(completed.is_some(), "the promotion record stands");
        (members, marker, completed)
    }
    let before = state(observer).await;
    assert_eq!(
        observer.hand_back_observer_promotion().await.err(),
        Some(want)
    );
    let resp = crate::observer_hand_back::observer_hand_back_handler(observer.clone()).await;
    assert_eq!(resp.status(), http::StatusCode::CONFLICT);
    let body = axum::body::to_bytes(resp.into_body(), 1 << 16)
        .await
        .expect("body");
    let body = String::from_utf8_lossy(&body);
    assert!(body.contains("hand-back refused"), "{body}");
    assert!(body.to_lowercase().contains("nothing changed"), "{body}");
    assert!(body.contains("retry"), "names the way forward: {body}");
    assert_eq!(state(observer).await, before, "a refusal changes nothing");
}

/// #3703: a manually promoted observer persists its lineage. Its writes and
/// its sole-voter role survive a restart of the node, and a promotion that
/// failed part-way leaves no committed marker, so the node stays an
/// observer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn promoted_observer_lineage_survives_a_restart() {
    let nodes = start_observer_cluster().await;
    let observer = &nodes[OBSERVER as usize];
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(observer, root.path());
    seed_every_partition(&nodes).await;
    kill_every_voter(&nodes).await;
    // #4280 review: the observer already adopted an earlier lineage of p0.
    // A staged promotion must keep that adoption (record and sender pin)
    // until its marker commits. Red before the fix: staging retired both.
    let observer_id = u64::from(OBSERVER);
    crate::adopted_lineage::record_adoption(root.path(), observer_id, 0, 1, 0)
        .expect("earlier adoption");
    observer
        .receiver_adopted
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(0, (1, 0));

    // A promotion that fails part-way commits no marker and discards its
    // staged directories: the node stays an observer.
    *observer
        .rebuild_depth_probe
        .fail_observer_promotion_at
        .lock()
        .expect("probe lock") = Some(2);
    assert!(matches!(
        observer.promote_observer(1).await.err(),
        Some(crate::ObserverPromotionError::Failed { partition: 2, .. })
    ));
    *observer
        .rebuild_depth_probe
        .fail_observer_promotion_at
        .lock()
        .expect("probe lock") = None;
    assert_eq!(crate::promoted_lineage::read_marker(root.path()), Ok(None));
    for p in 0..3u64 {
        assert!(
            !crate::promoted_lineage::member_dir(root.path(), p).exists(),
            "p{p}'s staged lineage is discarded"
        );
    }
    assert!(
        crate::adopted_lineage::is_recorded(root.path(), 0),
        "a failed staging keeps the earlier adoption record"
    );
    assert_eq!(
        observer.receiver_adopted_for(0),
        Some((1, 0)),
        "and its pin"
    );

    let report = observer
        .promote_observer(1)
        .await
        .expect("promotion allowed once every voter is lost");
    assert!(report.iter().all(|r| r.promoted && r.durable), "{report:?}");
    let marker = crate::promoted_lineage::read_marker(root.path())
        .expect("readable marker")
        .expect("committed marker");
    assert_eq!(marker.node, u64::from(OBSERVER));
    assert_eq!(marker.generation, 1);
    // No voter is back yet, so the operator hand-back changes nothing.
    assert_hand_back_refused(
        observer,
        crate::observer_hand_back::ObserverHandBackError::NoCaughtUpVoter { partition: 0 },
    )
    .await;
    assert!(
        !crate::adopted_lineage::is_recorded(root.path(), 0),
        "the committed promotion retires the earlier adoption"
    );
    assert_eq!(observer.receiver_adopted_for(0), None);
    for p in 0..3u64 {
        let part = observer.raft_registry().get(p).expect("promoted group");
        create_obs_instance(&part, p).await;
        assert_eq!(obs_jobs(observer, p).await, 2, "p{p} takes writes");
    }

    // A higher-generation request while one promoted core is shut down
    // (the others still lead) is refused before anything changes: the
    // committed marker and every member directory are untouched.
    observer
        .raft_registry()
        .get(0)
        .expect("promoted group")
        .raft
        .shutdown()
        .await
        .ok();
    for p in 1..3u64 {
        assert!(
            eventually(|| leader_view(observer, p) == Some(u64::from(OBSERVER))).await,
            "p{p} still leads"
        );
    }
    let refused = observer.promote_observer(2).await.err();
    assert!(
        matches!(
            refused,
            Some(crate::ObserverPromotionError::DurableLineageHeld { generation: 1 })
        ),
        "{refused:?}"
    );
    assert!(
        refused
            .as_ref()
            .is_some_and(|e| e.to_string().contains("Restart the node")),
        "{refused:?}"
    );
    assert_eq!(
        crate::promoted_lineage::read_marker(root.path()),
        Ok(Some(marker.clone())),
        "the committed marker is untouched"
    );
    for p in 0..3u64 {
        assert!(
            crate::promoted_lineage::member_dir(root.path(), p).is_dir(),
            "p{p}'s durable lineage is untouched"
        );
    }

    // Restart the promoted observer: a fresh process with empty in-memory
    // engines, over the same data root.
    crash_members(observer).await;
    let restarted = build_server_in_memory(Vec::new(), observer.engine.topology().clone());
    set_promotion_root(&restarted, root.path());
    for i in 0..3u32 {
        restarted.peers.fail_node(i).await;
    }
    boot_restarted(&restarted).await;
    for p in 0..3u64 {
        assert!(
            eventually(|| leader_view(&restarted, p) == Some(u64::from(OBSERVER))).await,
            "the restarted node leads p{p} again"
        );
        assert_eq!(
            voters_of(&restarted, p),
            vec![u64::from(OBSERVER)],
            "the restarted node is p{p}'s sole voter"
        );
        let part = restarted.raft_registry().get(p).expect("resumed group");
        await_own_log_applied(&part, p).await;
        assert_eq!(
            obs_jobs(&restarted, p).await,
            2,
            "p{p}'s acknowledged writes survive the restart"
        );
        assert_eq!(
            restarted.current_app_epoch(p),
            marker.epoch_of(p).expect("marked partition"),
            "p{p}'s promotion register is restored"
        );
        create_obs_instance(&part, p).await;
        assert_eq!(obs_jobs(&restarted, p).await, 3, "p{p} takes writes again");
    }
    let again = restarted
        .promote_observer(1)
        .await
        .expect("the resumed promotion is idempotent");
    assert_eq!(again.len(), 3);

    // A marker that disagrees with the recovered log (here: its epoch)
    // refuses to resume the lineage.
    restarted
        .raft_registry()
        .get(0)
        .expect("resumed group")
        .raft
        .shutdown()
        .await
        .ok();
    let refused = restarted
        .host_promoted_lineage(
            0,
            marker.epoch_of(0).expect("marked") + 1,
            DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None),
            restarted.raft_transport(),
        )
        .await
        .err();
    assert!(
        refused.as_deref().is_some_and(|e| e.contains("epoch")),
        "{refused:?}"
    );
    for p in 0..3u64 {
        if let Some(part) = restarted.raft_registry().get(p) {
            part.raft.shutdown().await.ok();
        }
    }
}

/// #4229: a restarted promoted observer whose partition `p` holds the lenient
/// completion requirement ONLY in its snapshot: the enabling entry is purged
/// from the log. With `learner`, `p`'s persisted membership also names that
/// node as a learner, so the resumed leader has a peer to replicate to. The
/// returned node has not bootstrapped Raft yet.
async fn restart_with_snapshot_only_requirement(
    root: &std::path::Path,
    p: u64,
    learner: Option<u64>,
) -> ServerImpl {
    use nano_falcon_protocol::cluster_join::FEATURE_REPLICATED_LENIENT_COMPLETION as LC;
    let nodes = start_observer_cluster().await;
    let observer = &nodes[OBSERVER as usize];
    set_promotion_root(observer, root);
    assert!(
        eventually(|| (0..3).all(|p| leader_view(&nodes[0], p).is_some())).await,
        "every partition elects a leader"
    );
    for p in 0..3u64 {
        let leader = &nodes[leader_view(&nodes[0], p).expect("leader") as usize];
        assert!(
            await_observer_learner(leader, p).await,
            "observer learns p{p}"
        );
    }
    kill_every_voter(&nodes).await;
    observer
        .promote_observer(1)
        .await
        .expect("promotion allowed once every voter is lost");
    // Enable the feature through the promoted log, then compact the log so
    // the enabling entry survives only in the snapshot.
    let part = observer.raft_registry().get(p).expect("promoted group");
    tokio::time::timeout(
        std::time::Duration::from_secs(30),
        part.propose_result(
            Command::SetLenientCompletion { lenient: true },
            now_millis(),
        ),
    )
    .await
    .expect("the proposal does not hang")
    .expect("the proposal commits");
    let snapshot = part.compact_to_applied(30_000).await.expect("compaction");
    let first_retained = part
        .raft
        .metrics()
        .borrow_watched()
        .purged
        .map_or(0, |l| l.index + 1);
    assert!(
        first_retained > snapshot,
        "precondition: the enabling entry is purged, snapshot {snapshot}, \
         first retained {first_retained}"
    );
    if let Some(learner) = learner {
        part.add_learner(learner, openraft::BasicNode::new("learner"))
            .await
            .expect("the learner joins the promoted group");
    }
    crash_members(observer).await;

    let restarted = build_server_in_memory(Vec::new(), observer.engine.topology().clone());
    set_promotion_root(&restarted, root);
    for i in 0..3u32 {
        restarted.peers.fail_node(i).await;
    }
    assert!(
        !restarted.peers.requires_feature(LC),
        "precondition: a fresh process latches nothing"
    );
    restarted
}

async fn shutdown_members(node: &ServerImpl) {
    for p in 0..3u64 {
        if let Some(part) = node.raft_registry().get(p) {
            part.raft.shutdown().await.ok();
        }
    }
}

/// #4229: a promoted lineage whose feature-enabling entry was compacted
/// into its snapshot holds that requirement ONLY in recovered state. A
/// restart latches it and then releases replication. Red before the fix: the
/// boot-time scan ran before the promoted snapshot was restored, so nothing
/// was latched. The ordering of the two is covered by
/// `resumed_promoted_lineage_sends_nothing_until_its_requirements_are_latched`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resumed_promoted_lineage_latches_snapshot_only_requirements() {
    use nano_falcon_protocol::cluster_join::FEATURE_REPLICATED_LENIENT_COMPLETION as LC;
    let root = tempfile::tempdir().expect("tempdir");
    let restarted = restart_with_snapshot_only_requirement(root.path(), 0, None).await;
    boot_restarted(&restarted).await;
    let part = restarted.raft_registry().get(0).expect("resumed group");
    assert!(
        restarted.peers.requires_feature(LC),
        "the snapshot-only requirement is latched once the lineage is hosted"
    );
    assert!(
        part.outbound_released(),
        "replication is released after the scan"
    );
    shutdown_members(&restarted).await;
}

/// Records every RPC a member hands to its transport as `(is a snapshot,
/// whether lenient completion was already required of peers)`, and answers like
/// an empty learner: a log probe conflicts, so the leader falls back to its
/// snapshot, which is never accepted.
struct LatchRecorder {
    peers: crate::peer::PeerSet,
    sent: Arc<std::sync::Mutex<Vec<(bool, bool)>>>,
}

impl crate::raft_net::RaftTransport for LatchRecorder {
    fn send<'a>(
        &'a self,
        _target: u64,
        _partition: u64,
        req: crate::raft_net::RaftRpcRequest,
    ) -> crate::raft_net::BoxFuture<
        'a,
        Result<crate::raft_net::RaftRpcResponse, crate::raft_net::TransportError>,
    > {
        let snapshot = matches!(req, crate::raft_net::RaftRpcRequest::InstallSnapshot(_));
        let latched = self.peers.requires_feature(
            nano_falcon_protocol::cluster_join::FEATURE_REPLICATED_LENIENT_COMPLETION,
        );
        self.sent
            .lock()
            .expect("recorder lock")
            .push((snapshot, latched));
        let answer = match req {
            crate::raft_net::RaftRpcRequest::AppendEntries(_) => {
                Ok(crate::raft_net::RaftRpcResponse::AppendEntries(
                    crate::raft_net::AppendEntriesResponse::Conflict(None),
                ))
            }
            _ => Err(crate::raft_net::TransportError("recorded only".into())),
        };
        Box::pin(async move { answer })
    }
}

/// #4229 review: the resumed member hands NO RPC to its transport while the
/// requirement scan is outstanding, and ships its snapshot afterwards. The
/// scan visits partitions in order, so a blocked p1 engine parks it before it
/// reaches the resumed p2, whose persisted learner gives the leader a peer
/// that needs the snapshot. Red when the member boots unheld: it replicates
/// to the learner during the parked scan.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resumed_promoted_lineage_sends_nothing_until_its_requirements_are_latched() {
    use nano_falcon_protocol::cluster_join::FEATURE_REPLICATED_LENIENT_COMPLETION as LC;
    const P: u64 = 2;
    let root = tempfile::tempdir().expect("tempdir");
    let restarted = restart_with_snapshot_only_requirement(root.path(), P, Some(0)).await;
    let epoch = crate::promoted_lineage::read_marker(root.path())
        .expect("readable marker")
        .expect("committed marker")
        .epoch_of(P)
        .expect("marked partition");
    let blocked = restarted.replica_engine_for(1).await.expect("p1 engine");
    let engine = restarted.replica_engine_for(P).await.expect("p2 engine");
    let sent = Arc::new(std::sync::Mutex::new(Vec::new()));
    let transport = Arc::new(LatchRecorder {
        peers: restarted.peers.clone(),
        sent: sent.clone(),
    });

    let (unblock, parked) = std::sync::mpsc::channel::<()>();
    let (entered_tx, entered) = tokio::sync::oneshot::channel();
    let blocker = tokio::spawn(async move {
        blocked
            .with(move |_| {
                entered_tx.send(()).ok();
                parked.recv().ok();
            })
            .await;
    });
    entered.await.expect("p1's engine is blocked");
    let hosting = tokio::spawn({
        let (node, engine) = (restarted.clone(), engine.clone());
        async move {
            node.host_promoted_lineage(P, epoch, engine, transport)
                .await
        }
    });
    // Once the snapshot is restored the Raft core starts and, as the sole
    // voter, elects itself at once.
    let mut restored = false;
    for _ in 0..1500 {
        restored = engine
            .with(|journal| journal.engine().replicated_lenient_completion())
            .await;
        if restored {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(restored, "the promoted snapshot is restored");
    // Well inside the scan's per-engine probe bound, which starts later.
    let window = crate::ENGINE_HEALTH_PROBE_BOUND / 2;
    let opened = std::time::Instant::now();
    while opened.elapsed() < window && sent.lock().expect("recorder lock").is_empty() {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let early = sent.lock().expect("recorder lock").clone();
    let latched_early = restarted.peers.requires_feature(LC);
    unblock.send(()).ok();
    blocker.await.expect("p1's engine resumes");
    let hosted = hosting.await.expect("hosting does not panic");
    assert!(
        !latched_early,
        "precondition: the scan was still outstanding"
    );
    assert_eq!(
        early,
        Vec::new(),
        "an RPC (snapshot, latched) left the member before the scan finished"
    );

    let part = hosted.expect("the lineage is hosted");
    assert!(!part.outbound_released(), "held until published");
    let part = restarted
        .publish_booted_core(P, part)
        .await
        .expect("published");
    assert!(restarted.peers.requires_feature(LC));
    assert!(
        eventually(|| sent
            .lock()
            .expect("recorder lock")
            .iter()
            .any(|(snapshot, _)| *snapshot))
        .await,
        "the released member ships its snapshot to the learner: {:?}",
        sent.lock().expect("recorder lock")
    );
    part.raft.shutdown().await.ok();
    let sent = sent.lock().expect("recorder lock").clone();
    assert!(
        sent.iter().all(|(_, latched)| *latched),
        "every RPC follows the latch: {sent:?}"
    );
}

/// #3703 review: a marker retirement whose persistence is uncertain (here the
/// marker cannot even be read) must refuse the adoption AND fence the
/// standing member, so it acknowledges no write a restart would ignore; the
/// register is untouched so a retried announcement still wins the fence.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_marker_retirement_fences_the_member() {
    let nodes = start_observer_cluster().await;
    let observer = &nodes[OBSERVER as usize];
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(observer, root.path());
    // A directory where the marker file belongs: reading it fails.
    std::fs::create_dir_all(crate::promoted_lineage::marker_path(root.path()))
        .expect("unreadable marker");
    assert!(!observer.promotion_adoption_pending(0));
    assert!(
        !observer.handle_promotion(0, 99, 0).await,
        "a failed retirement refuses the adoption"
    );
    assert!(
        observer.promotion_adoption_pending(0),
        "the member is fenced while the retirement is uncertain"
    );
    assert!(
        !observer.promotion_epoch_is(0, 99, 0),
        "the register does not move, so a retry still wins the fence"
    );
}

/// Deploys `obs` and commits one instance of it on every partition of a cluster
/// from [`start_observer_cluster`], and waits until the observer applied it.
async fn seed_every_partition(nodes: &[ServerImpl]) {
    deploy_obs(&nodes[leader_view(&nodes[0], 0).expect("p0 leader") as usize]).await;
    for p in 0..3u64 {
        let leader = &nodes[leader_view(&nodes[0], p).expect("leader") as usize];
        assert!(
            await_observer_learner(leader, p).await,
            "observer learns p{p}"
        );
        create_obs_on(leader, p).await;
        let idx = leader
            .raft_registry()
            .get(p)
            .expect("leader hosts p")
            .raft
            .metrics()
            .borrow_watched()
            .last_log_index;
        nodes[OBSERVER as usize]
            .raft_registry()
            .get(p)
            .expect("observer hosts p")
            .raft
            .wait(Some(SETUP_WAIT))
            .applied_index_at_least(idx, "the observer applies the leader's log")
            .await
            .unwrap_or_else(|e| panic!("observer p{p} up to {idx:?}: {e}"));
    }
}

/// #5077: a test reads a partition's leader once and then works through it, so
/// the cluster it starts from must keep its leaders through a gap in their
/// heartbeats, as a starved host causes. Red before the fix: the followers
/// elected another leader within the gap.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_started_cluster_keeps_its_leaders_through_a_heartbeat_gap() {
    let nodes = start_observer_cluster().await;
    let voters = &nodes[..3];
    let views = || -> Vec<[Option<u64>; 3]> {
        voters
            .iter()
            .map(|n| [0, 1, 2].map(|p| leader_view(n, p)))
            .collect()
    };
    let heartbeats = |enabled: bool| {
        for node in voters {
            for p in 0..3u64 {
                let part = node.raft_registry().get(p).expect("a voter hosts p");
                part.raft.runtime_config().heartbeat(enabled);
            }
        }
    };
    heartbeats(false);
    // Longer than the leader lease plus the longest election timeout.
    let stalled = std::time::Instant::now();
    while stalled.elapsed() < std::time::Duration::from_secs(4) {
        assert_eq!(
            views(),
            [[Some(0), Some(1), Some(2)]; 3],
            "leadership moved {:?} into the heartbeat gap",
            stalled.elapsed()
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    heartbeats(true);
    seed_every_partition(&nodes).await;
    kill_every_voter(&nodes).await;
    shutdown_partitions(&[&nodes[OBSERVER as usize]]).await;
}

/// #5077: a partition that cannot take the deployment in time gets it from the
/// deployment-log reconciler, which in-process nodes do not run. Red before the
/// fix: the create never resolved the definition.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn seeding_completes_a_deployment_a_partition_could_not_take() {
    use std::sync::atomic::Ordering;
    let nodes = start_observer_cluster().await;
    let refused = nodes[0].fail_partition_install_for_test.clone();
    refused.store(1, Ordering::SeqCst);
    let accept_once_deferred = async {
        assert!(
            eventually(|| nodes[0]
                .deployment_log_reconcile
                .pending
                .load(Ordering::SeqCst))
            .await,
            "the refused install is deferred"
        );
        refused.store(0, Ordering::SeqCst);
    };
    tokio::join!(seed_every_partition(&nodes), accept_once_deferred);
    kill_every_voter(&nodes).await;
    shutdown_partitions(&[&nodes[OBSERVER as usize]]).await;
}

/// A cluster whose observer has a data root and applied one acknowledged
/// instance per partition, with every voter lost: ready to be promoted.
async fn observer_ready_to_promote() -> ([ServerImpl; 4], tempfile::TempDir) {
    let nodes = start_observer_cluster().await;
    let observer = &nodes[OBSERVER as usize];
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(observer, root.path());
    seed_every_partition(&nodes).await;
    kill_every_voter(&nodes).await;
    (nodes, root)
}

/// Promotes `observer` at generation 5, which fails at p2 after p0 and p1
/// were promoted locally, and is rolled back.
async fn fail_generation_5_at_p2(observer: &ServerImpl, root: &std::path::Path) {
    *observer
        .rebuild_depth_probe
        .fail_observer_promotion_at
        .lock()
        .expect("probe lock") = Some(2);
    let result = observer.promote_observer(5).await;
    assert!(
        matches!(
            result,
            Err(crate::ObserverPromotionError::Failed { partition: 2, .. })
        ),
        "generation 5 must fail at p2, where the failure is injected: {result:?}"
    );
    *observer
        .rebuild_depth_probe
        .fail_observer_promotion_at
        .lock()
        .expect("probe lock") = None;
    assert_eq!(crate::promoted_lineage::read_marker(root), Ok(None));
}

/// Stops every Raft member of `node` before a successor reopens its data root.
/// A plain `raft.shutdown()` leaves the log flusher running, which could still
/// write the old `state.json` over the successor's; `crash` joins it. Checks
/// that each member let go of its directory (#4677).
async fn crash_members(node: &ServerImpl) {
    for p in 0..3u64 {
        if let Some(part) = node.raft_registry().get(p) {
            part.crash()
                .await
                .unwrap_or_else(|e| panic!("p{p} stops: {e}"));
            assert!(
                !part.has_durable_log() || part.log_is_closed(),
                "p{p}'s log can still be written"
            );
            if let Some(dir) = node.raft_member_dir(p).and_then(|d| d.canonicalize().ok()) {
                assert_no_open_files(&dir);
            }
        }
    }
}

/// Waits until `part` has applied everything in its own log.
async fn await_own_log_applied(part: &crate::raft::RaftPartition, p: u64) {
    // Bound first: a `borrow()` inside the awaited expression would hold the
    // metrics lock across the wait and block the Raft core it waits for.
    let last = part.raft.metrics().borrow_watched().last_log_index;
    part.raft
        .wait(Some(std::time::Duration::from_secs(30)))
        .applied_index_at_least(last, "the resumed lineage re-applies its log")
        .await
        .unwrap_or_else(|e| panic!("p{p} re-applies its log: {e}"));
}

/// Restarts `observer` over `root`: it resumes exactly the lineage `marker`
/// names, with the `jobs` acknowledged instances of every partition.
async fn assert_restart_resumes(
    observer: &ServerImpl,
    root: &std::path::Path,
    marker: &crate::promoted_lineage::PromotionMarker,
    jobs: usize,
) {
    crash_members(observer).await;
    let restarted = build_server_in_memory(Vec::new(), observer.engine.topology().clone());
    set_promotion_root(&restarted, root);
    for i in 0..3u32 {
        restarted.peers.fail_node(i).await;
    }
    boot_restarted(&restarted).await;
    for p in 0..3u64 {
        assert!(
            eventually(|| leader_view(&restarted, p) == Some(u64::from(OBSERVER))).await,
            "the restarted node leads p{p} again"
        );
        assert_eq!(
            restarted.current_app_epoch(p),
            marker.epoch_of(p).expect("marked partition"),
            "p{p} resumes at the marker's epoch"
        );
        let part = restarted.raft_registry().get(p).expect("resumed group");
        await_own_log_applied(&part, p).await;
        assert_eq!(
            obs_jobs(&restarted, p).await,
            jobs,
            "p{p}'s acknowledged writes survive the restart"
        );
    }
    for p in 0..3u64 {
        if let Some(part) = restarted.raft_registry().get(p) {
            part.raft.shutdown().await.ok();
        }
    }
}

/// #5061: an observer promotion is one operator command that nothing retries,
/// so a member whose election is slow (a starved host, a slow disk) must be
/// waited for. It used to share the short wait of the leader-durable recovery
/// tick, which does retry, and rolled the whole promotion back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_election_does_not_fail_an_observer_promotion() {
    let (nodes, _root) = observer_ready_to_promote().await;
    let observer = &nodes[OBSERVER as usize];
    let stall = std::time::Duration::from_millis(crate::LEADER_DURABLE_PROMOTE_LEADERSHIP_WAIT_MS)
        + std::time::Duration::from_secs(1);
    *observer
        .rebuild_depth_probe
        .stall_election
        .lock()
        .expect("probe lock") = Some((0, stall));
    let report = observer
        .promote_observer(1)
        .await
        .expect("a slow election only delays the promotion");
    let waited = *observer
        .rebuild_depth_probe
        .stalled_election_wait
        .lock()
        .expect("probe lock");
    assert!(
        waited.is_some_and(|(p, waited)| p == 0 && waited >= stall),
        "p0's leadership wait took the stall of {stall:?}: {waited:?}"
    );
    assert!(report.iter().all(|r| r.promoted && r.durable), "{report:?}");
}

/// #5061: the same for the seed snapshot every partition needs before the
/// promotion is published.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_seed_snapshot_does_not_fail_an_observer_promotion() {
    let (nodes, _root) = observer_ready_to_promote().await;
    let observer = &nodes[OBSERVER as usize];
    let stall = std::time::Duration::from_millis(crate::LEADER_DURABLE_PROMOTE_SNAPSHOT_WAIT_MS)
        + std::time::Duration::from_secs(1);
    *observer
        .rebuild_depth_probe
        .stall_seed_snapshot
        .lock()
        .expect("probe lock") = Some((0, stall));
    let report = observer
        .promote_observer(1)
        .await
        .expect("a slow snapshot only delays the promotion");
    let waited = *observer
        .rebuild_depth_probe
        .stalled_seed_snapshot_wait
        .lock()
        .expect("probe lock");
    assert!(
        waited.is_some_and(|(p, waited)| p == 0 && waited >= stall),
        "p0's snapshot wait took the stall of {stall:?}: {waited:?}"
    );
    assert!(report.iter().all(|r| r.promoted && r.durable), "{report:?}");
}

/// #4231: a first promotion that fails part-way at a HIGH generation, then a
/// successful one at a LOWER generation, must never leave a formed-epoch
/// watermark (in memory or on disk) above the committed marker's epoch:
/// otherwise the next boot either refuses to resume the lineage or forms a
/// fresh log past it. The marker, the watermark and the restarted node's
/// register all agree, and the acknowledged writes survive the restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_higher_promotion_never_leaves_a_watermark_above_the_lower_marker() {
    let (nodes, root) = observer_ready_to_promote().await;
    let observer = &nodes[OBSERVER as usize];
    fail_generation_5_at_p2(observer, root.path()).await;

    // A LOWER generation then succeeds.
    let report = observer
        .promote_observer(3)
        .await
        .expect("a lower generation after a rolled-back one");
    assert!(report.iter().all(|r| r.promoted && r.durable), "{report:?}");
    let marker = crate::promoted_lineage::read_marker(root.path())
        .expect("readable marker")
        .expect("committed marker");
    assert_eq!(marker.generation, 3);
    for r in &report {
        let p = r.partition;
        let marked = marker.epoch_of(p).expect("marked partition");
        assert_eq!(r.epoch, marked, "p{p}: the report names the marker's epoch");
        let on_disk =
            crate::restart_safe_formed_epoch(None, observer.formed_epoch_marker(p).as_deref())
                .expect("readable watermark");
        assert!(
            on_disk.is_none_or(|w| w <= marked),
            "p{p}: the persisted formed-epoch watermark {on_disk:?} is above the marker's \
             epoch {marked}"
        );
        let in_memory = observer
            .promotion_formed_epoch
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&p)
            .copied();
        assert!(
            in_memory.is_none_or(|w| w <= marked),
            "p{p}: the in-memory formed-epoch watermark {in_memory:?} is above the marker's \
             epoch {marked}"
        );
        assert_eq!(observer.current_app_epoch(p), marked, "p{p}: register");
        let part = observer.raft_registry().get(p).expect("promoted group");
        create_obs_instance(&part, p).await;
        assert_eq!(obs_jobs(observer, p).await, 2, "p{p} takes writes");
    }

    assert_restart_resumes(observer, root.path(), &marker, 2).await;
}

/// #4775: when the rollback cannot restore a watermark (an I/O fault), every
/// retry is refused before anything changes while the fault lasts. Once it
/// clears, a retry first finishes that restore, so a second failed promotion
/// still knows the original watermark and a LOWER generation succeeds and
/// survives a restart. Red before the fix: the second attempt recorded the
/// raised watermark as the prior and generation 3 was refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_promotion_retried_after_a_failed_restore_keeps_the_original_watermarks() {
    let (nodes, root) = observer_ready_to_promote().await;
    let observer = &nodes[OBSERVER as usize];
    let stride = crate::fence::RECOVERY_EPOCH_STRIDE;
    // p0 has an earlier watermark, so its restore rewrites the file; a
    // directory in the way of the temp file makes that write fail.
    let watermark = observer.formed_epoch_marker(0).expect("marker path");
    std::fs::create_dir_all(watermark.parent().expect("parent")).expect("raft dir");
    std::fs::write(&watermark, format!("{stride}\n")).expect("earlier watermark");
    let blocker = crate::promoted_lineage::atomic_staging_path(&watermark);
    std::fs::create_dir(&blocker).expect("block the restore");
    fail_generation_5_at_p2(observer, root.path()).await;
    let raised = (Some(5 * stride), Some(5 * stride));
    assert_eq!(formed_watermark(observer, 0), raised, "the restore failed");
    for generation in [3, 5, 6] {
        let result = observer.promote_observer(generation).await;
        assert!(
            matches!(result, Err(crate::ObserverPromotionError::Persist(_))),
            "generation {generation} while the restore still fails: {result:?}"
        );
        assert_eq!(formed_watermark(observer, 0), raised);
        assert!((0..3).all(|p| !observer.i_lead_raft(p)));
    }
    std::fs::remove_dir(&blocker).expect("the fault clears");

    fail_generation_5_at_p2(observer, root.path()).await;
    assert_eq!(
        formed_watermark(observer, 0),
        (Some(stride), Some(stride)),
        "the second rollback restores the original watermark"
    );
    for p in 1..3u64 {
        assert_eq!(formed_watermark(observer, p), (None, None), "p{p}");
    }

    observer
        .promote_observer(3)
        .await
        .expect("a lower generation after both rollbacks");
    let marker = crate::promoted_lineage::read_marker(root.path())
        .expect("readable marker")
        .expect("committed marker");
    assert_eq!(marker.generation, 3);
    for p in 0..3u64 {
        let part = observer.raft_registry().get(p).expect("promoted group");
        create_obs_instance(&part, p).await;
    }
    assert_restart_resumes(observer, root.path(), &marker, 2).await;
}

/// #4775 review: once the original watermarks are durable on disk, a failure to
/// drop the staging record (its removal, or only the directory sync after it)
/// never keeps the raised ones in memory: with the record gone, nothing could
/// lower them before a restart. Red before the fix: the first rollback left
/// memory at generation 5 with no record, and generation 3 was refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_staging_record_cleanup_never_keeps_the_raised_watermarks() {
    use crate::promoted_lineage::faults;
    let (nodes, root) = observer_ready_to_promote().await;
    let observer = &nodes[OBSERVER as usize];
    let stride = crate::fence::RECOVERY_EPOCH_STRIDE;
    let watermark = observer.formed_epoch_marker(0).expect("marker path");
    std::fs::create_dir_all(watermark.parent().expect("parent")).expect("raft dir");
    std::fs::write(&watermark, format!("{stride}\n")).expect("earlier watermark");
    let record = crate::promoted_lineage::staging_path(root.path());
    let assert_original = |after: &str| {
        let all: Vec<_> = (0..3).map(|p| formed_watermark(observer, p)).collect();
        let original = [(None, Some(stride)), (None, None), (None, None)];
        assert_eq!(all, original, "{after}");
    };

    faults::arm(&record, faults::Op::SyncAfterRemove);
    fail_generation_5_at_p2(observer, root.path()).await;
    faults::clear(&record);
    assert!(!record.exists(), "only the sync failed");
    assert_original("the rollback's last sync failed");

    faults::arm(&record, faults::Op::Remove);
    fail_generation_5_at_p2(observer, root.path()).await;
    assert!(record.exists(), "the removal failed");
    assert_original("the record could not be removed");
    // A retry meets the same fault, then only a failing sync: both are refused.
    for op in [faults::Op::Remove, faults::Op::SyncAfterRemove] {
        faults::clear(&record);
        faults::arm(&record, op);
        let result = observer.promote_observer(3).await;
        assert!(
            matches!(result, Err(crate::ObserverPromotionError::Persist(_))),
            "{op:?}: {result:?}"
        );
        assert_original("a refused retry");
    }
    faults::clear(&record);

    observer
        .promote_observer(3)
        .await
        .expect("a lower generation without a restart");
    let marker = crate::promoted_lineage::read_marker(root.path())
        .expect("readable marker")
        .expect("committed marker");
    assert_eq!(marker.generation, 3);
    for p in 0..3u64 {
        let part = observer.raft_registry().get(p).expect("promoted group");
        create_obs_instance(&part, p).await;
    }
    assert_restart_resumes(observer, root.path(), &marker, 2).await;
}

/// #4231 review: a generation below a formed-epoch watermark that no staging
/// record can restore (one of an earlier build names no priors) is refused
/// before anything changes, whether memory or only the file (a restart) holds
/// it: it would commit a marker the next boot refuses, losing its acknowledged
/// writes. A generation at the watermark succeeds and survives a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_promotion_below_a_retained_watermark_is_refused() {
    let (nodes, root) = observer_ready_to_promote().await;
    let observer = &nodes[OBSERVER as usize];
    let stride = crate::fence::RECOVERY_EPOCH_STRIDE;
    let watermark = observer.formed_epoch_marker(0).expect("marker path");
    std::fs::create_dir_all(watermark.parent().expect("parent")).expect("raft dir");
    std::fs::write(&watermark, format!("{}\n", 5 * stride)).expect("retained watermark");
    observer
        .promotion_formed_epoch
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(0, 5 * stride);

    let refused = Some(crate::ObserverPromotionError::Generation(
        crate::fence::RecoveryGenerationError::BelowFormed {
            formed_epoch: 5 * stride,
            min: 5,
        },
    ));
    assert_eq!(observer.promote_observer(3).await.err(), refused);
    observer
        .promotion_formed_epoch
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clear();
    assert_eq!(observer.promote_observer(3).await.err(), refused);
    assert_eq!(crate::promoted_lineage::read_marker(root.path()), Ok(None));
    assert!(
        (0..3).all(|p| !observer.i_lead_raft(p)),
        "a refused generation changes nothing"
    );

    observer
        .promote_observer(5)
        .await
        .expect("the generation the refusal names");
    let marker = crate::promoted_lineage::read_marker(root.path())
        .expect("readable marker")
        .expect("committed marker");
    for p in 0..3u64 {
        let part = observer.raft_registry().get(p).expect("promoted group");
        create_obs_instance(&part, p).await;
    }
    assert_restart_resumes(observer, root.path(), &marker, 2).await;
}

/// The formed-epoch watermark of `p` as `(in memory, on disk)`.
fn formed_watermark(node: &ServerImpl, p: u64) -> (Option<u64>, Option<u64>) {
    let mem = node
        .promotion_formed_epoch
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&p)
        .copied();
    let path = node.formed_epoch_marker(p).expect("marker path");
    let disk = path.exists().then(|| {
        std::fs::read_to_string(&path)
            .expect("readable watermark")
            .trim()
            .parse()
            .expect("numeric watermark")
    });
    (mem, disk)
}

/// Promotes a ready observer at generation 5 while the marker's rename lands
/// but its directory sync fails, so the commit fails and is rolled back, with
/// `extra` armed on the marker too. p0 has an earlier watermark, p1 and p2
/// have none.
async fn fail_the_marker_sync(
    extra: Option<crate::promoted_lineage::faults::Op>,
) -> ([ServerImpl; 4], tempfile::TempDir) {
    use crate::promoted_lineage::faults;
    let (nodes, root) = observer_ready_to_promote().await;
    let observer = &nodes[OBSERVER as usize];
    let watermark = observer.formed_epoch_marker(0).expect("marker path");
    std::fs::create_dir_all(watermark.parent().expect("parent")).expect("raft dir");
    std::fs::write(
        &watermark,
        format!("{}\n", crate::fence::RECOVERY_EPOCH_STRIDE),
    )
    .expect("earlier watermark");
    let marker = crate::promoted_lineage::marker_path(root.path());
    faults::arm(&marker, faults::Op::SyncAfterRename);
    if let Some(op) = extra {
        faults::arm(&marker, op);
    }
    let result = observer.promote_observer(5).await;
    faults::clear(&marker);
    assert_eq!(
        result.err(),
        Some(crate::ObserverPromotionError::Failed {
            partition: 2,
            rolled_back: vec![0, 1, 2],
        })
    );
    (nodes, root)
}

/// #4231 review: the marker's rename lands, its directory sync fails and the
/// rollback cannot remove the marker. The marker and the lineage it names
/// survive intact, so the raised watermarks must survive too: the next boot
/// resumes that lineage. Red before the fix: the rollback lowered the
/// watermarks and the next boot refused to start.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_marker_the_rollback_cannot_remove_keeps_its_watermarks_and_resumes() {
    let (nodes, root) =
        fail_the_marker_sync(Some(crate::promoted_lineage::faults::Op::Remove)).await;
    let observer = &nodes[OBSERVER as usize];
    let marker = crate::promoted_lineage::read_marker(root.path())
        .expect("readable marker")
        .expect("the marker survives the rollback");
    for p in 0..3u64 {
        let marked = marker.epoch_of(p);
        assert!(marked.is_some(), "p{p} is marked");
        assert_eq!(
            formed_watermark(observer, p),
            (marked, marked),
            "p{p}: the watermark still matches the surviving marker"
        );
    }
    assert_restart_resumes(observer, root.path(), &marker, 1).await;
}

/// #4231 review: the same failed commit, but the rollback removes the marker
/// durably: every watermark returns to its value before the promotion.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rollback_that_removes_the_marker_restores_the_watermarks() {
    let (nodes, root) = fail_the_marker_sync(None).await;
    let observer = &nodes[OBSERVER as usize];
    assert_eq!(crate::promoted_lineage::read_marker(root.path()), Ok(None));
    assert_eq!(
        formed_watermark(observer, 0),
        (None, Some(crate::fence::RECOVERY_EPOCH_STRIDE)),
        "p0 returns to its earlier watermark"
    );
    for p in 1..3u64 {
        assert_eq!(formed_watermark(observer, p), (None, None), "p{p}");
    }
}

/// Builds a fresh process for `node` over the same topology: empty in-memory
/// engines, no Raft member hosted yet.
fn restart_process(node: &ServerImpl) -> ServerImpl {
    let topology = node.engine.topology().clone();
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    build_node_as_a_process(journals, topology)
}

/// #3704: a returning voter that stepped down to a promoted observer's
/// lineage records the adoption durably and discards its old voting log
/// before it acknowledges. Restarted, the returned voters boot every
/// partition as a receiver of the promoted lineage: they never resume or
/// form the old group, so they cannot re-form the old quorum while the
/// promoted observer still accepts writes. Red before the fix: the
/// restarted owner formed its partition's old voting group again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn returned_voters_restart_as_receivers_and_never_reform_the_old_quorum() {
    let nodes = start_observer_cluster().await;
    let observer = &nodes[OBSERVER as usize];
    let roots: Vec<tempfile::TempDir> = (0..2)
        .map(|_| tempfile::tempdir().expect("tempdir"))
        .collect();
    for (i, root) in roots.iter().enumerate() {
        set_promotion_root(&nodes[i], root.path());
        // The in-process voters replicate onto volatile logs: a stand-in
        // for each one's durable voting log of the old lineage.
        for p in 0..3u64 {
            let dir = crate::promoted_lineage::member_dir(root.path(), p);
            std::fs::create_dir_all(&dir).expect("old voting log");
            std::fs::write(dir.join("old-lineage"), b"voting log").expect("old entry");
        }
    }
    seed_every_partition(&nodes).await;
    kill_every_voter(&nodes).await;
    let report = observer
        .promote_observer(1)
        .await
        .expect("promotion allowed once every voter is lost");
    let epochs: Vec<u64> = report.iter().map(|r| r.epoch).collect();

    // Voters 0 and 1 return (a quorum of the old group); voter 2 stays lost.
    for i in 0..2u32 {
        observer.peers.heal_node(i).await;
        nodes[i as usize].peers.heal_node(OBSERVER).await;
    }
    nodes[0].peers.heal_node(1).await;
    nodes[1].peers.heal_node(0).await;
    let me = u64::from(OBSERVER);
    assert!(
        eventually(|| (0..2).all(|i| (0..3u64).all(
            |p| nodes[i].receiver_adopted_for(p) == Some((epochs[p as usize], me))
                // The pin is published before the old log is discarded, so
                // wait for the discard too before asserting it below.
                && !crate::promoted_lineage::member_dir(roots[i].path(), p).exists()
        )))
        .await,
        "the fence loop makes both returning voters step down on every partition"
    );
    for (i, root) in roots.iter().enumerate() {
        let record = crate::adopted_lineage::read_record(root.path())
            .expect("readable record")
            .expect("the step-down is recorded durably");
        assert_eq!(record.node, i as u64);
        for p in 0..3u64 {
            assert_eq!(
                record.of(p),
                Some(crate::adopted_lineage::AdoptedPartition {
                    partition: p,
                    epoch: epochs[p as usize],
                    leader: me,
                    handoff_reserved: false,
                    handoff_preparing: false,
                    handoff_offered: None,
                }),
                "node {i} recorded p{p}'s adopted lineage"
            );
            assert!(
                !crate::promoted_lineage::member_dir(root.path(), p).exists(),
                "node {i} discarded its old voting log of p{p}"
            );
        }
    }

    // Restart both returned voters as fresh processes over the same data
    // roots. Each must come back without any voting membership of the old
    // group: hosting one (resumed or freshly formed) is what lets the old
    // quorum elect a leader beside the promoted observer.
    for node in &nodes[..2] {
        crash_members(node).await;
    }
    let restarted: Vec<ServerImpl> = (0..2).map(|i| restart_process(&nodes[i])).collect();
    for (node, root) in restarted.iter().zip(&roots) {
        set_promotion_root(node, root.path());
        for n in 0..4u32 {
            node.peers.fail_node(n).await;
        }
    }
    futures_util::future::join_all(restarted.iter().map(boot_restarted)).await;
    // Several election timeouts.
    tokio::time::sleep(std::time::Duration::from_millis(2000)).await;
    for (i, node) in restarted.iter().enumerate() {
        for p in 0..3u64 {
            assert!(node.raft_registry().get(p).is_some(), "node {i} hosts p{p}");
            assert_eq!(
                voters_of(node, p),
                Vec::<u64>::new(),
                "node {i} hosts p{p} as a receiver, not a member of the old voting group"
            );
            assert!(!node.i_lead_raft(p), "node {i} never leads p{p}");
            assert!(
                node.promotion_epoch_is(p, epochs[p as usize], me),
                "node {i} still follows the promoted lineage of p{p}"
            );
            assert_eq!(node.receiver_adopted_for(p), Some((epochs[p as usize], me)));
        }
    }
    for p in 0..3u64 {
        assert!(observer.i_lead_raft(p), "the observer still leads p{p}");
    }
    for node in nodes.iter().chain(&restarted) {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

/// #3705: a returning voter whose engine state runs PAST the observer's
/// recovery point converges to the promoted observer's state. The voter
/// commits an instance the isolated observer never sees, every voter is lost,
/// the observer is promoted and acknowledges a new command on its lineage.
/// When the voter comes back it must install the promoted lineage's seed
/// snapshot before it applies any new command (#3689): it ends with the
/// observer's state, and its stale instance is gone. Red when the
/// seed-snapshot gate is bypassed: the voter replays the promoted lineage
/// from its fresh start over its stale state and keeps the stale instance.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_returning_voter_past_the_recovery_point_converges_to_the_promoted_observer() {
    let p = 0u64;
    let nodes = start_observer_cluster().await;
    let observer = &nodes[OBSERVER as usize];
    assert!(
        eventually(|| leader_view(&nodes[0], p).is_some()).await,
        "p{p} elects a leader"
    );
    let v = leader_view(&nodes[0], p).expect("p0 leader") as usize;
    let voter = &nodes[v];
    deploy_obs(voter).await;
    assert!(
        await_observer_learner(voter, p).await,
        "observer learns p{p}"
    );
    create_obs_on(voter, p).await;
    observer_catches_up(&nodes, voter, p).await;
    let recovery_point = replica_state_fingerprint(observer, p).await;

    // The voter's state moves past the observer's recovery point, by more
    // instances than the promoted lineage creates below: keys are allocated
    // per partition, so the lineage reuses the first stale key, never the
    // last.
    isolate_observer(&nodes).await;
    create_obs_on(voter, p).await;
    create_obs_on(voter, p).await;
    let past = replica_state_fingerprint(voter, p).await;
    let stale: Vec<u64> = past
        .0
        .iter()
        .copied()
        .filter(|k| !recovery_point.0.contains(k))
        .collect();
    assert!(
        !stale.is_empty(),
        "the voter holds an instance the observer never saw"
    );

    kill_every_voter(&nodes).await;
    let report = observer
        .promote_observer(1)
        .await
        .expect("promotion allowed once every voter is lost");
    let epoch = report
        .iter()
        .find(|r| r.partition == p)
        .expect("p0 promoted")
        .epoch;
    // A new command acknowledged on the promoted lineage.
    create_obs_on(observer, p).await;

    // The voter returns.
    observer.peers.heal_node(v as u32).await;
    voter.peers.heal_node(OBSERVER).await;
    let me = u64::from(OBSERVER);
    assert!(
        eventually(|| voter.receiver_adopted_for(p) == Some((epoch, me))).await,
        "the returning voter steps down to the promoted lineage"
    );
    let topology = observer.engine.topology().clone();
    let mut admitted = false;
    for _ in 0..200 {
        observer
            .reconcile_failover_learners(p, epoch, &topology)
            .await;
        let part = observer.raft_registry().get(p).expect("promoted group");
        if part
            .raft
            .metrics()
            .borrow_watched()
            .membership_config
            .membership()
            .non_write_voter_ids()
            .any(|l| l == v as u64)
        {
            admitted = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    assert!(
        admitted,
        "the observer admits the returning voter as a learner"
    );
    let part = observer.raft_registry().get(p).expect("promoted group");
    assert!(
        part.raft.metrics().borrow_watched().purged.is_some(),
        "the promoted lineage published its seed snapshot before admitting a learner"
    );
    let idx = part.raft.metrics().borrow_watched().last_log_index;
    voter
        .raft_registry()
        .get(p)
        .expect("the voter hosts p0's receiver")
        .raft
        .wait(Some(std::time::Duration::from_secs(30)))
        .applied_index_at_least(idx, "the voter applies the promoted lineage")
        .await
        .unwrap_or_else(|e| panic!("voter p{p} up to {idx:?}: {e}"));
    assert_replica_state_matches(observer, voter, p).await;
    let promoted = replica_state_fingerprint(observer, p).await;
    let stale: Vec<u64> = stale
        .into_iter()
        .filter(|k| !promoted.0.contains(k))
        .collect();
    assert!(
        !stale.is_empty(),
        "a stale instance key the promoted lineage never allocated"
    );
    let converged = replica_state_fingerprint(voter, p).await;
    for k in &stale {
        assert!(
            !converged.0.contains(k),
            "the voter's stale instance {k} survived: new commands were applied over its stale state"
        );
    }
    for node in &nodes {
        for q in 0..3u64 {
            if let Some(part) = node.raft_registry().get(q) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

/// A partition node `node` follows but does not statically own.
fn followed_partition(node: &ServerImpl) -> u64 {
    let topology = node.engine.topology();
    (0..3u64)
        .find(|p| topology.leader_of(*p) != topology.node_id)
        .expect("a followed partition")
}

/// Makes every write of the adoption record under `root` fail while the
/// record itself stays READABLE (#4474): it occupies the staging path
/// [`crate::promoted_lineage::write_atomic`] creates, with a directory.
///
/// Never put a directory at the record path itself to fail writes: that
/// also makes the record UNREADABLE, which the recovery reads, fail closed,
/// as a possible reserved hand-off (#4303). Whether recovery then refuses
/// depends on whether the original leader's replication reached the
/// receiver before the core shut down, so the outcome races (#4474).
/// Returns the staging path; remove it to make writes succeed again.
pub(super) fn block_record_writes(root: &std::path::Path) -> std::path::PathBuf {
    let staging =
        crate::promoted_lineage::atomic_staging_path(&crate::adopted_lineage::record_path(root));
    std::fs::create_dir_all(&staging).expect("block record writes");
    staging
}

/// #4474: the write blocker fails every record write but leaves the record
/// readable, absent or present, so a test of an UNWRITABLE record does not
/// also exercise the unreadable-record fail-closed paths.
#[test]
fn blocked_record_writes_keep_the_record_readable() {
    let root = tempfile::tempdir().expect("tempdir");
    let staging = block_record_writes(root.path());
    assert!(crate::adopted_lineage::record_adoption(root.path(), 1, 0, 99, 3).is_err());
    assert_eq!(crate::adopted_lineage::read_record(root.path()), Ok(None));
    std::fs::remove_dir(&staging).expect("unblock");
    crate::adopted_lineage::record_adoption(root.path(), 1, 0, 99, 3).expect("writable");
    let staging = block_record_writes(root.path());
    assert!(crate::adopted_lineage::record_adoption(root.path(), 1, 0, 100, 3).is_err());
    let kept = crate::adopted_lineage::read_record(root.path())
        .expect("readable")
        .expect("recorded");
    assert_eq!(kept.of(0).map(|r| r.epoch), Some(99));
    std::fs::remove_dir(&staging).expect("unblock");
}

/// #3704 review: a leader-durable shutdown recovery that installs a fresh
/// receiver while an observer-led adoption is pending must not complete the
/// adoption unless its record is saved. Red before the fix: the recovery
/// cleared the mark, and the duplicate announcement then acknowledged the
/// adoption with no record on disk and the old voting log kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_recovery_never_completes_an_unrecorded_adoption() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::LeaderDurable).await;
    let node = &nodes[1];
    let p = followed_partition(node);
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    // Every record write fails; the (absent) record stays readable (#4474).
    let blocked = block_record_writes(root.path());
    let leader = u64::from(OBSERVER);
    assert!(
        !node.handle_promotion(p, 99, leader).await,
        "an unrecorded adoption is not acknowledged"
    );
    assert!(node.promotion_adoption_pending(p));

    node.raft_registry()
        .get(p)
        .expect("hosted")
        .raft
        .shutdown()
        .await
        .ok();
    assert!(
        node.recover_shutdown_partition(p).await,
        "the recovery installs a fresh receiver"
    );
    assert!(
        node.promotion_adoption_pending(p),
        "the recovery completes no adoption whose record is unsaved"
    );
    assert!(
        !node.handle_promotion(p, 99, leader).await,
        "a duplicate announcement must not acknowledge the unrecorded adoption"
    );
    assert!(node.promotion_adoption_pending(p));

    std::fs::remove_dir(&blocked).expect("writable again");
    assert!(
        node.handle_promotion(p, 99, leader).await,
        "the retried write lets the adoption be acknowledged"
    );
    assert!(!node.promotion_adoption_pending(p));
    let saved = crate::adopted_lineage::read_record(root.path())
        .expect("readable")
        .expect("recorded");
    assert_eq!(
        saved.of(p),
        Some(crate::adopted_lineage::AdoptedPartition {
            partition: p,
            epoch: 99,
            leader,
            handoff_reserved: false,
            handoff_preparing: false,
            handoff_offered: None,
        })
    );
    shutdown_cluster(&nodes, handles).await;
}

/// #3704 review: once lineage A is adopted, a failed record of a newer
/// adoption B followed by shutdown recovery must keep A pinned, so a
/// re-announcement of B persists it before acknowledging. Red before the
/// fix: the recovery pinned the unrecorded B and the re-announcement took
/// the completed-adoption fast path, acknowledging B with only A on disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recovery_keeps_the_completed_pin_over_an_unrecorded_newer_adoption() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::LeaderDurable).await;
    let node = &nodes[1];
    let p = followed_partition(node);
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    let leader = u64::from(OBSERVER);
    assert!(node.handle_promotion(p, 99, leader).await, "A is adopted");
    assert_eq!(node.receiver_adopted_for(p), Some((99, leader)));

    // Make the record unwritable; it stays readable, naming A (#4474).
    let blocked = block_record_writes(root.path());
    assert!(
        !node.handle_promotion(p, 100, leader).await,
        "an unrecorded adoption of B is not acknowledged"
    );
    assert!(node.promotion_adoption_pending(p));

    node.raft_registry()
        .get(p)
        .expect("hosted")
        .raft
        .shutdown()
        .await
        .ok();
    assert!(node.recover_shutdown_partition(p).await);
    assert_eq!(
        node.receiver_adopted_for(p),
        Some((99, leader)),
        "the recovery keeps the last completed adoption pinned"
    );
    assert!(
        !node.handle_promotion(p, 100, leader).await,
        "a re-announcement of B must not acknowledge it unrecorded"
    );
    assert!(node.promotion_adoption_pending(p));

    std::fs::remove_dir(&blocked).expect("writable again");
    assert!(node.handle_promotion(p, 100, leader).await);
    assert!(!node.promotion_adoption_pending(p));
    let saved = crate::adopted_lineage::read_record(root.path())
        .expect("readable")
        .expect("recorded");
    assert_eq!(saved.of(p).map(|r| r.epoch), Some(100));
    shutdown_cluster(&nodes, handles).await;
}

/// #4312: a returning voter whose FIRST adoption of a promoted observer's
/// lineage cannot be recorded keeps its old core hosted, unpinned. That
/// core must be stopped and fenced: old-lineage Vote/AppendEntries are refused (so it
/// cannot help an old leader commit beside the promoted lineage) and no
/// file is deleted, until the record persists. Red before the fix: the
/// guard was unpinned and admitted the original leader.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unrecorded_first_adoption_fences_the_old_lineage() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::Quorum).await;
    let node = &nodes[1];
    let p = followed_partition(node);
    let original = leader_view(&nodes[0], p).expect("original leader");
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    let blocked = block_record_writes(root.path());
    let promoted = u64::from(OBSERVER);
    assert!(
        !node.handle_promotion(p, 99, promoted).await,
        "an unrecorded adoption is not acknowledged"
    );
    assert!(node.promotion_adoption_pending(p));
    assert_eq!(node.receiver_adopted_for(p), None, "no completed pin");
    let part = node.raft_registry().get(p).expect("old core still hosted");
    let term = 1_000;
    assert!(
        node.refuse_unadopted_raft_sender(p, &part, &vote_from(original, term))
            .await
            .is_err(),
        "an old-lineage Vote is refused"
    );
    assert!(
        node.refuse_unadopted_raft_sender(p, &part, &append_from(original, term))
            .await
            .is_err(),
        "an old-lineage AppendEntries is refused"
    );
    assert!(
        node.refuse_unadopted_raft_sender(p, &part, &vote_from(promoted, term))
            .await
            .is_ok(),
        "the adopted leader is admitted"
    );

    assert_old_core_is_inert(node, p).await;

    std::fs::remove_dir(&blocked).expect("writable again");
    assert!(
        node.handle_promotion(p, 99, promoted).await,
        "the retried write lets the adoption be acknowledged"
    );
    assert!(!node.promotion_adoption_pending(p));
    let part = node.raft_registry().get(p).expect("receiver");
    assert!(
        node.refuse_unadopted_raft_sender(p, &part, &vote_from(original, term))
            .await
            .is_err(),
        "the original leader stays refused once adopted"
    );
    for q in 0..3u64 {
        if let Some(part) = node.raft_registry().get(q) {
            part.raft.shutdown().await.ok();
        }
    }
    shutdown_cluster(&nodes, handles).await;
}

/// Asserts that `node`'s installed core of `p` is stopped for good (#4312): it
/// can neither campaign, answer an RPC, nor propose.
async fn assert_old_core_is_inert(node: &ServerImpl, p: u64) {
    let part = node.raft_registry().get(p).expect("hosted");
    assert!(part.is_suspended());
    assert!(part.is_shutdown());
    assert!(
        part.raft.trigger().elect(false).await.is_err(),
        "no election"
    );
    assert!(
        matches!(
            part.propose_result(nanobpmn_engine_core::Command::cancel_instance(1), 1)
                .await,
            Err(crate::raft::ProposeError::Leader)
        ),
        "an internal proposal is refused"
    );
}

/// #4312 review: an old-lineage AppendEntries admitted BEFORE the promotion
/// arrived, and still waiting in the core when the adoption stops it, is never
/// acknowledged: the old leader would count this voter towards its quorum. Red
/// before the fix: the RPC ran after the failed record write and succeeded.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_admitted_before_the_adoption_is_not_acknowledged_after_it() {
    an_rpc_admitted_before_the_adoption_is_not_acknowledged(|sender, _| append_from(sender, 1_000))
        .await;
}

/// #4312: the same for a Vote whose candidate has this voter's whole log: the
/// old lineage would count it towards an election.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vote_admitted_before_the_adoption_is_not_granted_after_it() {
    an_rpc_admitted_before_the_adoption_is_not_acknowledged(|sender, last_log| {
        crate::raft_net::RaftRpcRequest::Vote(openraft::raft::VoteRequest::new(
            openraft::Vote::new(1_000, sender),
            last_log,
        ))
    })
    .await;
}

async fn an_rpc_admitted_before_the_adoption_is_not_acknowledged(
    request: impl FnOnce(u64, Option<crate::oraft::LogId>) -> crate::raft_net::RaftRpcRequest,
) {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::Quorum).await;
    let node = &nodes[1];
    let p = followed_partition(node);
    let original = leader_view(&nodes[0], p).expect("original leader");
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    let _blocked = block_record_writes(root.path());

    // Park the core, so the admitted RPC waits in its membership read.
    let part = node.raft_registry().get(p).expect("hosted");
    let (unpark, parked) = std::sync::mpsc::channel::<()>();
    let (entered_tx, entered) = tokio::sync::oneshot::channel::<()>();
    part.raft
        .external_request(move |_| {
            // `block_in_place` hands this worker's queued tasks to another one.
            tokio::task::block_in_place(|| {
                let _ = entered_tx.send(());
                let _ = parked.recv();
            });
        })
        .await
        .expect("a running core");
    entered.await.expect("the core is parked");
    let receiving = node.clone();
    let request = request(original, part.raft.metrics().borrow_watched().last_applied);
    let rpc = tokio::spawn(async move { dispatch_to(&receiving, p, request).await });
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(!rpc.is_finished(), "the RPC was admitted and is waiting");

    let adopting = node.clone();
    let adoption =
        tokio::spawn(async move { adopting.handle_promotion(p, 99, u64::from(OBSERVER)).await });
    assert!(
        eventually(|| part.is_suspended()).await,
        "the adoption suspends the old core"
    );
    let _ = unpark.send(());
    assert!(!adoption.await.expect("join"), "the record is unwritable");
    let reply = rpc.await.expect("join");
    assert!(reply.is_err(), "acknowledged the old leader: {reply:?}");
    shutdown_cluster(&nodes, handles).await;
}

/// #4701: the same for an InstallSnapshot, which the receiver installs before
/// the adoption arrives. Its answer then waits in the snapshot feature sync, on
/// ANOTHER partition's stalled engine probe, while the adoption suspends the
/// member: the abandoned lineage's leader must not get an acknowledgement. Red
/// when `dispatch_raft_rpc` checks the suspension before that sync only.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_installed_before_the_adoption_is_not_acknowledged_after_it() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::Quorum).await;
    let node = &nodes[1];
    // Node 1 follows partition 2; the feature sync probes partition 0 first.
    let p = 2;
    let original = leader_view(&nodes[0], p).expect("original leader");
    assert_ne!(original, 1, "node 1 follows partition {p}");
    let leader = &nodes[usize::try_from(original).expect("node id")];
    let leader0 = leader_view(&nodes[0], 0).expect("leader of partition 0");
    deploy_obs(&nodes[usize::try_from(leader0).expect("node id")]).await;
    create_obs_on(leader, p).await;
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    let _blocked = block_record_writes(root.path());

    // Node 1 misses a write, so the leader's snapshot is news to it.
    for other in [0u32, 2, OBSERVER] {
        node.peers.fail_node(other).await;
        nodes[other as usize].peers.fail_node(1).await;
    }
    create_obs_on(leader, p).await;
    let sending = leader.raft_registry().get(p).expect("leader hosts p");
    let covered = sending.raft.metrics().borrow_watched().last_applied;
    sending.raft.trigger().snapshot().await.expect("snapshot");
    assert!(
        eventually(|| sending.raft.metrics().borrow_watched().snapshot >= covered).await,
        "the leader built its snapshot"
    );
    let mut snapshot = sending
        .raft
        .get_snapshot()
        .await
        .expect("get snapshot")
        .expect("a snapshot");
    let mut data = Vec::new();
    tokio::io::AsyncReadExt::read_to_end(&mut snapshot.snapshot, &mut data)
        .await
        .expect("snapshot body");
    let covered = snapshot.meta.last_log_id;
    let part = node.raft_registry().get(p).expect("hosted");
    assert!(
        part.raft.metrics().borrow_watched().last_applied < covered,
        "node 1 is behind the snapshot"
    );
    let request =
        crate::raft_net::RaftRpcRequest::InstallSnapshot(crate::raft_net::InstallSnapshotRequest {
            // Above every term the cut-off node 1 campaigned in.
            vote: openraft::Vote::new_committed(1_000, original),
            meta: crate::raft_net::TransferMeta::new(snapshot.meta, "transfer".into()),
            offset: 0,
            data,
            done: true,
        });

    // Dropping `release` on a failed assertion releases the engine too.
    let (release, held) = std::sync::mpsc::channel::<()>();
    let (entered_tx, entered) = tokio::sync::oneshot::channel::<()>();
    *node
        .feature_probe_hook
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = Some(Box::new(move || {
        let _ = entered_tx.send(());
        let _ = held.recv();
    }));
    let receiving = node.clone();
    let rpc = tokio::spawn(async move { dispatch_to(&receiving, p, request).await });
    entered.await.expect("a feature probe is stalled");
    assert!(
        eventually(|| part.raft.metrics().borrow_watched().last_applied >= covered).await,
        "the snapshot is installed"
    );
    assert!(!part.is_suspended(), "installed before the adoption");

    assert!(
        !node.handle_promotion(p, 99, u64::from(OBSERVER)).await,
        "the record is unwritable"
    );
    assert!(part.is_suspended(), "the adoption suspends the old core");
    assert!(!rpc.is_finished(), "the answer waits in the feature sync");
    let _ = release.send(());
    let reply = rpc.await.expect("join");
    assert!(
        matches!(&reply, Err((500, e)) if e.contains("lineage is abandoned")),
        "acknowledged the old leader: {reply:?}"
    );
    shutdown_cluster(&nodes, handles).await;
}

/// Rehosts voter 1 of `p` on a durable log (the harness boots volatile ones) and
/// waits until the leader backfilled its membership. Returns it and its directory.
async fn rehost_on_a_durable_log(
    node: &ServerImpl,
    p: u64,
) -> (Arc<crate::raft::RaftPartition>, PathBuf) {
    let volatile = node.raft_registry().get(p).expect("hosted");
    drop(volatile.retire().await.expect("retire"));
    let dir = node.raft_member_dir(p).expect("member dir");
    let durable = Arc::new(
        crate::raft::RaftPartition::bootstrap_member(
            1,
            p,
            volatile.sm_engine().clone(),
            node.raft_transport_for_start().await,
            Some(dir.clone()),
        )
        .await
        .expect("durable member"),
    );
    node.raft_registry().insert(durable.clone());
    let mut voter = false;
    for _ in 0..500 {
        voter = durable
            .raft
            .with_raft_state(|s| {
                s.membership_state
                    .committed()
                    .membership()
                    .voter_ids()
                    .any(|v| v == 1)
            })
            .await
            .expect("raft state");
        if voter {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(voter, "the leader backfilled the durable voter");
    (durable, dir)
}

/// #4312 review: a voter whose core shuts down while its adoption is
/// unrecorded must not resume its durable OLD-lineage log: the recovery leaves
/// it down with its files, until the record persists and a receiver replaces it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_recovery_never_resumes_an_unrecorded_adoptions_old_log() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::Quorum).await;
    let node = &nodes[1];
    let p = followed_partition(node);
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());

    let (durable, dir) = rehost_on_a_durable_log(node, p).await;

    let blocked = block_record_writes(root.path());
    let promoted = u64::from(OBSERVER);
    assert!(!node.handle_promotion(p, 99, promoted).await);
    assert!(durable.is_shutdown());
    assert!(
        !node.recover_shutdown_partition(p).await,
        "the abandoned lineage is not resumed"
    );
    assert!(node.promotion_adoption_pending(p));
    let kept = node.raft_registry().get(p).expect("still registered");
    assert!(Arc::ptr_eq(&kept, &durable), "no new core");
    assert!(dir.exists(), "no file was deleted");
    assert_old_core_is_inert(node, p).await;

    std::fs::remove_dir(&blocked).expect("writable again");
    assert!(node.handle_promotion(p, 99, promoted).await, "retried");
    let receiver = node.raft_registry().get(p).expect("receiver");
    assert!(!receiver.is_suspended(), "the replacement is live");
    for q in 0..3u64 {
        if let Some(part) = node.raft_registry().get(q) {
            part.raft.shutdown().await.ok();
        }
    }
    shutdown_cluster(&nodes, handles).await;
}

/// #4312 review: a promotion announced while boot constructs the core finds
/// none to suspend, so publishing the booted core suspends it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_core_booted_into_a_pending_adoption_is_suspended() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::Quorum).await;
    let node = &nodes[1];
    let p = followed_partition(node);
    for pending in [false, true] {
        let old = node.raft_registry().get(p).expect("hosted");
        old.raft.shutdown().await.ok();
        if pending {
            mark_adoption_pending(node, p);
        }
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(p), 0, None);
        let transport = node.raft_transport();
        let booted = crate::raft::RaftPartition::bootstrap_member(1, p, engine, transport, None)
            .await
            .expect("booted");
        let part = node
            .publish_booted_core(p, booted.into())
            .await
            .expect("published");
        assert_eq!(part.is_suspended(), pending);
    }
    shutdown_cluster(&nodes, handles).await;
}

fn mark_adoption_pending(node: &ServerImpl, p: u64) {
    node.promotion_epoch
        .lock()
        .expect("epoch lock")
        .insert(p, (99, u64::from(OBSERVER)));
    node.promotion_adoption_pending
        .lock()
        .expect("pending lock")
        .insert(p, 1);
}

/// Writes a durable log of `p` in `dir` whose persisted vote makes node `me`
/// the group's leader, then stops the core. `snapshot` also publishes a durable
/// snapshot, which is what makes the directory a seeded hand-off target.
async fn write_leader_log(me: u64, p: u64, dir: &std::path::Path, snapshot: bool) {
    write_leader_log_with_learner(me, p, dir, snapshot, None).await;
}

/// [`write_leader_log`] whose membership also names `learner`, so the resumed
/// leader has a peer to replicate to.
async fn write_leader_log_with_learner(
    me: u64,
    p: u64,
    dir: &std::path::Path,
    snapshot: bool,
    learner: Option<u64>,
) {
    let part = crate::raft::RaftPartition::bootstrap_member(
        me,
        p,
        DeepthiHandle::spawn(Journal::in_memory_partition(p), 0, None),
        Arc::new(crate::raft_net::LocalCluster::default()),
        Some(dir.to_path_buf()),
    )
    .await
    .expect("durable member");
    let members = [(me, openraft::BasicNode::new("local"))].into();
    part.initialize(members).await.expect("form group");
    assert!(
        part.wait_for_self_leadership(std::time::Duration::from_secs(30))
            .await
            .expect("raft core running")
    );
    if let Some(learner) = learner {
        part.add_learner(learner, openraft::BasicNode::new("learner"))
            .await
            .expect("the learner joins");
    }
    if snapshot {
        part.compact_to_applied(30_000).await.expect("snapshot");
    }
    part.crash().await.expect("stopped");
}

/// Every file under `dir` with its content.
fn dir_contents(dir: &std::path::Path) -> std::collections::BTreeMap<std::path::PathBuf, Vec<u8>> {
    let mut files = std::collections::BTreeMap::new();
    for entry in std::fs::read_dir(dir).expect("read dir") {
        let path = entry.expect("entry").path();
        if path.is_dir() {
            files.extend(dir_contents(&path));
        } else {
            files.insert(path.clone(), std::fs::read(&path).expect("read file"));
        }
    }
    files
}

/// #4312 review: the legacy-owner cutover returns its core still held, so its
/// persisted leader sends nothing before publication decides whether an
/// adoption suspends it. Red before the fix: the cutover released it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_legacy_owner_core_replicates_only_once_published() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::Quorum).await;
    let node = &nodes[1];
    let p = followed_partition(node);
    for pending in [false, true] {
        let root = tempfile::tempdir().expect("tempdir");
        let dir = root.path().join(format!("p{p}"));
        write_leader_log(1, p, &dir, false).await;
        let part = crate::promoted_lineage_server::host_legacy_partition_owner(
            1,
            p,
            DeepthiHandle::spawn(Journal::in_memory_partition(p), 0, None),
            Arc::new(crate::raft_net::LocalCluster::default()),
            dir,
            None,
        )
        .await
        .expect("hosted");
        assert!(!part.outbound_released(), "held until published");
        if let Some(old) = node.raft_registry().get(p) {
            old.raft.shutdown().await.ok();
        }
        if pending {
            mark_adoption_pending(node, p);
        }
        let part = node.publish_booted_core(p, part).await.expect("published");
        assert_eq!(part.is_suspended(), pending);
        assert_eq!(part.outbound_released(), !pending);
        part.raft.shutdown().await.ok();
    }
    shutdown_cluster(&nodes, handles).await;
}

/// #4312: boot does not count a core that stopped before its release as hosted,
/// and bars the post-recovery GC sweep: its replay may be incomplete.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_core_that_stops_before_its_release_bars_the_gc_sweep() {
    for stopped in [false, true] {
        let node = unbooted_voter();
        let p = node.engine.topology().local_partitions()[0];
        let root = tempfile::tempdir().expect("tempdir");
        let dir = root.path().join(format!("p{p}"));
        let me = u64::from(node.engine.topology().node_id);
        write_leader_log(me, p, &dir, false).await;
        let part = crate::promoted_lineage_server::host_legacy_partition_owner(
            me,
            p,
            DeepthiHandle::spawn(Journal::in_memory_partition(p), 0, None),
            Arc::new(crate::raft_net::LocalCluster::default()),
            dir,
            None,
        )
        .await
        .expect("hosted");
        if stopped {
            part.raft.shutdown().await.expect("the core stops");
        }
        assert_eq!(node.publish_booted_or_bar_gc(p, part).await, !stopped);
        assert_eq!(node.gc_recovery_incomplete.load(Ordering::Relaxed), stopped);
        shutdown_members(&node).await;
    }
}

/// #4312 review: a promoted lineage whose core stops between its validation
/// and the release of its replication is not resumed. The error reaches boot,
/// which refuses to start: shutdown recovery never rebuilds a promoted
/// observer's lineage. Red before the fix: the failed release was only logged,
/// and the partition was reported as resumed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_promoted_lineage_that_stops_before_its_release_is_not_resumed() {
    const P: u64 = 0;
    let root = tempfile::tempdir().expect("tempdir");
    let restarted = restart_with_snapshot_only_requirement(root.path(), P, None).await;
    let epoch = crate::promoted_lineage::read_marker(root.path())
        .expect("readable marker")
        .expect("committed marker")
        .epoch_of(P)
        .expect("marked partition");
    let engine = restarted.replica_engine_for(P).await.expect("engine");
    let part = restarted
        .host_promoted_lineage(P, epoch, engine, restarted.raft_transport())
        .await
        .expect("the lineage is valid");
    part.raft.shutdown().await.expect("the core stops");

    let resumed = restarted.publish_resumed_lineage(P, epoch, part).await;
    assert!(
        resumed
            .as_ref()
            .is_err_and(|e| e.contains("cannot release replication")),
        "{resumed:?}"
    );
    shutdown_members(&restarted).await;
}

/// Set in the child process that runs the durable boot below: the data
/// directory is a process-wide environment variable.
const PENDING_BOOT_CHILD: &str = "NANO_TEST_PENDING_ADOPTION_BOOT";

/// #4312 review: a durable boot with an adoption already pending starts no
/// core on the abandoned lineage, whether the log is a followed partition's or
/// the owner's legacy one, and touches no file; the re-announcement hosts the
/// receiver. Red before the fix: both logs' persisted leaders were started.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_durable_boot_starts_no_core_while_an_adoption_is_pending() {
    if std::env::var_os(PENDING_BOOT_CHILD).is_none() {
        let data = tempfile::tempdir().expect("tempdir");
        let status = std::process::Command::new(std::env::current_exe().expect("test binary path"))
            .args([
                "clustered_startup_tests::observer_rf3::\
                 a_durable_boot_starts_no_core_while_an_adoption_is_pending",
                "--exact",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(PENDING_BOOT_CHILD, "1")
            .env("NANOBPMN_DATA_DIR", data.path())
            .status()
            .expect("spawn the durable-boot child process");
        assert!(status.success(), "the durable boot (child process) failed");
        return;
    }
    let node = unbooted_voter();
    let owned = node.engine.topology().local_partitions()[0];
    let followed = followed_partition(&node);
    let root = PathBuf::from(std::env::var_os("NANOBPMN_DATA_DIR").expect("data dir"));
    set_promotion_root(&node, &root);

    // The owned log stays unmarked, so boot takes the legacy-owner cutover.
    let mut before = Vec::new();
    for p in [owned, followed] {
        let dir = crate::raft_log_dir_for(p).expect("durable");
        write_leader_log(1, p, &dir, false).await;
        if p == followed {
            crate::write_deploy_raft_log_marker(&dir).expect("marker");
        }
        before.push((p, dir_contents(&dir), dir));
    }
    let blocked = block_record_writes(&root);
    let promoted = u64::from(OBSERVER);
    for p in [owned, followed] {
        assert!(!node.handle_promotion(p, 99, promoted).await, "unrecorded");
        assert!(node.peer_adoption_pending(p));
    }

    boot_restarted(&node).await;
    for (p, contents, dir) in &before {
        assert!(
            node.raft_registry().get(*p).is_none(),
            "p{p} is not hosted from the abandoned lineage"
        );
        assert_eq!(&dir_contents(dir), contents, "p{p}'s log is untouched");
    }
    let third = (0..3u64)
        .find(|p| *p != owned && *p != followed)
        .expect("third partition");
    assert!(
        node.raft_registry().get(third).is_some(),
        "a partition without a pending adoption boots"
    );

    std::fs::remove_dir(&blocked).expect("writable again");
    for p in [owned, followed] {
        assert!(node.handle_promotion(p, 99, promoted).await, "retried");
        let receiver = node.raft_registry().get(p).expect("receiver");
        assert!(!receiver.is_suspended() && !receiver.is_shutdown());
    }
    shutdown_cluster(std::slice::from_ref(&node), Vec::new()).await;
}

/// The served observer cluster with only voter 1 booting, held at its settle
/// barrier: its cores are hosted and no group is formed. Healing node 0
/// (`peers.heal_node`) ends the barrier. Returns voter 1's owned partition and
/// its core, too.
async fn voter_at_the_settle_barrier(
    mode: ReplicationMode,
) -> (
    Vec<ServerImpl>,
    Vec<tokio::task::JoinHandle<()>>,
    tokio::task::JoinHandle<()>,
    u64,
    Arc<crate::raft::RaftPartition>,
) {
    let (nodes, _peers, handles) = serve_observer_cluster(mode).await;
    let node = nodes[1].clone();
    let p = node.engine.topology().local_partitions()[0];
    node.peers.fail_node(0).await;
    let booting = node.clone();
    let boot = tokio::spawn(async move { booting.raft_bootstrap().await });
    assert!(
        eventually(|| (0..3).all(|q| node.raft_registry().get(q).is_some())).await,
        "every member is hosted before the barrier"
    );
    let owned = node.raft_registry().get(p).expect("hosted");
    assert_eq!(voters_of(&node, p), Vec::<u64>::new(), "not formed yet");
    (nodes, handles, boot, p, owned)
}

/// Waits until `waiters` tasks queue on `p`'s rebuild lock, which the caller
/// holds. Each of them, the caller's guard, the map and this probe own one
/// reference to the lock.
async fn queued_on_rebuild_lock(node: &ServerImpl, p: u64, waiters: usize) -> bool {
    eventually(|| Arc::strong_count(&node.partition_rebuild_lock(p)) == waiters + 3).await
}

/// #4279: the owner acknowledges an observer's promotion while its boot waits
/// at the settle barrier, after boot read the adoption record. Boot must not
/// then form the original group on the receiver that adoption installed: in
/// leader-durable mode it would lead alongside the promoted observer.
///
/// `racing`: the adoption is still queued on the rebuild lock when the barrier
/// ends, so only a check made under that lock sees it. Red before the fix:
/// boot formed the group without the lock.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_adoption_during_the_settle_barrier_never_forms_the_original_group() {
    let promoted = u64::from(OBSERVER);
    for (mode, racing) in [
        (ReplicationMode::LeaderDurable, false),
        (ReplicationMode::LeaderDurable, true),
        (ReplicationMode::Quorum, false),
        (ReplicationMode::Quorum, true),
    ] {
        let case = format!("{mode:?}, racing {racing}");
        let (nodes, handles, boot, p, old) = voter_at_the_settle_barrier(mode).await;
        let node = &nodes[1];
        if racing {
            let guard = node.partition_rebuild_lock(p).lock_owned().await;
            let adopting = node.clone();
            let adoption =
                tokio::spawn(async move { adopting.handle_promotion(p, 99, promoted).await });
            assert!(queued_on_rebuild_lock(node, p, 1).await, "{case}");
            node.peers.heal_node(0).await;
            let waits = queued_on_rebuild_lock(node, p, 2).await;
            assert_eq!(
                voters_of(node, p),
                Vec::<u64>::new(),
                "the group was formed outside the rebuild lock ({case})"
            );
            assert!(waits, "forming waits for the rebuild lock ({case})");
            drop(guard);
            assert!(adoption.await.expect("adopts"), "acknowledged ({case})");
        } else {
            assert!(node.handle_promotion(p, 99, promoted).await, "{case}");
            node.peers.heal_node(0).await;
        }
        tokio::time::timeout(std::time::Duration::from_secs(90), boot)
            .await
            .expect("boots")
            .expect("boot does not panic");

        let receiver = node.raft_registry().get(p).expect("receiver");
        assert!(!Arc::ptr_eq(&receiver, &old), "{case}");
        assert!(!receiver.is_shutdown(), "{case}");
        assert!(
            !receiver.raft.is_initialized().await.expect("running"),
            "the adopted receiver was initialised with the original voters ({case})"
        );
        assert_eq!(leader_view(node, p), None, "{case}");
        shutdown_cluster(&nodes, handles).await;
    }
}

/// #4279: a core that stopped before its group was formed is replaced by
/// shutdown recovery. Boot must neither retry the dead core for ever nor form
/// the group on the replacement, which recovery may have built as an empty
/// receiver of a peer's group.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn boot_does_not_form_a_group_on_a_replaced_core() {
    let (nodes, handles, boot, p, old) =
        voter_at_the_settle_barrier(ReplicationMode::LeaderDurable).await;
    let node = &nodes[1];
    old.raft.shutdown().await.expect("stops");
    let guard = node.partition_rebuild_lock(p).lock_owned().await;
    node.peers.heal_node(0).await;
    assert!(queued_on_rebuild_lock(node, p, 1).await, "boot is forming");
    // The lock is fair: boot selects the stopped core before recovery runs.
    let recovering = node.clone();
    let recovery = tokio::spawn(async move { recovering.recover_shutdown_partition(p).await });
    assert!(queued_on_rebuild_lock(node, p, 2).await, "recovery queues");
    drop(guard);
    assert!(recovery.await.expect("recovers"), "the core is replaced");
    tokio::time::timeout(std::time::Duration::from_secs(60), boot)
        .await
        .expect("boot does not wait for a core that is gone")
        .expect("boot does not panic");
    let replacement = node.raft_registry().get(p).expect("replacement");
    assert!(!Arc::ptr_eq(&replacement, &old));
    assert!(!replacement.raft.is_initialized().await.expect("running"));
    shutdown_cluster(&nodes, handles).await;
}

/// Voter 1 of the observer cluster before its Raft bootstrap: it hosts no core.
fn unbooted_voter() -> ServerImpl {
    let topology = cluster::Topology::genesis(cluster::ClusterSettings {
        node_id: 1,
        peers: vec!["http://127.0.0.1:9".to_string(); 4],
        num_partitions: 3,
        replication_factor: 3,
        observers: vec![OBSERVER],
    });
    let journals: Vec<Journal> = topology
        .local_partitions()
        .iter()
        .map(|p| Journal::in_memory_partition(*p))
        .collect();
    build_server_in_memory(journals, topology)
}

/// #4312 review: boot read an adoption record, then a NEWER adoption could not
/// be recorded before the recorded lineage was hosted. That lineage is
/// abandoned too, so boot starts no core on it, whether it is a plain adoption
/// or a reserved hand-off whose seeded voting log would be resumed, and touches
/// no file; the re-announcement hosts the receiver. Red before the fix: both
/// were hosted. A leftover mark for exactly the recorded lineage is not newer:
/// the recorded lineage is hosted and the mark cleared.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recorded_adoption_is_not_hosted_under_a_newer_pending_one() {
    let (recorded_epoch, incumbent) = (50, 0);
    let promoted = u64::from(OBSERVER);
    for (reserved, newer) in [(true, true), (false, true), (true, false), (false, false)] {
        let case = format!("reserved {reserved}, newer {newer}");
        let node = unbooted_voter();
        let p = followed_partition(&node);
        let root = tempfile::tempdir().expect("tempdir");
        set_promotion_root(&node, root.path());
        crate::adopted_lineage::record_adoption(root.path(), 1, p, recorded_epoch, incumbent)
            .expect("recorded");
        if reserved {
            let from = (incumbent, recorded_epoch);
            assert!(
                crate::adopted_lineage::reserve_adoption_for_handoff(root.path(), 1, p, from, None)
                    .expect("reserved")
            );
        }
        let dir = node.raft_member_dir(p).expect("member dir");
        if reserved {
            write_leader_log(1, p, &dir, true).await;
        }
        let adopted = node.recover_adopted_lineages_at_boot(node.engine.topology())[&p];
        assert_eq!(adopted.handoff_reserved, reserved);
        let before = reserved.then(|| dir_contents(&dir));

        let blocked = block_record_writes(root.path());
        if newer {
            assert!(!node.handle_promotion(p, 99, promoted).await, "unrecorded");
        } else {
            node.promotion_adoption_pending
                .lock()
                .expect("pending lock")
                .insert(p, 1);
        }
        assert!(node.peer_adoption_pending(p), "{case}");
        let engine = node.replica_engine_for(p).await.expect("replica engine");
        let transport = Arc::new(crate::raft_net::LocalCluster::default());
        node.host_adopted_receiver(p, adopted, engine, transport)
            .await;

        if newer {
            assert!(
                node.raft_registry().get(p).is_none(),
                "the abandoned lineage is not hosted ({case})"
            );
            assert_eq!(reserved.then(|| dir_contents(&dir)), before, "{case}");
            std::fs::remove_dir(&blocked).expect("writable again");
            assert!(node.handle_promotion(p, 99, promoted).await, "retried");
        }
        assert!(!node.promotion_adoption_pending(p), "{case}");
        let receiver = node.raft_registry().get(p).expect("receiver");
        assert!(
            !receiver.is_suspended() && !receiver.is_shutdown(),
            "{case}"
        );
        shutdown_cluster(std::slice::from_ref(&node), Vec::new()).await;
    }
}

/// #4312: an accepted hand-off replaces a suspended core. Kept as the
/// receiver, it would be given the vote and never run again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handoff_replaces_a_suspended_core() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::Quorum).await;
    let node = &nodes[1];
    let p = followed_partition(node);
    let promoted = u64::from(OBSERVER);
    let old = node.raft_registry().get(p).expect("hosted");
    let fail = &node.fail_receiver_rebuild_for_test;
    fail.store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(!node.handle_promotion(p, 99, promoted).await);
    assert!(old.is_suspended());
    fail.store(false, std::sync::atomic::Ordering::SeqCst);

    node.handle_handoff_ack(p, 99, true, Some(promoted)).await;
    let receiver = node.raft_registry().get(p).expect("receiver");
    assert!(!Arc::ptr_eq(&receiver, &old), "a new receiver");
    assert!(!receiver.is_suspended());
    shutdown_cluster(&nodes, handles).await;
}

fn vote_from(sender: u64, term: u64) -> crate::raft_net::RaftRpcRequest {
    crate::raft_net::RaftRpcRequest::Vote(openraft::raft::VoteRequest::new(
        openraft::Vote::new(term, sender),
        None,
    ))
}

fn append_from(sender: u64, term: u64) -> crate::raft_net::RaftRpcRequest {
    crate::raft_net::RaftRpcRequest::AppendEntries(openraft::raft::AppendEntriesRequest {
        vote: openraft::Vote::new_committed(term, sender),
        prev_log_id: None,
        entries: Vec::new(),
        leader_commit: None,
    })
}

async fn dispatch_to(
    node: &ServerImpl,
    p: u64,
    req: crate::raft_net::RaftRpcRequest,
) -> Result<serde_json::Value, (u16, String)> {
    let (rpc, zip) = crate::raft_net::encode_request_offloaded(
        req,
        &nano_server_raft::codec_gate::CodecGate::inbound(),
    )
    .await
    .expect("encode");
    node.dispatch_raft_rpc(p, &rpc, zip).await
}

/// #3704 review: a receiver restored from its adoption record refuses Raft
/// RPCs from an original leader that never adopted the promotion, even while
/// its membership is still empty, so the old quorum cannot re-form through
/// it. A later promotion it adopts at a higher epoch is not refused. Red
/// before the fix: the empty-membership receiver accepted the old leader's
/// vote and AppendEntries.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restored_receiver_refuses_the_unadopted_original_leader() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::LeaderDurable).await;
    let node = &nodes[1];
    let p = followed_partition(node);
    let original = leader_view(&nodes[0], p).expect("original leader");
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    let promoted = u64::from(OBSERVER);
    assert!(node.handle_promotion(p, 99, promoted).await, "adopted");
    crash_members(node).await;

    let mut restarted = restart_process(node);
    restarted.replication_mode = ReplicationMode::LeaderDurable;
    set_promotion_root(&restarted, root.path());
    for n in 0..4u32 {
        restarted.peers.fail_node(n).await;
    }
    boot_restarted(&restarted).await;
    assert_eq!(voters_of(&restarted, p), Vec::<u64>::new());
    let term = 1_000;
    for req in [vote_from(original, term), append_from(original, term)] {
        let refused = dispatch_to(&restarted, p, req).await.err();
        assert!(
            refused.as_ref().is_some_and(|(_, e)| e.contains("#3704")),
            "the original leader is refused: {refused:?}"
        );
    }
    let part = restarted.raft_registry().get(p).expect("receiver");
    assert!(
        part.raft.metrics().borrow_watched().vote.leader_id().term < term,
        "the receiver never took the original leader's term (no vote, no follow)"
    );
    assert_eq!(
        voters_of(&restarted, p),
        Vec::<u64>::new(),
        "no old membership reached the receiver"
    );
    assert!(
        restarted
            .refuse_unadopted_raft_sender(p, &part, &vote_from(promoted, term))
            .await
            .is_ok(),
        "the adopted leader is accepted"
    );

    // A later, higher-epoch promotion led by another node is adopted, and
    // its leader is then accepted.
    let successor = (0..3u64)
        .find(|n| *n != 1 && *n != original)
        .expect("another voter");
    assert!(restarted.handle_promotion(p, 120, successor).await);
    let part = restarted.raft_registry().get(p).expect("receiver");
    assert!(
        restarted
            .refuse_unadopted_raft_sender(p, &part, &vote_from(successor, term))
            .await
            .is_ok(),
        "a later valid promotion is not refused"
    );
    for q in 0..3u64 {
        if let Some(part) = restarted.raft_registry().get(q) {
            part.raft.shutdown().await.ok();
        }
    }
    shutdown_cluster(&nodes, handles).await;
}

/// #3704 review: a quorum-mode voter that adopted a promoted observer's
/// lineage is a receiver of it. A shutdown before it caught up must rebuild
/// it as a FRESH receiver, pinned to the adopted lineage before it is
/// published, never resume its old voting membership. Red before the fix:
/// the recovery classified it as a quorum voter (resume the voting log, or
/// refuse without one) and the rebuilt member was not pinned.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quorum_shutdown_recovery_keeps_an_adopted_receiver_on_its_lineage() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::Quorum).await;
    let node = &nodes[1];
    let p = followed_partition(node);
    let original = leader_view(&nodes[0], p).expect("original leader");
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    let promoted = u64::from(OBSERVER);
    assert!(node.handle_promotion(p, 99, promoted).await, "adopted");
    // Simulate a restart-free loss of the in-memory pin: the durable record
    // alone must classify the node as an adopted receiver.
    node.receiver_adopted
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(&p);
    for n in 0..4u32 {
        node.peers.fail_node(n).await;
    }
    node.raft_registry()
        .get(p)
        .expect("hosted")
        .raft
        .shutdown()
        .await
        .ok();
    assert!(
        node.recover_shutdown_partition(p).await,
        "the adopted receiver is rebuilt fresh"
    );
    assert_eq!(
        voters_of(node, p),
        Vec::<u64>::new(),
        "the old voting membership is not restored"
    );
    let part = node.raft_registry().get(p).expect("receiver");
    let term = 1_000;
    assert!(
        node.refuse_unadopted_raft_sender(p, &part, &vote_from(original, term))
            .await
            .is_err(),
        "the original leader is refused"
    );
    assert!(
        node.refuse_unadopted_raft_sender(p, &part, &vote_from(promoted, term))
            .await
            .is_ok(),
        "the adopted leader is accepted"
    );
    for q in 0..3u64 {
        if let Some(part) = node.raft_registry().get(q) {
            part.raft.shutdown().await.ok();
        }
    }
    shutdown_cluster(&nodes, handles).await;
}

/// #4280: a returning voter that adopted a promoted observer's lineage and
/// later takes the partition over (the observer is lost, and the
/// leader-durable failover self-promotes it) supersedes its adoption record
/// durably before the new lineage exists, and clears the pin. A restart then
/// boots it without the adoption: it never hosts the partition as a receiver
/// of the dead lineage and never discards the new lineage's log. Red before
/// the fix: the record survived the takeover, so boot discarded the log the
/// node was leading from and re-hosted it as a receiver of the lost observer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_takeover_supersedes_the_adoption_and_survives_a_restart() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::LeaderDurable).await;
    let node = &nodes[1];
    let p = followed_partition(node);
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    let observer = u64::from(OBSERVER);
    assert!(node.handle_promotion(p, 99, observer).await, "adopted");
    assert!(crate::adopted_lineage::is_recorded(root.path(), p));
    assert_eq!(node.receiver_adopted_for(p), Some((99, observer)));

    // The promoted observer is lost; this node is the failover successor.
    node.peers.fail_node(OBSERVER).await;
    node.promote_partition(p, 100).await;
    assert!(
        eventually(|| node.i_lead_raft(p)).await,
        "the node takes the partition over"
    );
    assert!(
        !crate::adopted_lineage::is_recorded(root.path(), p),
        "the takeover supersedes the adoption durably"
    );
    assert_eq!(node.receiver_adopted_for(p), None, "and clears the pin");
    assert!(!node.is_adopted_receiver(p));
    // The new lineage's durable state lives in the member directory.
    let new_log = crate::promoted_lineage::member_dir(root.path(), p);
    std::fs::create_dir_all(&new_log).expect("new lineage log");
    std::fs::write(new_log.join("segment"), b"new lineage").expect("entry");

    crash_members(node).await;
    let mut restarted = restart_process(node);
    restarted.replication_mode = ReplicationMode::LeaderDurable;
    set_promotion_root(&restarted, root.path());
    for n in 0..4u32 {
        restarted.peers.fail_node(n).await;
    }
    boot_restarted(&restarted).await;
    assert!(
        new_log.join("segment").exists(),
        "boot never deletes the log of the lineage the node led"
    );
    assert_eq!(restarted.receiver_adopted_for(p), None);
    assert!(
        !restarted.promotion_epoch_is(p, 99, observer),
        "the node does not follow the lost observer's lineage again"
    );
    for q in 0..3u64 {
        if let Some(part) = restarted.raft_registry().get(q) {
            part.raft.shutdown().await.ok();
        }
    }
    shutdown_cluster(&nodes, handles).await;
}

/// #4280: a record that cannot be updated refuses the takeover: the node
/// stays a pinned receiver of the adopted lineage and never leads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unsupersedable_adoption_refuses_the_takeover() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::LeaderDurable).await;
    let node = &nodes[1];
    let p = followed_partition(node);
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    let observer = u64::from(OBSERVER);
    assert!(node.handle_promotion(p, 99, observer).await, "adopted");
    let record = crate::adopted_lineage::record_path(root.path());
    std::fs::write(&record, b"{torn").expect("unreadable record");

    node.peers.fail_node(OBSERVER).await;
    node.promote_partition(p, 100).await;
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert!(!node.i_lead_raft(p), "no leadership without the supersede");
    assert_eq!(node.receiver_adopted_for(p), Some((99, observer)));
    assert!(node.reserve_handoff_epoch(p, 100, Some(0)).is_err());
    assert_eq!(node.receiver_adopted_for(p), Some((99, observer)));
    shutdown_cluster(&nodes, handles).await;
}

/// #4280: a reclaim hand-off reservation supersedes the adoption record
/// before the vote can move, but KEEPS the sender pin while the receiver's
/// membership is still empty, so the original leader cannot populate it
/// before the transfer (#4280 review; red before: the reservation cleared
/// the pin and the original leader was admitted). Once the transfer names
/// this node a voter the pin is released, and a later Raft core shutdown
/// resumes the node as a voter of its own lineage instead of installing an
/// empty receiver of the adopted one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reclaim_supersedes_the_adoption_before_a_core_shutdown() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::LeaderDurable).await;
    let node = &nodes[1];
    let p = followed_partition(node);
    let original = leader_view(&nodes[0], p).expect("original leader");
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    let observer = u64::from(OBSERVER);
    assert!(node.handle_promotion(p, 99, observer).await, "adopted");
    assert!(node.is_adopted_receiver(p));

    node.reserve_handoff_epoch(p, 100, Some(observer))
        .expect("the reservation fences the adoption");
    let reserved = crate::adopted_lineage::read_record(root.path())
        .expect("readable")
        .and_then(|r| r.of(p))
        .expect("the reserved adoption is still recorded durably");
    assert!(reserved.handoff_reserved, "durable hand-off fence");
    assert!(
        node.is_adopted_receiver(p),
        "a crash now restarts a receiver"
    );
    assert_eq!(
        node.receiver_adopted_for(p),
        Some((99, observer)),
        "the pin stays until this node is a voter"
    );
    let receiver = node.raft_registry().get(p).expect("receiver");
    assert!(
        node.refuse_unadopted_raft_sender(p, &receiver, &vote_from(original, 1_000))
            .await
            .is_err(),
        "the original leader cannot populate the empty receiver"
    );

    // #4490: hold the rebuild lock of `p` across the transfer, exactly as
    // an inbound RPC does around its pin release. A live inbound RPC that
    // evaluated the pin BEFORE the commit (and so kept it) would otherwise
    // still hold the lock when this test asks, and the inbound path's
    // non-waiting `try_lock` then leaves the pin for the next RPC (see
    // `a_busy_rebuild_lock_leaves_the_pin_for_the_next_rpc`).
    let rebuild = node.partition_rebuild_lock(p).lock_owned().await;
    // The incumbent's vote transfer names this node a voter.
    let me = 1u64;
    let mut members = std::collections::BTreeMap::new();
    members.insert(me, openraft::BasicNode::new(String::new()));
    receiver.initialize(members).await.expect("voting role");
    // The pin release reads the COMMITTED membership: wait for the commit,
    // not only for the effective membership to name this node (#4303: under
    // load the check otherwise ran before the membership entry applied).
    // OpenRaft commits the membership state when the commit index passes
    // it, before apply, so applied metrics imply the core's committed view.
    assert!(
        eventually(|| node.raft_registry().get(p).is_some_and(|r| {
            let m = r.raft.metrics().borrow_watched().clone();
            m.membership_config
                .membership()
                .voter_ids()
                .any(|v| v == me)
                && crate::promoted_lineage_server::membership_provably_committed(
                    m.membership_config.log_id().as_ref().map(|l| l.index),
                    m.last_applied.as_ref().map(|l| l.index),
                )
        }))
        .await
    );
    assert_eq!(
        crate::promoted_lineage_server::voting_role_evidence(&receiver, me).await,
        Some(true),
        "applied metrics imply the committed voting role (#4490)"
    );
    assert!(node.release_adoption_pin_locked(p, &receiver).await);
    drop(rebuild);
    assert!(
        node.refuse_unadopted_raft_sender(p, &receiver, &vote_from(observer, 1_000))
            .await
            .is_ok()
    );
    assert_eq!(
        node.receiver_adopted_for(p),
        None,
        "the voting role releases the pin"
    );
    assert!(!node.is_adopted_receiver(p), "the voter is not a receiver");
    assert!(
        !crate::adopted_lineage::is_recorded(root.path(), p),
        "the voting role retires the reserved entry"
    );

    receiver.raft.shutdown().await.ok();
    // #4280 review: this node is the sole voter of a partition it does not
    // own, on a volatile receiver log. Recovery must neither rebuild it as
    // an empty receiver (dropping the group's voter) nor resume an empty
    // durable log: it leaves the partition down.
    assert!(!node.recover_shutdown_partition(p).await);
    assert!(
        node.raft_registry().get(p).is_some_and(|c| c.is_shutdown()),
        "the voter is not replaced by an empty receiver"
    );
    assert!(!node.is_adopted_receiver(p));
    assert_eq!(node.receiver_adopted_for(p), None, "no adopted pin returns");
    shutdown_cluster(&nodes, handles).await;
}

/// #4280 review: the leader-durable sole-voter election runs under the
/// rebuild lock and revalidates the installed core. A newer adoption
/// installed after the sole-voter check replaces the core, so the stale
/// check retires neither the new adoption record nor its sender pin. Red
/// before the fix: the shortcut superseded the newer adoption and cleared
/// its pin while electing on the retired core.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stale_sole_voter_check_never_retires_a_newer_adoption() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::LeaderDurable).await;
    let node = &nodes[1];
    let p = followed_partition(node);
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    let observer = u64::from(OBSERVER);
    node.peers.fail_node(OBSERVER).await;
    node.promote_partition(p, 100).await;
    assert!(eventually(|| node.i_lead_raft(p)).await, "sole voter");
    let stale = node.raft_registry().get(p).expect("sole-voter core");
    assert!(crate::promoted_lineage_server::is_live_sole_voter(
        &stale, 1
    ));

    // A newer promotion is adopted between the check and the election.
    assert!(node.handle_promotion(p, 200, observer).await, "adopted");
    assert!(crate::adopted_lineage::is_recorded(root.path(), p));
    assert_eq!(node.elect_sole_voter_core(p, &stale).await, Some(false));
    assert!(
        crate::adopted_lineage::is_recorded(root.path(), p),
        "the newer adoption record stands"
    );
    assert_eq!(node.receiver_adopted_for(p), Some((200, observer)));
    shutdown_cluster(&nodes, handles).await;
}

/// #4280 review: a delayed accepted hand-off ack from an earlier incumbent
/// (another node, or an epoch older than the adoption) never retires the
/// newer adoption: the record and the sender-fencing pin stay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stale_handoff_ack_keeps_the_newer_adoption() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::LeaderDurable).await;
    let node = &nodes[1];
    let p = followed_partition(node);
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    let observer = u64::from(OBSERVER);
    assert!(node.handle_promotion(p, 99, observer).await, "adopted");

    let other = (0..4u64).find(|n| *n != observer && *n != 1).expect("peer");
    assert!(node.reserve_handoff_epoch(p, 100, Some(other)).is_err());
    assert!(node.reserve_handoff_epoch(p, 50, Some(observer)).is_err());
    assert!(node.reserve_handoff_epoch(p, 100, None).is_err());
    assert!(crate::adopted_lineage::is_recorded(root.path(), p));
    assert_eq!(node.receiver_adopted_for(p), Some((99, observer)));
    shutdown_cluster(&nodes, handles).await;
}

/// #4280 review: a reservation that cannot be made durable (an unreadable
/// formed-epoch marker) fails before the adoption is retired, so the node
/// keeps its durable receiver role and its inbound lineage fence.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_reservation_keeps_the_adoption() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::LeaderDurable).await;
    let node = &nodes[1];
    let p = followed_partition(node);
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    let observer = u64::from(OBSERVER);
    assert!(node.handle_promotion(p, 99, observer).await, "adopted");
    let marker = node.formed_epoch_marker(p).expect("marker path");
    std::fs::create_dir_all(marker.parent().expect("parent")).expect("member dir");
    std::fs::write(&marker, b"not an epoch").expect("unreadable marker");

    assert!(node.reserve_handoff_epoch(p, 100, Some(observer)).is_err());
    assert!(crate::adopted_lineage::is_recorded(root.path(), p));
    assert_eq!(node.receiver_adopted_for(p), Some((99, observer)));
    assert!(node.is_adopted_receiver(p));
    shutdown_cluster(&nodes, handles).await;
}

/// #4280 review: a hand-off completion whose adoption retirement fails (an
/// unreadable record) never lets the transferred voter accept a write:
/// proposals are held from the reservation on, the completion reports
/// failure, and the core is shut down so the recovery supervisor retries
/// the retirement. Recovery leaves the partition down while the record is
/// unreadable, and never discards anything. Red before the fix: an
/// unreadable record counted as a successful retirement and the core kept
/// running, free to be elected automatically.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_retirement_after_the_transfer_never_serves() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::LeaderDurable).await;
    let node = &nodes[1];
    let p = followed_partition(node);
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    let observer = u64::from(OBSERVER);
    assert!(node.handle_promotion(p, 99, observer).await, "adopted");
    node.reserve_handoff_epoch(p, 100, Some(observer))
        .expect("reserved");
    let receiver = node.raft_registry().get(p).expect("receiver");
    assert!(receiver.proposals_held(), "held before the vote moves");
    // #4492: make the record unreadable BEFORE the voting role can commit.
    // Written after it, an inbound RPC from the live cluster could retire
    // the readable reserved entry and release the pin first
    // (`refuse_unadopted_raft_sender` -> `release_adoption_pin_once_voter`),
    // leaving the completion nothing to fail on (see
    // `an_inbound_rpc_after_the_commit_retires_the_reservation_first`).
    std::fs::write(
        crate::adopted_lineage::record_path(root.path()),
        b"{not json",
    )
    .expect("unreadable record");
    let me = 1u64;
    let mut members = std::collections::BTreeMap::new();
    members.insert(me, openraft::BasicNode::new(String::new()));
    receiver.initialize(members).await.expect("voting role");
    // #4492: wait for the COMMITTED voting role, the evidence the
    // retirement reads (`voting_role_evidence`). The metrics membership is
    // the effective one and shows the voter before it commits; under load
    // the retirement then found no committed role and (correctly) kept the
    // pin, reporting success.
    let mut committed = false;
    for _ in 0..500 {
        if crate::promoted_lineage_server::voting_role_evidence(&receiver, me).await == Some(true) {
            committed = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(committed, "the voting role commits");
    // Force the interleaving that raced: an inbound RPC after the commit.
    // The unreadable record refuses its pin release, so the pin stays.
    let _ = node
        .refuse_unadopted_raft_sender(p, &receiver, &vote_from(observer, 1_000))
        .await;
    assert_eq!(node.receiver_adopted_for(p), Some((99, observer)));
    assert!(!node.release_adoption_after_handoff(p).await);
    assert!(receiver.proposals_held(), "still held");
    assert!(receiver.is_shutdown(), "the supervisor retries it");
    assert_eq!(node.receiver_adopted_for(p), Some((99, observer)));
    assert!(!node.recover_shutdown_partition(p).await, "left down");
    let kept = node.raft_registry().get(p).expect("core");
    assert!(Arc::ptr_eq(&kept, &receiver), "not rebuilt");
    shutdown_cluster(&nodes, handles).await;
}

/// #4490 root cause, forced: the inbound-RPC pin release takes the rebuild
/// lock WITHOUT waiting, so while another holder (a concurrent inbound RPC
/// that evaluated before the commit) has it, an RPC after the commit keeps
/// the pin for the next RPC. This is the order that failed
/// `a_reclaim_supersedes_the_adoption_before_a_core_shutdown` under load.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_busy_rebuild_lock_leaves_the_pin_for_the_next_rpc() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::LeaderDurable).await;
    let node = &nodes[1];
    let p = followed_partition(node);
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    let observer = u64::from(OBSERVER);
    assert!(node.handle_promotion(p, 99, observer).await, "adopted");
    node.reserve_handoff_epoch(p, 100, Some(observer))
        .expect("reserved");
    let receiver = node.raft_registry().get(p).expect("receiver");
    let busy = node.partition_rebuild_lock(p).lock_owned().await;
    let me = 1u64;
    let mut members = std::collections::BTreeMap::new();
    members.insert(me, openraft::BasicNode::new(String::new()));
    receiver.initialize(members).await.expect("voting role");
    let mut committed = false;
    for _ in 0..500 {
        if crate::promoted_lineage_server::voting_role_evidence(&receiver, me).await == Some(true) {
            committed = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(committed, "the voting role commits");
    assert!(
        node.refuse_unadopted_raft_sender(p, &receiver, &vote_from(observer, 1_000))
            .await
            .is_ok()
    );
    assert_eq!(
        node.receiver_adopted_for(p),
        Some((99, observer)),
        "a busy rebuild lock keeps the pin"
    );
    // Release under the SAME held lock: background RPCs stay excluded (their
    // `try_lock_owned` fails), so the kept pin is released here and nowhere
    // else, with no dependence on scheduling after an unlock.
    assert!(node.release_adoption_pin_locked(p, &receiver).await);
    assert_eq!(
        node.receiver_adopted_for(p),
        None,
        "the lock holder releases it"
    );
    drop(busy);
    shutdown_cluster(&nodes, handles).await;
}

/// #4492 root cause, forced: an inbound RPC after the voting role commits
/// retires a READABLE reserved entry and releases the pin, so a hand-off
/// completion afterwards has nothing left to retire and reports success.
/// A failed-retirement test must therefore corrupt the record before the
/// role commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_inbound_rpc_after_the_commit_retires_the_reservation_first() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::LeaderDurable).await;
    let node = &nodes[1];
    let p = followed_partition(node);
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    let observer = u64::from(OBSERVER);
    assert!(node.handle_promotion(p, 99, observer).await, "adopted");
    node.reserve_handoff_epoch(p, 100, Some(observer))
        .expect("reserved");
    let receiver = node.raft_registry().get(p).expect("receiver");
    // Hold the rebuild lock so background RPCs cannot retire the pin early;
    // the release below is then the one under test.
    let held = node.partition_rebuild_lock(p).lock_owned().await;
    let me = 1u64;
    let mut members = std::collections::BTreeMap::new();
    members.insert(me, openraft::BasicNode::new(String::new()));
    receiver.initialize(members).await.expect("voting role");
    let mut committed = false;
    for _ in 0..500 {
        if crate::promoted_lineage_server::voting_role_evidence(&receiver, me).await == Some(true) {
            committed = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(committed, "the voting role commits");
    assert_eq!(
        node.receiver_adopted_for(p),
        Some((99, observer)),
        "no background RPC released it"
    );
    // The inbound-RPC release path, run under the held lock.
    assert!(node.release_adoption_pin_locked(p, &receiver).await);
    drop(held);
    assert_eq!(node.receiver_adopted_for(p), None, "the RPC released it");
    assert!(!crate::adopted_lineage::is_recorded(root.path(), p));
    std::fs::write(
        crate::adopted_lineage::record_path(root.path()),
        b"{not json",
    )
    .expect("unreadable record");
    assert!(
        node.release_adoption_after_handoff(p).await,
        "nothing left to retire"
    );
    shutdown_cluster(&nodes, handles).await;
}

/// #4280 review: a reserved hand-off may complete on a REPLACEMENT receiver
/// (a pre-transfer core shutdown rebuilds it), so the replacement holds
/// proposals too until the durable retirement. Red before the fix: the
/// rebuilt receiver accepted proposals while the record still named this
/// node a receiver, so an automatic election could admit a write that a
/// failed retirement would then let boot discard.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reserved_handoff_replacement_receiver_holds_proposals() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::LeaderDurable).await;
    let node = &nodes[1];
    let p = followed_partition(node);
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    let observer = u64::from(OBSERVER);
    assert!(node.handle_promotion(p, 99, observer).await, "adopted");
    node.reserve_handoff_epoch(p, 100, Some(observer))
        .expect("reserved");
    let receiver = node.raft_registry().get(p).expect("receiver");
    receiver.raft.shutdown().await.expect("shutdown");
    assert!(node.recover_shutdown_partition(p).await, "rebuilt");
    let replacement = node.raft_registry().get(p).expect("replacement");
    assert!(!Arc::ptr_eq(&replacement, &receiver), "rebuilt");
    assert!(replacement.proposals_held(), "held until the retirement");
    shutdown_cluster(&nodes, handles).await;
}

/// #4246 review: a hand-off acknowledgement that arrives while the adopted
/// partition is unhosted (no core for the reservation to hold) rebuilds the
/// receiver through the hand-off path; that receiver holds proposals too,
/// because every receiver install passes the single reserved-adoption gate.
/// Red before the fix: the hand-off rebuild published an unheld receiver.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handoff_ack_for_an_unhosted_adoption_holds_proposals() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::LeaderDurable).await;
    let node = &nodes[1];
    let p = followed_partition(node);
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    let observer = u64::from(OBSERVER);
    assert!(node.handle_promotion(p, 99, observer).await, "adopted");
    let old = node.raft_registry().remove_for_test(p).expect("receiver");
    old.raft.shutdown().await.expect("shutdown");
    assert!(node.raft_registry().get(p).is_none(), "unhosted");
    node.handle_handoff_ack(p, 99, true, Some(observer)).await;
    let rebuilt = node.raft_registry().get(p).expect("rebuilt receiver");
    assert!(rebuilt.proposals_held(), "held until the retirement");
    shutdown_cluster(&nodes, handles).await;
}

/// #4280 review: a shut-down core only publishes its effective membership,
/// which may be an uncommitted joint configuration; it is evidence of a
/// committed voting role only once applied.
#[test]
fn only_an_applied_membership_is_committed_evidence() {
    use crate::promoted_lineage_server::membership_provably_committed as c;
    assert!(c(Some(5), Some(5)));
    assert!(c(Some(4), Some(5)));
    assert!(!c(Some(6), Some(5)));
    assert!(!c(Some(1), None));
    assert!(c(None, Some(5)), "the initial membership is empty");
    assert!(c(None, None));
}

/// #4280 review: when the hand-off's last inbound RPC already established
/// the voting role, no further sender-guard call is guaranteed. A core
/// shutdown right after the reclaim hand-off must neither rebuild the voter
/// as an empty adopted receiver (the pin is reconciled first; red before
/// that fix) nor as an empty receiver or empty durable member of any kind:
/// the transferred lineage lives on the volatile receiver log, so there is
/// no log to resume and recovery leaves the partition down (the voter's
/// core is never replaced). The record is retired and the pin released.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transfer_then_core_shutdown_never_drops_the_voter() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::LeaderDurable).await;
    let node = &nodes[1];
    // A reclaim hand-off goes to the partition's owner.
    let topology = node.engine.topology();
    let p = (0..3u64)
        .find(|p| topology.leader_of(*p) == topology.node_id)
        .expect("an owned partition");
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    let observer = u64::from(OBSERVER);
    assert!(node.handle_promotion(p, 99, observer).await, "adopted");
    node.reserve_handoff_epoch(p, 100, Some(observer))
        .expect("reserved");
    let receiver = node.raft_registry().get(p).expect("receiver");
    let me = 1u64;
    let mut members = std::collections::BTreeMap::new();
    members.insert(me, openraft::BasicNode::new(String::new()));
    receiver.initialize(members).await.expect("voting role");
    assert!(
        eventually(|| node.raft_registry().get(p).is_some_and(|r| {
            r.raft
                .metrics()
                .borrow_watched()
                .membership_config
                .membership()
                .voter_ids()
                .any(|v| v == me)
                && crate::promoted_lineage_server::membership_provably_committed(
                    r.raft
                        .metrics()
                        .borrow_watched()
                        .membership_config
                        .log_id()
                        .as_ref()
                        .map(|l| l.index),
                    r.raft
                        .metrics()
                        .borrow_watched()
                        .last_applied
                        .as_ref()
                        .map(|l| l.index),
                )
        }))
        .await
    );
    // No inbound RPC: the shutdown recovery alone must reconcile the pin.
    receiver.raft.shutdown().await.ok();
    assert!(
        !receiver.has_durable_log(),
        "the voter runs on the receiver log"
    );
    assert!(
        !node.recover_shutdown_partition(p).await,
        "no log to resume"
    );
    assert_eq!(node.receiver_adopted_for(p), None, "the pin is released");
    assert!(!node.is_adopted_receiver(p), "not rebuilt as a receiver");
    assert!(!crate::adopted_lineage::is_recorded(root.path(), p));
    let kept = node.raft_registry().get(p).expect("core");
    assert!(
        Arc::ptr_eq(&kept, &receiver),
        "the voter's core is not replaced"
    );
    assert!(
        crate::promoted_lineage_server::voting_role_evidence(&kept, me)
            .await
            .unwrap_or(false),
        "the voter set still names this node"
    );
    shutdown_cluster(&nodes, handles).await;
}

/// #4303: a hand-off target becomes the sole voter of the transferred
/// lineage, so it must hold that lineage on a DURABLE log before the vote can
/// move. Accepting the hand-off rebuilds the receiver on an empty durable log
/// in the member directory (red before the fix: it stayed on the volatile
/// adopted receiver), and once it holds the vote a core crash resumes the
/// voter from that log with everything it committed, instead of leaving the
/// partition down with the lineage lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handoff_target_is_durable_before_it_can_hold_the_vote() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::LeaderDurable).await;
    let node = &nodes[1];
    let topology = node.engine.topology();
    let p = (0..3u64)
        .find(|p| topology.leader_of(*p) == topology.node_id)
        .expect("an owned partition");
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    let observer = u64::from(OBSERVER);
    assert!(node.handle_promotion(p, 99, observer).await, "adopted");
    let adopted = node.raft_registry().get(p).expect("adopted receiver");
    assert!(
        !adopted.has_durable_log(),
        "adoption hosts a volatile receiver"
    );
    node.handle_handoff_ack(p, 99, true, Some(observer)).await;
    let receiver = node.raft_registry().get(p).expect("hand-off receiver");
    assert!(
        receiver.has_durable_log(),
        "the hand-off target runs on a durable log before it confirms"
    );
    receiver
        .ensure_fresh_receiver_state()
        .await
        .expect("it starts empty");
    let me = 1u64;
    let mut members = std::collections::BTreeMap::new();
    members.insert(me, openraft::BasicNode::new(String::new()));
    receiver.initialize(members).await.expect("voting role");
    assert!(
        eventually(|| node.raft_registry().get(p).is_some_and(|r| {
            let m = r.raft.metrics().borrow_watched().clone();
            m.membership_config
                .membership()
                .voter_ids()
                .any(|v| v == me)
                && crate::promoted_lineage_server::membership_provably_committed(
                    m.membership_config.log_id().as_ref().map(|l| l.index),
                    m.last_applied.as_ref().map(|l| l.index),
                )
        }))
        .await
    );
    let committed = receiver
        .raft
        .metrics()
        .borrow_watched()
        .last_applied
        .expect("applied")
        .index;
    // Crash the voter's core: recovery resumes it from the durable log.
    receiver.raft.shutdown().await.ok();
    assert!(
        node.recover_shutdown_partition(p).await,
        "the durable voter is resumed"
    );
    let resumed = node.raft_registry().get(p).expect("core");
    assert!(!Arc::ptr_eq(&resumed, &receiver), "a rebuilt core");
    assert!(resumed.has_durable_log(), "on the same durable log");
    assert!(
        crate::promoted_lineage_server::voting_role_evidence(&resumed, me)
            .await
            .unwrap_or(false),
        "the voter set still names this node"
    );
    assert!(
        resumed
            .raft
            .metrics()
            .borrow_watched()
            .last_log_index
            .is_some_and(|i| i >= committed),
        "the committed lineage survived the crash"
    );
    shutdown_cluster(&nodes, handles).await;
}

/// #4303 (R9232): a delayed duplicate of the ACK that already moved the vote
/// reaches the real handler while the hand-off receiver is the committed
/// sole voter and leads (the completion has not arrived yet, so the offer is
/// still reserved). The single teardown gate refuses it: the voter is not
/// retired, and its member directory and committed log stay intact. Red
/// before the gate: the leading receiver counted as a competing group, so
/// the duplicate rebuilt it and deleted the member directory.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_stale_handoff_ack_keeps_the_voter_log() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::LeaderDurable).await;
    let node = &nodes[1];
    let topology = node.engine.topology();
    let p = (0..3u64)
        .find(|p| topology.leader_of(*p) == topology.node_id)
        .expect("an owned partition");
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    let observer = u64::from(OBSERVER);
    assert!(node.handle_promotion(p, 99, observer).await, "adopted");
    node.handle_handoff_ack(p, 99, true, Some(observer)).await;
    let receiver = node.raft_registry().get(p).expect("hand-off receiver");
    assert!(receiver.has_durable_log(), "a durable hand-off receiver");
    receiver
        .ensure_fresh_receiver_state()
        .await
        .expect("it starts empty");
    let me = 1u64;
    let mut members = std::collections::BTreeMap::new();
    members.insert(me, openraft::BasicNode::new(String::new()));
    receiver.initialize(members).await.expect("voting role");
    assert!(
        eventually(|| node.raft_registry().get(p).is_some_and(|r| {
            let m = r.raft.metrics().borrow_watched().clone();
            m.current_leader == Some(me)
                && crate::promoted_lineage_server::membership_provably_committed(
                    m.membership_config.log_id().as_ref().map(|l| l.index),
                    m.last_applied.as_ref().map(|l| l.index),
                )
        }))
        .await,
        "the receiver is the committed sole voter and leads"
    );
    let committed = receiver
        .raft
        .metrics()
        .borrow_watched()
        .last_applied
        .expect("applied")
        .index;
    let member_dir = node.raft_member_dir(p).expect("member directory");
    assert!(member_dir.is_dir(), "the voter's member directory exists");

    // The delayed duplicate of the same ACK.
    node.handle_handoff_ack(p, 99, true, Some(observer)).await;

    let kept = node.raft_registry().get(p).expect("core");
    assert!(Arc::ptr_eq(&kept, &receiver), "the voter is not retired");
    assert!(!kept.is_shutdown(), "the voter keeps running");
    assert!(member_dir.is_dir(), "the member directory is intact");
    assert!(
        kept.raft
            .metrics()
            .borrow_watched()
            .last_log_index
            .is_some_and(|i| i >= committed),
        "the committed log is intact"
    );
    // The durable log on disk still resumes the committed lineage.
    receiver.raft.shutdown().await.ok();
    assert!(node.recover_shutdown_partition(p).await, "resumed");
    let resumed = node.raft_registry().get(p).expect("core");
    assert!(resumed.has_durable_log(), "on the same durable log");
    // The resumed core publishes its loaded log once its core task runs.
    assert!(
        eventually(|| resumed
            .raft
            .metrics()
            .borrow_watched()
            .last_log_index
            .is_some_and(|i| i >= committed))
        .await,
        "the committed lineage survived on disk"
    );
    shutdown_cluster(&nodes, handles).await;
}

/// #4303 review: the committed voting role retired the reservation record,
/// but `HandoffComplete` has not advanced the register yet. A duplicate of
/// the ACK must not reserve again: a fresh intent would mark the voter's
/// member directory preparing, and the next boot would discard its log. The
/// reservation goes through the same gate as the teardown (R9232).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_duplicate_ack_after_the_record_retired_reserves_nothing() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::LeaderDurable).await;
    let node = &nodes[1];
    let topology = node.engine.topology();
    let p = (0..3u64)
        .find(|p| topology.leader_of(*p) == topology.node_id)
        .expect("an owned partition");
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    let observer = u64::from(OBSERVER);
    assert!(node.handle_promotion(p, 99, observer).await, "adopted");
    node.handle_handoff_ack(p, 99, true, Some(observer)).await;
    let receiver = node.raft_registry().get(p).expect("hand-off receiver");
    assert!(receiver.has_durable_log());
    let me = 1u64;
    let mut members = std::collections::BTreeMap::new();
    members.insert(me, openraft::BasicNode::new(String::new()));
    receiver.initialize(members).await.expect("voting role");
    assert!(
        eventually(|| node.raft_registry().get(p).is_some_and(|r| {
            let m = r.raft.metrics().borrow_watched().clone();
            m.membership_config
                .membership()
                .voter_ids()
                .any(|v| v == me)
                && crate::promoted_lineage_server::membership_provably_committed(
                    m.membership_config.log_id().as_ref().map(|l| l.index),
                    m.last_applied.as_ref().map(|l| l.index),
                )
        }))
        .await
    );
    assert!(node.release_adoption_after_handoff(p).await, "retired");
    assert!(!crate::adopted_lineage::is_recorded(root.path(), p));
    let member_dir = node.raft_member_dir(p).expect("member directory");

    // The delayed duplicate of the same ACK.
    node.handle_handoff_ack(p, 99, true, Some(observer)).await;

    assert!(
        !crate::adopted_lineage::is_recorded(root.path(), p),
        "no fresh intent marks the voter's directory for discard at boot"
    );
    let kept = node.raft_registry().get(p).expect("core");
    assert!(Arc::ptr_eq(&kept, &receiver), "the voter is not retired");
    assert!(member_dir.is_dir(), "the member directory is intact");
    shutdown_cluster(&nodes, handles).await;
}

/// #4303 review: the requester process dies (no cleanup) after the vote
/// moved and its voting role committed; a fresh process booted from the
/// same data root resumes the hand-off target's durable lineage: the voting
/// role and every committed entry survive the restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handoff_target_survives_a_process_restart() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::LeaderDurable).await;
    let node = &nodes[1];
    let topology = node.engine.topology();
    let p = (0..3u64)
        .find(|p| topology.leader_of(*p) == topology.node_id)
        .expect("an owned partition");
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    let observer = u64::from(OBSERVER);
    assert!(node.handle_promotion(p, 99, observer).await, "adopted");
    node.handle_handoff_ack(p, 99, true, Some(observer)).await;
    let receiver = node.raft_registry().get(p).expect("hand-off receiver");
    assert!(receiver.has_durable_log());
    let me = 1u64;
    let mut members = std::collections::BTreeMap::new();
    members.insert(me, openraft::BasicNode::new(String::new()));
    receiver.initialize(members).await.expect("voting role");
    assert!(
        eventually(|| node.raft_registry().get(p).is_some_and(|r| {
            let m = r.raft.metrics().borrow_watched().clone();
            m.membership_config
                .membership()
                .voter_ids()
                .any(|v| v == me)
                && crate::promoted_lineage_server::membership_provably_committed(
                    m.membership_config.log_id().as_ref().map(|l| l.index),
                    m.last_applied.as_ref().map(|l| l.index),
                )
        }))
        .await
    );
    let committed = receiver
        .raft
        .metrics()
        .borrow_watched()
        .last_applied
        .expect("applied")
        .index;
    // The hand-off completes: the voting role retires the reservation.
    assert!(node.release_adoption_after_handoff(p).await, "retired");
    assert!(!crate::adopted_lineage::is_recorded(root.path(), p));
    // The process dies: every core stops, nothing is cleaned up.
    crash_members(node).await;
    drop(receiver);
    // A fresh process reopens the partition's durable log. In production the
    // member directory IS the boot log directory (`<data_dir>/raft/p<N>`,
    // `raft_log_dir_for`); this in-memory harness has no data dir, so the
    // restarted process opens the member directory the same way boot does.
    let restarted = restart_process(node);
    set_promotion_root(&restarted, root.path());
    let engine = restarted
        .engine
        .local_for_partition(p)
        .expect("owned engine")
        .clone();
    let transport = restarted.raft_transport_for_start().await;
    let resumed = crate::raft::RaftPartition::bootstrap_member(
        me,
        p,
        engine,
        transport,
        Some(crate::promoted_lineage::member_dir(root.path(), p)),
    )
    .await
    .expect("the restarted process reopens the durable log");
    assert!(resumed.has_durable_log(), "resumed from the durable log");
    assert!(
        crate::promoted_lineage_server::voting_role_evidence(&resumed, me)
            .await
            .unwrap_or(false),
        "the voting lineage survives the restart"
    );
    assert!(
        resumed
            .raft
            .metrics()
            .borrow_watched()
            .last_log_index
            .is_some_and(|i| i >= committed),
        "every committed entry survives the restart"
    );
    resumed.raft.shutdown().await.ok();
    shutdown_cluster(&nodes, handles).await;
}

/// #4303 (R9236): the hand-off completes, the voter's process restarts (so
/// its promotion register, reservation and receiver registration are all
/// empty) and boot reopens its durable voting log; a delayed duplicate of
/// the ACK then reaches the real handler. Without a receiver registration
/// the voter used to count as a replaceable old-lineage core, so the
/// duplicate reserved again and the rebuild deleted its member directory.
/// The shared decision now needs persisted evidence that a durable core is
/// disposable, so the voter, its member directory and its committed log
/// stay intact.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_duplicate_ack_after_a_voter_restart_keeps_its_log() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::LeaderDurable).await;
    let node = &nodes[1];
    let topology = node.engine.topology();
    let p = (0..3u64)
        .find(|p| topology.leader_of(*p) == topology.node_id)
        .expect("an owned partition");
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    let observer = u64::from(OBSERVER);
    assert!(node.handle_promotion(p, 99, observer).await, "adopted");
    node.handle_handoff_ack(p, 99, true, Some(observer)).await;
    let receiver = node.raft_registry().get(p).expect("hand-off receiver");
    assert!(receiver.has_durable_log());
    let me = 1u64;
    let mut members = std::collections::BTreeMap::new();
    members.insert(me, openraft::BasicNode::new(String::new()));
    receiver.initialize(members).await.expect("voting role");
    assert!(
        eventually(|| node.raft_registry().get(p).is_some_and(|r| {
            let m = r.raft.metrics().borrow_watched().clone();
            m.membership_config
                .membership()
                .voter_ids()
                .any(|v| v == me)
                && crate::promoted_lineage_server::membership_provably_committed(
                    m.membership_config.log_id().as_ref().map(|l| l.index),
                    m.last_applied.as_ref().map(|l| l.index),
                )
        }))
        .await
    );
    let committed = receiver
        .raft
        .metrics()
        .borrow_watched()
        .last_applied
        .expect("applied")
        .index;
    assert!(node.release_adoption_after_handoff(p).await, "retired");
    crash_members(node).await;
    drop(receiver);
    let restarted = restart_process(node);
    set_promotion_root(&restarted, root.path());
    let engine = restarted
        .engine
        .local_for_partition(p)
        .expect("owned engine")
        .clone();
    let transport = restarted.raft_transport_for_start().await;
    let member_dir = crate::promoted_lineage::member_dir(root.path(), p);
    let resumed = Arc::new(
        crate::raft::RaftPartition::bootstrap_member(
            me,
            p,
            engine,
            transport,
            Some(member_dir.clone()),
        )
        .await
        .expect("the restarted process reopens the durable log"),
    );
    restarted.raft_registry().insert(resumed.clone());
    assert!(
        eventually(|| resumed
            .raft
            .metrics()
            .borrow_watched()
            .membership_config
            .membership()
            .voter_ids()
            .any(|v| v == me))
        .await,
        "the restarted core is the voter"
    );

    // The delayed duplicate of the ACK, after the restart.
    restarted
        .handle_handoff_ack(p, 99, true, Some(observer))
        .await;

    assert!(
        !crate::adopted_lineage::is_recorded(root.path(), p),
        "no fresh intent marks the voter's directory for discard at boot"
    );
    let kept = restarted.raft_registry().get(p).expect("core");
    assert!(Arc::ptr_eq(&kept, &resumed), "the voter is not retired");
    assert!(member_dir.is_dir(), "the member directory is intact");
    assert!(
        kept.raft
            .metrics()
            .borrow_watched()
            .last_log_index
            .is_some_and(|i| i >= committed),
        "the committed log is intact"
    );
    resumed.raft.shutdown().await.ok();
    shutdown_cluster(&nodes, handles).await;
}

/// #4303 review: a reserved hand-off target whose durable receiver shuts
/// down BEFORE it holds the vote is rebuilt on a durable log in the member
/// directory, and publishing it never deletes that directory (red before
/// the fix: the publisher's adopted-log discard removed the successor's log).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recovered_handoff_receiver_keeps_its_durable_directory() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::LeaderDurable).await;
    let node = &nodes[1];
    let topology = node.engine.topology();
    let p = (0..3u64)
        .find(|p| topology.leader_of(*p) == topology.node_id)
        .expect("an owned partition");
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    let observer = u64::from(OBSERVER);
    assert!(node.handle_promotion(p, 99, observer).await, "adopted");
    node.handle_handoff_ack(p, 99, true, Some(observer)).await;
    let receiver = node.raft_registry().get(p).expect("hand-off receiver");
    assert!(receiver.has_durable_log(), "durable before it confirms");
    receiver.raft.shutdown().await.ok();
    assert!(
        node.recover_shutdown_partition(p).await,
        "the fresh receiver is rebuilt"
    );
    let rebuilt = node.raft_registry().get(p).expect("core");
    assert!(!Arc::ptr_eq(&rebuilt, &receiver), "a rebuilt core");
    assert!(rebuilt.has_durable_log(), "still on a durable log");
    let dir = crate::promoted_lineage::member_dir(root.path(), p);
    assert!(
        dir.exists(),
        "publishing the durable replacement never deletes its directory"
    );
    shutdown_cluster(&nodes, handles).await;
}

/// #4303 review: a leader-durable hand-off confirmed with NO adoption record
/// still marks this node a durable target, so any replacement receiver is
/// built on a durable log (red before the fix: no record meant volatile).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_confirmed_handoff_without_a_record_stays_a_durable_target() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::LeaderDurable).await;
    let node = &nodes[1];
    let p = followed_partition(node);
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    assert!(!crate::adopted_lineage::is_recorded(root.path(), p));
    assert_eq!(node.handoff_target_rebuild_dir(p), None, "not a target yet");
    node.reserve_handoff_epoch(p, 7, Some(u64::from(OBSERVER)))
        .expect("reserved");
    // A second review (#4303): the intent is now recorded durably as a
    // reserved entry naming the incumbent, so it survives a restart.
    let entry = crate::adopted_lineage::read_record(root.path())
        .expect("read")
        .and_then(|r| r.of(p))
        .expect("the confirmation intent is recorded");
    assert_eq!((entry.epoch, entry.leader), (6, u64::from(OBSERVER)));
    assert!(entry.handoff_reserved);
    assert_eq!(
        node.handoff_target_rebuild_dir(p),
        Some(crate::promoted_lineage::member_dir(root.path(), p)),
        "the confirmation alone makes it a durable target"
    );
    // A restart loses every in-memory marker; the durable record alone
    // still makes it a durable target.
    node.handoff_reservation
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clear();
    node.receiver_adopted
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clear();
    assert!(!node.handoff_confirmed(p));
    assert_eq!(
        node.handoff_target_rebuild_dir(p),
        Some(crate::promoted_lineage::member_dir(root.path(), p)),
        "the recorded intent survives the restart"
    );
    shutdown_cluster(&nodes, handles).await;
}

/// #4280 review: a pin release that read a core a concurrent adoption has
/// since replaced never clears the newer receiver's sender fence: the
/// release revalidates the installed core under the rebuild lock.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stale_core_never_releases_a_newer_pin() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::LeaderDurable).await;
    let node = &nodes[1];
    let p = followed_partition(node);
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    let observer = u64::from(OBSERVER);
    let stale = node.raft_registry().get(p).expect("voting core");
    assert!(node.handle_promotion(p, 99, observer).await, "adopted");
    // Pretend the record no longer covers `p` (the stale read).
    crate::adopted_lineage::supersede_adoption(root.path(), 1, p, None).expect("retired");
    assert!(!Arc::ptr_eq(
        &stale,
        &node.raft_registry().get(p).expect("receiver")
    ));
    node.release_adoption_pin_once_voter(p, &stale).await;
    assert_eq!(
        node.receiver_adopted_for(p),
        Some((99, observer)),
        "the replaced core cannot release the new pin"
    );
    shutdown_cluster(&nodes, handles).await;
}

/// #4280 review: retiring pins after a committed promotion clears only a
/// pin that promotion supersedes; a newer adoption installed meanwhile
/// keeps its sender fence.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_committed_promotion_keeps_a_newer_adoption_pin() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::LeaderDurable).await;
    let node = &nodes[1];
    let p = followed_partition(node);
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    let observer = u64::from(OBSERVER);
    assert!(node.handle_promotion(p, 200, observer).await, "adopted");
    node.clear_superseded_adoption_pin(p, 150);
    assert_eq!(node.receiver_adopted_for(p), Some((200, observer)));
    node.clear_superseded_adoption_pin(p, 300);
    assert_eq!(node.receiver_adopted_for(p), None, "superseded pin cleared");
    shutdown_cluster(&nodes, handles).await;
}

/// #4303 review: the durable-receiver registration is bound to its
/// incumbent: a clean failure keeps it for that incumbent's retry, a
/// different incumbent never confirms on it, and a completion ends it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handoff_receiver_registration_ends_with_the_attempt() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::LeaderDurable).await;
    let node = &nodes[1];
    let topology = node.engine.topology();
    let p = (0..3u64)
        .find(|p| topology.leader_of(*p) == topology.node_id)
        .expect("an owned partition");
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    let observer = u64::from(OBSERVER);
    assert!(node.handle_promotion(p, 99, observer).await, "adopted");
    node.handle_handoff_ack(p, 99, true, Some(observer)).await;
    let receiver = node.raft_registry().get(p).expect("hand-off receiver");
    assert!(node.is_durable_handoff_receiver(p, &receiver), "registered");
    node.handle_handoff_failed(p, false, "test".into()).await;
    // #4303 review: a clean failure keeps the receiver for a retry by the
    // SAME incumbent (its catch-up progress survives), never for another.
    assert!(
        node.is_durable_handoff_receiver_of(p, &receiver, observer, 100),
        "a clean failure keeps the same incumbent's receiver"
    );
    assert!(
        !node.is_durable_handoff_receiver_of(p, &receiver, observer + 1, 100),
        "a different incumbent never confirms on it"
    );
    assert!(
        !node.is_durable_handoff_receiver_of(p, &receiver, observer, 101),
        "a higher-epoch lineage of the same incumbent never confirms on it"
    );
    node.handle_handoff_complete(p, 100, 1).await;
    assert!(
        !node.is_durable_handoff_receiver(p, &receiver),
        "a completion ends the registration"
    );
    shutdown_cluster(&nodes, handles).await;
}

/// Every process instance this node's local read model holds, read through
/// the public REST search handler.
async fn searched_instance_keys(node: &ServerImpl) -> Vec<String> {
    use apis::process_instance::SearchProcessInstancesResponse as Resp;
    let body = Some(models::ProcessInstanceSearchQuery {
        page: None,
        sort: None,
        filter: None,
    });
    let Resp::Status200_TheProcessInstanceSearchResult(result) = node
        .search_process_instances_impl(&body)
        .await
        .expect("search returns")
    else {
        panic!("expected a 200 search result");
    };
    result
        .items
        .into_iter()
        .map(|i| i.process_instance_key.0)
        .collect()
}

/// Polls the REST search on `node` until it lists `want` instances.
async fn await_searched_instances(node: &ServerImpl, want: usize) -> Vec<String> {
    let mut keys = Vec::new();
    for _ in 0..500 {
        keys = searched_instance_keys(node).await;
        if keys.len() >= want {
            return keys;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("the promoted observer projects {want} instances, got {keys:?}");
}

/// #3732 / ADR 0072: after a manual promotion the observer projects every
/// partition it leads. The instances it recovered and the ones created on
/// the promoted lineage are listed by the public REST search and returned
/// by the by-key REST read, which is served locally instead of being
/// forwarded to the lost static owners. Red before the fix: the observer
/// held no shard, so the search was empty and by-key reads routed to a dead
/// voter.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn promoted_observer_projects_and_serves_reads_of_every_partition() {
    let nodes = start_observer_cluster().await;
    let observer = &nodes[OBSERVER as usize];
    assert!(
        eventually(|| (0..3).all(|p| leader_view(&nodes[0], p).is_some())).await,
        "every partition elects a leader"
    );
    deploy_obs(&nodes[leader_view(&nodes[0], 0).expect("p0 leader") as usize]).await;
    for p in 0..3u64 {
        let leader = &nodes[leader_view(&nodes[0], p).expect("leader") as usize];
        assert!(
            await_observer_learner(leader, p).await,
            "the observer is a learner of p{p}"
        );
        let part = leader.raft_registry().get(p).expect("leader hosts p");
        create_obs_instance(&part, p).await;
        let idx = part.raft.metrics().borrow_watched().last_log_index;
        observer
            .raft_registry()
            .get(p)
            .expect("observer hosts p")
            .raft
            .wait(Some(std::time::Duration::from_secs(30)))
            .applied_index_at_least(idx, "the observer applies the leader's log")
            .await
            .unwrap_or_else(|e| panic!("observer p{p} up to {idx:?}: {e}"));
    }
    assert!(
        searched_instance_keys(observer).await.is_empty(),
        "an unpromoted observer projects nothing"
    );

    // Lose every voter, then promote the observer.
    for i in 0..3u32 {
        observer.peers.fail_node(i).await;
        nodes[i as usize].peers.fail_node(OBSERVER).await;
        for p in 0..3u64 {
            if let Some(part) = nodes[i as usize].raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
    let report = observer
        .promote_observer(1)
        .await
        .expect("promotion allowed once every voter is lost");
    assert!(report.iter().all(|r| r.promoted), "{report:?}");

    // The recovered instances are projected (backfilled from engine state).
    let recovered = await_searched_instances(observer, 3).await;
    assert_eq!(recovered.len(), 3, "{recovered:?}");
    for p in 0..3u64 {
        assert!(observer.projects_promoted_partition(p), "p{p} is projected");
        assert!(observer.store.owns_partition(p), "p{p} has a local shard");
    }

    // New writes on the promoted lineage are projected too.
    for _ in 0..3 {
        observer
            .create_via_raft(Some("obs".into()), None, std::collections::BTreeMap::new())
            .await
            .expect("a create is served by the promoted observer");
    }
    let all = await_searched_instances(observer, 6).await;
    assert_eq!(all.len(), 6, "{all:?}");

    // Every by-key read is served from the local projection.
    use apis::process_instance::GetProcessInstanceResponse as Get;
    for key in &all {
        let k: u64 = key.parse().expect("numeric key");
        assert_eq!(observer.read_route(k), None, "{key} is read locally");
        let got = observer
            .get_process_instance_impl(&models::GetProcessInstancePathParams {
                process_instance_key: key.clone(),
            })
            .await
            .expect("get returns");
        assert!(
            matches!(got, Get::Status200_TheProcessInstanceIsSuccessfullyReturned(ref r)
                if &r.process_instance_key.0 == key),
            "{key}: {got:?}"
        );
    }
}

/// #4706 review: a promoted observer answers a peer's instance read from its
/// fenced engine, never from a projected row its exporter has not brought up
/// to date; an ended, evicted instance is served from the promoted history
/// only once the current shard has provably projected through the fence.
/// Red before the fix: the stale SUSPENDED row was served.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn promoted_observer_never_answers_a_peer_from_a_stale_projection() {
    use crate::falcon::ReadKind;
    let nodes = start_observer_cluster().await;
    let observer = &nodes[OBSERVER as usize];
    assert!(
        eventually(|| (0..3).all(|p| leader_view(&nodes[0], p).is_some())).await,
        "every partition elects a leader"
    );
    let leader = &nodes[leader_view(&nodes[0], 0).expect("p0 leader") as usize];
    deploy_obs(leader).await;
    assert!(await_observer_learner(leader, 0).await, "a learner of p0");
    for _ in 0..2 {
        create_obs_instance(&leader.raft_registry().get(0).expect("p0"), 0).await;
    }
    observer_catches_up(&nodes, leader, 0).await;
    kill_every_voter(&nodes).await;
    observer.promote_observer(1).await.expect("promoted");
    let keys: Vec<u64> = await_searched_instances(observer, 2)
        .await
        .iter()
        .map(|k| k.parse().expect("numeric key"))
        .collect();
    let (running, ended) = (keys[0], keys[1]);
    let read = async |key| {
        let (status, body) = observer
            .read_by_key_owner(ReadKind::ProcessInstance, key)
            .await;
        let state = body.and_then(|b| Some(b.get("state")?.as_str()?.to_string()));
        (status, state)
    };
    let shard = observer.store.shard_for_partition(0).expect("p0 shard");
    let row = |key| shard.process_instance(key).map(|r| r.state);

    // A lagging exporter: the shard still says SUSPENDED, the engine runs it.
    shard
        .export(&[&Event::ProcessInstanceSuspended {
            instance_key: running,
            at: 1,
        }])
        .expect("project the stale row");
    assert_eq!(row(running), Some(ProcessInstanceState::Suspended));
    assert_eq!(read(running).await, (200, Some("ACTIVE".to_string())));

    // An ended instance the engine evicted is served from proven history.
    let part = observer.raft_registry().get(0).expect("p0 member");
    part.propose_result(Command::cancel_instance(ended), now_millis())
        .await
        .expect("the cancel commits");
    assert!(
        eventually(|| row(ended) == Some(ProcessInstanceState::Terminated)).await,
        "the exporter projects the end"
    );
    // The promoted engine keeps its shell while it keeps its ended elements
    // (#4957), so evict it as a member that rebuilds nothing would.
    let evicted = part
        .sm_engine()
        .with(move |j| {
            let wired = j.exporter_sender().expect("an exporter is wired");
            j.clear_exporter();
            j.evict_instances(&[ended]);
            j.set_exporter(wired.0, wired.1);
            matches!(j.instance_any(ended), Ok(None))
        })
        .await;
    assert!(evicted, "the engine no longer holds the ended instance");
    assert_eq!(read(ended).await, (200, Some("TERMINATED".to_string())));
    assert!(
        observer
            .projected_history_row(0, &part, &shard, running)
            .is_none(),
        "a non-ended row is never history"
    );

    // An exporter that is gone proves nothing.
    let (tx, rx) = std::sync::mpsc::channel();
    let wired = part
        .sm_engine()
        .with(move |j| {
            let wired = j.exporter_sender();
            j.set_exporter(tx, Arc::default());
            wired
        })
        .await
        .expect("an exporter is wired");
    drop(rx);
    assert_eq!(read(ended).await, (503, None));
    part.sm_engine()
        .with(move |j| j.set_exporter(wired.0, wired.1))
        .await;
    assert_eq!(read(ended).await, (200, Some("TERMINATED".to_string())));

    // A survivor asks over the peer link while the exporter is slower than
    // the fast-forward timeout but within the answering member's budget.
    let survivor = &nodes[1];
    survivor.peers.heal_node(OBSERVER).await;

    // An observer of an older release answers without proving its row fresh,
    // so it is never asked in the lost owner's place. A forward to the owner
    // itself keeps working across releases.
    let withhold = async |features: &[&'static str]| {
        *observer
            .withheld_cluster_features
            .write()
            .unwrap_or_else(|e| e.into_inner()) = features.to_vec();
        survivor.peers.drop_link(OBSERVER).await;
    };
    withhold(&[nano_falcon_protocol::cluster_join::FEATURE_FENCED_INSTANCE_READ]).await;
    assert_eq!(survivor.forward_instance_get(0, ended).await.0, 503);
    assert_eq!(survivor.forward_instance_get(OBSERVER, ended).await.0, 200);
    withhold(&[]).await;

    let delay = crate::peer::fast_forward_timeout() + std::time::Duration::from_millis(500);
    assert!(delay < crate::replica_read::REPLICA_READ_BOUND);
    let (tx, rx) = std::sync::mpsc::channel();
    let wired = part
        .sm_engine()
        .with(move |j| {
            let wired = j.exporter_sender();
            j.set_exporter(tx, Arc::default());
            wired
        })
        .await
        .expect("an exporter is wired");
    let slow = wired.0.clone();
    std::thread::spawn(move || {
        for batch in rx {
            std::thread::sleep(delay);
            if slow.send(batch).is_err() {
                break;
            }
        }
    });
    let (status, body) = survivor.forward_instance_get(0, ended).await;
    assert_eq!(status, 200, "a delayed exporter still answers a peer");
    assert_eq!(body.expect("a body")["state"], "TERMINATED");
    part.sm_engine()
        .with(move |j| j.set_exporter(wired.0, wired.1))
        .await;

    // A hard-paused exporter holds every fence until it resumes, so a read
    // must enqueue none. Asserted on the exporter channel, not by how fast the
    // read answers (#4915): its leader fences and engine turns may each take
    // up to `ENGINE_HEALTH_PROBE_BOUND` on a starved machine, and a read that
    // did wait behind the pause would answer the same 503 at its own bound.
    let set_phase = async |phase, revision| {
        part.propose_result(Command::SetExportingPhase { phase, revision }, now_millis())
            .await
            .expect("the phase commits");
    };
    set_phase(nanobpmn_engine_core::ExportingPhase::Paused, 1).await;
    let (tap, tapped) = std::sync::mpsc::channel();
    let wired = part
        .sm_engine()
        .with(move |j| {
            let wired = j.exporter_sender();
            j.set_exporter(tap, Arc::default());
            wired
        })
        .await
        .expect("an exporter is wired");
    assert_eq!(read(ended).await, (503, None));
    let (refused, enqueued) = part
        .sm_engine()
        .with(move |j| {
            // The fence a read takes, in case the read above ran out of time
            // before it reached this step.
            let mut fence = j.projection_fence().expect("an exporter is wired");
            let refused = matches!(
                fence.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Closed)
            );
            let mut enqueued = 0;
            for batch in tapped.try_iter() {
                enqueued += usize::from(batch.fence.is_some());
                wired.0.send(batch).expect("the exporter runs");
            }
            j.set_exporter(wired.0, wired.1);
            (refused, enqueued)
        })
        .await;
    assert!(refused, "a fence taken during the pause is refused at once");
    assert_eq!(enqueued, 0, "no fence waits behind the pause");
    set_phase(nanobpmn_engine_core::ExportingPhase::Exporting, 2).await;
    assert_eq!(read(ended).await, (200, Some("TERMINATED".to_string())));

    // A batch that holds the shard delays the answer only to the read's bound
    // (#4791), and the same read is served once the shard is free.
    let (held, is_held) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let holder = std::thread::spawn({
        let shard = Arc::clone(&shard);
        move || {
            shard.with_read_conn(|_| {
                held.send(()).expect("the test waits");
                let _ = released.recv();
                Ok(())
            })
        }
    });
    is_held.await.expect("the shard is held");
    assert_eq!(read(ended).await, (503, None));
    drop(release);
    holder.join().expect("released").expect("reads");
    assert_eq!(read(ended).await, (200, Some("TERMINATED".to_string())));

    // A shard replaced or retired after it was fenced serves nothing.
    let fresh = Arc::new(ReadStore::open(None).expect("a fresh shard"));
    observer.store.replace_shard(0, fresh).expect("replaced");
    assert!(
        observer
            .projected_history_row(0, &part, &shard, ended)
            .is_none(),
        "a replaced shard"
    );
    observer.store.remove_shard(0).expect("retired");
    assert!(
        observer
            .projected_history_row(0, &part, &shard, ended)
            .is_none(),
        "a retired shard"
    );
    assert_eq!(read(ended).await, (503, None));
}

/// #4517 review: a promoted observer keeps the ended instances it backfilled
/// its in-memory shard from, whatever retirement frames another member sends.
/// Once it no longer leads the partition its exporter is detached, and the
/// same frames reap them like on any other replica.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_promoted_observer_keeps_backfilled_shells_while_it_projects() {
    let nodes = start_observer_cluster().await;
    let observer = &nodes[OBSERVER as usize];
    assert!(
        eventually(|| (0..3).all(|p| leader_view(&nodes[0], p).is_some())).await,
        "every partition elects a leader"
    );
    let leader = &nodes[leader_view(&nodes[0], 0).expect("p0 leader") as usize];
    deploy_obs(leader).await;
    assert!(
        await_observer_learner(leader, 0).await,
        "the observer learns"
    );
    let part = leader.raft_registry().get(0).expect("leader hosts p0");
    create_obs_instance(&part, 0).await;
    let key = part
        .sm_engine()
        .with(|j| j.engine().state().instances.keys().copied().next())
        .await
        .expect("the instance is resident");
    let item = part
        .propose_result(Command::cancel_instance(key), now_millis())
        .await
        .expect("the cancel commits");
    assert!(item.error.is_none(), "{:?}", item.error);
    let index = part.raft.metrics().borrow_watched().last_log_index;
    observer
        .raft_registry()
        .get(0)
        .expect("observer hosts p0")
        .raft
        .wait(Some(std::time::Duration::from_secs(30)))
        .applied_index_at_least(index, "the observer applies the end")
        .await
        .expect("the observer catches up");
    kill_every_voter(&nodes).await;
    observer.promote_observer(1).await.expect("promoted");
    assert!(observer.projects_promoted_partition(0));

    let promoted = observer.raft_registry().get(0).expect("promoted p0");
    let engine = promoted.sm_engine().clone();
    let resident = || engine.with(move |j| j.instance(key).is_some());
    assert!(resident().await, "the backfill keeps the shell");
    observer.apply_retirement_watermark(0, u64::MAX, None);
    observer.apply_retirement_digest(0, vec![key]);
    assert!(resident().await, "a projecting member ignores both frames");

    promoted.raft.shutdown().await.expect("clean shutdown");
    let mut detached = false;
    for _ in 0..500 {
        detached = !engine.with(|j| j.has_exporter()).await;
        if detached {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert!(detached, "the exporter of a lost projection is detached");
    assert!(!observer.holds_promoted_shard(0));
    observer.apply_retirement_watermark(0, u64::MAX, None);
    assert!(!resident().await, "a plain replica reaps it");
}

/// Polls `f` exactly once and asserts it is still pending: it is queued on
/// whatever it waits for, in FIFO order for a Tokio mutex.
async fn assert_queued<F: std::future::Future>(f: std::pin::Pin<&mut F>, what: &str) {
    let mut f = Some(f);
    let pending = std::future::poll_fn(|cx| {
        std::task::Poll::Ready(
            f.take()
                .is_some_and(|f| std::future::Future::poll(f, cx).is_pending()),
        )
    })
    .await;
    assert!(pending, "{what} waits for the rebuild lock");
}

/// #3772 gap 1: a rollback decides under the partition's rebuild lock. A
/// superseding announcement that was already queued on that lock when the
/// rollback started installs its receiver first; the rollback must then leave
/// it alone. Red before the fix: the rollback checked its reservation before
/// it took the lock, so it destroyed the newer receiver.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rollback_never_destroys_a_receiver_installed_while_it_waited() {
    let nodes = start_observer_cluster().await;
    let observer = &nodes[OBSERVER as usize];
    let ours = crate::fence::RECOVERY_EPOCH_STRIDE;
    let prev = observer
        .reserve_recovery_epoch(0, ours)
        .expect("the reservation wins");
    let before = observer.raft_registry().get(0).expect("observer hosts p0");

    let held = observer.partition_rebuild_lock(0).lock_owned().await;
    let mut newer = Box::pin(observer.handle_promotion(0, 2 * ours, 1));
    assert_queued(newer.as_mut(), "the superseding announcement").await;
    let undo = crate::promoted_lineage::PromotionRollback {
        epochs: vec![ours],
        reserved: vec![(0, ours, prev)],
        priors: Default::default(),
    };
    let mut rollback = Box::pin(observer.roll_back_observer_promotion(0, &undo, None));
    assert_queued(rollback.as_mut(), "the rollback").await;
    drop(held);

    let (adopted, rolled_back) = tokio::join!(
        async {
            let adopted = newer.await;
            (adopted, observer.raft_registry().get(0).expect("receiver"))
        },
        rollback
    );
    let (adopted, receiver) = adopted;
    assert!(adopted, "the newer lineage is adopted");
    assert!(!Arc::ptr_eq(&before, &receiver), "on a fresh receiver");
    assert_eq!(rolled_back, Vec::<u64>::new(), "nothing of ours is left");
    assert!(
        Arc::ptr_eq(
            &receiver,
            &observer.raft_registry().get(0).expect("observer hosts p0")
        ),
        "the newer lineage's receiver survives the rollback"
    );
    assert!(observer.promotion_epoch_is(0, 2 * ours, 1));
}

/// #4888: the topology names a leader only once it serves. While a manual
/// promotion builds a later partition, the earlier ones already lead their
/// fresh logs but refuse every write and can still be rolled back; the same
/// holds for any other member whose proposals are held.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_topology_reports_a_promoted_leader_only_once_it_serves() {
    async fn reported(node: &ServerImpl, p: u64) -> (String, String) {
        use apis::cluster::GetTopologyResponse as Resp;
        let Ok(Resp::Status200_ObtainsTheCurrentTopologyOfTheClusterTheGatewayIsPartOf(t)) =
            node.get_topology_impl().await
        else {
            panic!("expected 200 topology");
        };
        t.brokers
            .iter()
            .find(|b| b.node_id == OBSERVER as i32)
            .and_then(|b| b.partitions.iter().find(|x| x.partition_id == p as i32 + 1))
            .map(|x| (x.role.clone(), x.health.clone()))
            .expect("the observer lists every partition")
    }
    let view = |role: &str, health: &str| (role.to_string(), health.to_string());

    let nodes = start_observer_cluster().await;
    let observer = &nodes[OBSERVER as usize];
    assert!(
        eventually(|| (0..3).all(|p| leader_view(&nodes[0], p).is_some())).await,
        "every partition elects a leader"
    );
    kill_every_voter(&nodes).await;

    let held = observer.partition_rebuild_lock(2).lock_owned().await;
    let promoting = {
        let observer = observer.clone();
        tokio::spawn(async move { observer.promote_observer(1).await })
    };
    assert!(
        eventually(|| observer.observer_lineage_staged(2)).await,
        "partitions 0 and 1 are staged, partition 2 is building"
    );
    for p in 0..2u64 {
        assert!(observer.i_lead_raft(p), "p{p} leads its fresh log");
        assert_eq!(
            reported(observer, p).await,
            view("follower", "unhealthy"),
            "p{p} is staged, not published"
        );
    }
    drop(held);
    promoting
        .await
        .expect("the promotion task does not panic")
        .expect("promoted");
    for p in 0..3u64 {
        assert_eq!(
            reported(observer, p).await,
            view("leader", "healthy"),
            "p{p} is published"
        );
    }

    let part = observer.raft_registry().get(0).expect("promoted p0");
    part.hold_proposals();
    assert_eq!(
        reported(observer, 0).await,
        view("follower", "unhealthy"),
        "a leader that refuses every write"
    );
    part.release_proposals();
    assert_eq!(reported(observer, 0).await, view("leader", "healthy"));
}

/// What happens to partition 0, already staged, while partition 2 builds.
#[derive(Clone, Copy, PartialEq)]
enum StagedInterference {
    /// A higher-epoch announcement adopts another node's lineage.
    Superseded,
    /// The staged core terminates.
    ShutDown,
}

/// Runs a promotion of the observer that is stopped at partition 2 while
/// `interference` hits the already staged partition 0, then checks that
/// publish refuses and rolls back only the lineages it still reserves.
async fn publish_revalidates_staged_partitions(interference: StagedInterference, durable: bool) {
    let nodes = start_observer_cluster().await;
    let observer = &nodes[OBSERVER as usize];
    let root = tempfile::tempdir().expect("tempdir");
    if durable {
        set_promotion_root(observer, root.path());
    }
    assert!(
        eventually(|| (0..3).all(|p| leader_view(&nodes[0], p).is_some())).await,
        "every partition elects a leader"
    );
    kill_every_voter(&nodes).await;

    let held = observer.partition_rebuild_lock(2).lock_owned().await;
    let promoting = {
        let observer = observer.clone();
        tokio::spawn(async move { observer.promote_observer(1).await })
    };
    assert!(
        eventually(|| observer.observer_lineage_staged(2)).await,
        "partitions 0 and 1 are staged, partition 2 is building"
    );
    let staged = observer.raft_registry().get(0).expect("staged p0");
    assert!(staged.proposals_held(), "p0 is staged, not published");
    let newer_epoch = 2 * crate::fence::RECOVERY_EPOCH_STRIDE;
    match interference {
        StagedInterference::Superseded => {
            assert!(observer.handle_promotion(0, newer_epoch, 1).await);
        }
        StagedInterference::ShutDown => {
            staged.raft.shutdown().await.expect("clean shutdown");
        }
    }
    let after = observer.raft_registry().get(0).expect("p0 member");
    drop(held);

    let superseded = interference == StagedInterference::Superseded;
    let result = tokio::time::timeout(std::time::Duration::from_secs(60), promoting)
        .await
        .expect("the promotion ends")
        .expect("the promotion task does not panic");
    assert_eq!(
        result.err(),
        Some(crate::ObserverPromotionError::Failed {
            partition: 0,
            rolled_back: if superseded {
                vec![1, 2]
            } else {
                vec![0, 1, 2]
            },
        }),
        "a promotion whose staged member is gone is refused as a whole"
    );
    let current = observer.raft_registry().get(0).expect("p0 member");
    assert_eq!(
        Arc::ptr_eq(&after, &current),
        superseded,
        "only a newer lineage's receiver is preserved"
    );
    assert_eq!(observer.promotion_epoch_is(0, newer_epoch, 1), superseded);
    for p in 0..3u64 {
        assert!(!observer.i_lead_raft(p), "p{p} is not left promoted");
        assert!(!observer.observer_lineage_staged(p), "p{p} is unstaged");
        assert!(
            !observer.projects_promoted_partition(p),
            "p{p} is not projected"
        );
    }
    if durable {
        assert_eq!(crate::promoted_lineage::read_marker(root.path()), Ok(None));
        for p in 0..3u64 {
            assert!(
                !crate::promoted_lineage::member_dir(root.path(), p).exists(),
                "p{p}'s staged lineage is discarded"
            );
        }
    }
}

/// #3772 gap 2: an earlier staged partition superseded while a later one
/// builds. Red before the fix: an in-memory promotion published anyway and
/// reported success.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn publish_refuses_when_a_staged_partition_was_superseded() {
    publish_revalidates_staged_partitions(StagedInterference::Superseded, false).await;
}

/// The same over a data root: the marker is never committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn durable_publish_refuses_when_a_staged_partition_was_superseded() {
    publish_revalidates_staged_partitions(StagedInterference::Superseded, true).await;
}

/// #3772: publish revalidates the installed member too, not only the
/// reservation: a staged core that terminated is never reported as promoted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn publish_refuses_when_a_staged_core_terminated() {
    publish_revalidates_staged_partitions(StagedInterference::ShutDown, false).await;
}

/// #3772: the publish decision and the publication are one step under every
/// partition's rebuild lock. While any of them is held nothing is published,
/// and an announcement that takes its lock first is always seen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn publish_waits_for_every_partition_rebuild_lock() {
    let nodes = start_observer_cluster().await;
    let observer = &nodes[OBSERVER as usize];
    let ours = crate::fence::RECOVERY_EPOCH_STRIDE;
    let mut parts = Vec::new();
    let mut reserved = Vec::new();
    for p in 0..3u64 {
        let prev = observer.reserve_recovery_epoch(p, ours).expect("reserved");
        reserved.push((p, ours, prev));
        let (part, epoch) = observer
            .promote_partition_local(p, ours, true)
            .await
            .expect("staged");
        parts.push((p, epoch, part));
    }
    let staged = crate::StagedObserverLineages::new(observer.staged_observer_lineages.clone());
    let held = observer.partition_rebuild_lock(1).lock_owned().await;
    let mut newer = Box::pin(observer.handle_promotion(1, 2 * ours, 1));
    assert_queued(newer.as_mut(), "the superseding announcement").await;
    let undo = crate::promoted_lineage::PromotionRollback {
        epochs: vec![ours; 3],
        reserved,
        priors: Default::default(),
    };
    let mut publish = Box::pin(observer.publish_promoted_lineage(
        None,
        (u64::from(OBSERVER), 1, 3),
        &parts,
        &undo,
        staged,
    ));
    assert_queued(publish.as_mut(), "publish").await;
    assert!(
        parts.iter().all(|(_, _, part)| part.proposals_held()),
        "nothing is published while a rebuild lock is held elsewhere"
    );
    drop(held);
    let (adopted, published) = tokio::join!(newer, publish);
    assert!(adopted);
    assert_eq!(
        published.err(),
        Some(crate::ObserverPromotionError::Failed {
            partition: 1,
            rolled_back: vec![0, 2],
        })
    );
    assert!(observer.promotion_epoch_is(1, 2 * ours, 1));
}

/// #3772: a hand-off moves the register and the vote without the rebuild
/// lock, so a staged lineage must decline it, like a published one does:
/// otherwise it could leave between publish's validation and the publication.
/// Red before the fix: the staged member accepted the request and transferred
/// its vote.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_staged_partition_declines_an_automatic_handoff() {
    let nodes = start_observer_cluster().await;
    let observer = &nodes[OBSERVER as usize];
    let ours = crate::fence::RECOVERY_EPOCH_STRIDE;
    let staged = crate::StagedObserverLineages::new(observer.staged_observer_lineages.clone());
    assert!(staged.stage_unless_handing_off(&observer.handoff_gated, 0));
    observer.reserve_recovery_epoch(0, ours).expect("reserved");
    let (part, _) = observer
        .promote_partition_local(0, ours, true)
        .await
        .expect("staged");
    assert!(
        eventually(|| observer.i_lead_raft(0)).await,
        "the staged member leads its own group"
    );
    let addr = observer
        .engine
        .topology()
        .peer_addr(1)
        .expect("node 1 is configured")
        .to_string();
    observer.handle_handoff_request(0, 1, addr).await;
    assert!(observer.i_lead_raft(0), "the staged member keeps its vote");
    assert!(
        observer.promotion_epoch_is(0, ours, u64::from(OBSERVER)),
        "the reservation is untouched"
    );
    assert!(part.proposals_held());
}

/// #4447: two observers promoted CONCURRENTLY while every voter is down.
/// Each asks the other for its lineages before either reserved anything, so
/// on `main` both answers were empty and both promoted, leaving two leaders
/// of every partition. A promotion now reserves before it asks, and a node
/// with a live reservation reports itself, so at most one succeeds. A refused
/// promotion releases its reservation, so a retry works.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_connected_observers_promoted_concurrently_never_both_lead() {
    let nodes = start_cluster_with_observers(&[3, 4]).await;
    assert!(
        eventually(|| (0..3).all(|p| leader_view(&nodes[0], p).is_some())).await,
        "every partition elects a leader"
    );
    for i in 0..3u32 {
        for (j, node) in nodes.iter().enumerate() {
            if j as u32 != i {
                node.peers.fail_node(i).await;
            }
        }
        for o in [3u32, 4] {
            nodes[i as usize].peers.fail_node(o).await;
        }
        for p in 0..3u64 {
            if let Some(part) = nodes[i as usize].raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
    let (a, b) = (&nodes[3], &nodes[4]);
    let (ra, rb) = tokio::join!(a.promote_observer(1), b.promote_observer(2));
    assert!(
        !(ra.is_ok() && rb.is_ok()),
        "both observers promoted at once: {ra:?} / {rb:?}"
    );
    for p in 0..3u64 {
        assert!(
            !(a.i_lead_raft(p) && b.i_lead_raft(p)),
            "two leaders of p{p}"
        );
    }
    // Every reservation was released: a node that was refused reports no
    // live reservation, and if both were refused a retry promotes.
    if ra.is_err() && rb.is_err() {
        assert!(!a.promotion_reserved(), "A released its reservation");
        assert!(!b.promotion_reserved(), "B released its reservation");
        let report = a
            .promote_observer(1)
            .await
            .expect("a retry promotes once the concurrent attempts are refused");
        assert!(report.iter().all(|r| r.promoted), "{report:?}");
    } else if ra.is_err() {
        assert!(
            !a.promotion_reserved(),
            "the refused A released its reservation"
        );
    } else {
        assert!(
            !b.promotion_reserved(),
            "the refused B released its reservation"
        );
    }
    for node in &nodes {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

/// #4447 (case 2): an observer that has reserved a promotion but not yet
/// committed it reports itself, so a peer whose discovery runs in that window
/// cannot see "no incumbents" and promote too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_observer_mid_promotion_reports_itself_to_a_peer() {
    let nodes = start_cluster_with_observers(&[3, 4]).await;
    assert!(
        eventually(|| (0..3).all(|p| leader_view(&nodes[0], p).is_some())).await,
        "every partition elects a leader"
    );
    let a = &nodes[3];
    let me = serde_json::json!(3);
    let before = a.promotion_lineages_report();
    assert_eq!(before.0, 200);
    assert!(
        !before.1["incumbents"]
            .as_array()
            .is_some_and(|l| l.contains(&me)),
        "an idle observer does not report itself: {before:?}"
    );
    {
        let _reservation = a.reserve_promotion();
        let during = a.promotion_lineages_report();
        assert_eq!(during.0, 200);
        assert!(
            during.1["incumbents"]
                .as_array()
                .is_some_and(|l| l.contains(&me)),
            "a reserving observer reports itself: {during:?}"
        );
    }
    assert!(!a.promotion_reserved(), "dropping the guard releases it");
    // #4447: a partition skipped at bootstrap (a fenced log) leaves the lineage
    // state incomplete, so the node must not report an incumbent list that
    // leaves it out.
    let part = a.raft_registry().remove_for_test(1).expect("p1 hosted");
    assert_eq!(
        a.promotion_lineages_report().0,
        503,
        "an unhosted partition makes the report inconclusive"
    );
    a.raft_registry().insert(part);
    for node in &nodes {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

/// #4447: the race made deterministic. Both observers have reserved (as
/// `promote_observer` does first) and BOTH run discovery before either
/// installs an epoch: each must still see the other as a witness. With the
/// reservation report removed both lists are empty and this turns red.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reserved_observers_discover_each_other_before_either_promotes() {
    let nodes = start_cluster_with_observers(&[3, 4]).await;
    assert!(
        eventually(|| (0..3).all(|p| leader_view(&nodes[0], p).is_some())).await,
        "every partition elects a leader"
    );
    let (a, b) = (&nodes[3], &nodes[4]);
    let _ra = a.reserve_promotion();
    let _rb = b.reserve_promotion();
    let (ta, tb) = (a.engine.topology().clone(), b.engine.topology().clone());
    let (va, vb) = tokio::join!(a.promotion_voters(&ta), b.promotion_voters(&tb));
    let (va, vb) = (va.expect("A discovers"), vb.expect("B discovers"));
    assert!(va.contains(&4), "A must consult the reserving B: {va:?}");
    assert!(vb.contains(&3), "B must consult the reserving A: {vb:?}");
    for node in &nodes {
        for p in 0..3u64 {
            if let Some(part) = node.raft_registry().get(p) {
                part.raft.shutdown().await.ok();
            }
        }
    }
}

/// #4303 (R9238): after a restart, a delayed ACK reaches a durable core
/// whose COMMITTED membership is not available yet (here: none was ever
/// committed, the state a reopened voter is in until its core task loads
/// the log). The effective membership in the metrics is empty, which used
/// to classify the core as a non-voter and so as disposable. The role is
/// now read only from the committed membership, and a missing one is
/// Unknown, decided like a voter: the member directory and the core stay.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delayed_ack_before_committed_membership_keeps_the_durable_log() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::LeaderDurable).await;
    let node = &nodes[1];
    let topology = node.engine.topology();
    let p = (0..3u64)
        .find(|p| topology.leader_of(*p) == topology.node_id)
        .expect("an owned partition");
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    let observer = u64::from(OBSERVER);
    let me = 1u64;
    if let Some(old) = node.raft_registry().get(p) {
        old.raft.shutdown().await.ok();
    }
    let engine = node
        .engine
        .local_for_partition(p)
        .expect("owned engine")
        .clone();
    let transport = node.raft_transport_for_start().await;
    let member_dir = crate::promoted_lineage::member_dir(root.path(), p);
    let core = Arc::new(
        crate::raft::RaftPartition::bootstrap_member(
            me,
            p,
            engine,
            transport,
            Some(member_dir.clone()),
        )
        .await
        .expect("a durable core on the member directory"),
    );
    node.raft_registry().insert(core.clone());
    assert!(core.has_durable_log());
    assert!(!crate::adopted_lineage::is_recorded(root.path(), p));

    node.handle_handoff_ack(p, 99, true, Some(observer)).await;

    assert!(
        !crate::adopted_lineage::is_recorded(root.path(), p),
        "no intent marks the directory for discard at boot"
    );
    let kept = node.raft_registry().get(p).expect("core");
    assert!(Arc::ptr_eq(&kept, &core), "the core is not retired");
    assert!(member_dir.is_dir(), "the member directory is intact");
    core.raft.shutdown().await.ok();
    shutdown_cluster(&nodes, handles).await;
}

/// #4303 (R9238): a promotion is adopted but its durable predecessor is
/// still installed (its retirement timed out). The hand-off reservation on
/// the existing adoption entry now honours `HandoffIntent.discard_old`: it
/// keeps the directory and persists reserved and preparing in one write, so
/// once the predecessor is gone the normal teardown decision replaces it
/// and the retry completes and confirms (it used to stay refused forever).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handoff_after_a_timed_out_retirement_completes_on_retry() {
    let (nodes, _peers, handles) = boot_observer_cluster(ReplicationMode::LeaderDurable).await;
    let node = &nodes[1];
    let topology = node.engine.topology();
    let p = (0..3u64)
        .find(|p| topology.leader_of(*p) == topology.node_id)
        .expect("an owned partition");
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(node, root.path());
    let observer = u64::from(OBSERVER);
    assert!(node.handle_promotion(p, 99, observer).await, "adopted");
    // The predecessor did not retire: a durable core is still installed.
    if let Some(old) = node.raft_registry().get(p) {
        old.raft.shutdown().await.ok();
    }
    let engine = node
        .engine
        .local_for_partition(p)
        .expect("owned engine")
        .clone();
    let transport = node.raft_transport_for_start().await;
    let member_dir = crate::promoted_lineage::member_dir(root.path(), p);
    let predecessor = Arc::new(
        crate::raft::RaftPartition::bootstrap_member(
            1,
            p,
            engine,
            transport,
            Some(member_dir.clone()),
        )
        .await
        .expect("a durable predecessor"),
    );
    node.raft_registry().insert(predecessor.clone());

    node.handle_handoff_ack(p, 99, true, Some(observer)).await;

    let read = || {
        crate::adopted_lineage::read_record(root.path())
            .expect("readable")
            .and_then(|r| r.of(p))
    };
    let entry = read().expect("reserved entry");
    assert!(entry.handoff_reserved, "reserved");
    assert!(
        !entry.handoff_preparing,
        "the teardown replaced the predecessor and the hand-off confirmed"
    );
    let receiver = node.raft_registry().get(p).expect("receiver");
    assert!(
        !Arc::ptr_eq(&receiver, &predecessor),
        "predecessor replaced"
    );
    assert!(receiver.has_durable_log(), "the receiver is durable");
    receiver.raft.shutdown().await.ok();
    shutdown_cluster(&nodes, handles).await;
}

/// #4517 review: a manual re-promotion reserves the new epoch while the old
/// log's member still leads. A mark sent in that window would carry the old
/// log's index under the new lineage; delivered once the replica follows the
/// new log, it would reap an instance that ended there unprojected. So no mark
/// leaves a partition whose observer lineage is only staged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_staged_repromotion_sends_no_retirement_mark() {
    let nodes = start_cluster_with_observers(&[3, 4]).await;
    let (a, b) = (&nodes[3], &nodes[4]);
    assert!(
        eventually(|| (0..3).all(|p| leader_view(&nodes[0], p).is_some())).await,
        "every partition elects a leader"
    );
    let leader = &nodes[leader_view(&nodes[0], 0).expect("p0 leader") as usize];
    deploy_obs(leader).await;
    assert!(await_observer_learner(leader, 0).await, "A learns");
    create_obs_on(leader, 0).await;
    applies_leader_log(a, leader).await;
    // Every voter dies; the observers keep their link to each other.
    for i in 0..3u32 {
        for (j, node) in nodes.iter().enumerate() {
            if j as u32 != i {
                node.peers.fail_node(i).await;
            }
        }
        for o in [3u32, 4] {
            nodes[i as usize].peers.fail_node(o).await;
        }
    }
    shutdown_partitions(&[&nodes[0], &nodes[1], &nodes[2]]).await;

    let stride = crate::fence::RECOVERY_EPOCH_STRIDE;
    a.promote_observer(1).await.expect("promoted");
    let old_log = a.raft_registry().get(0).expect("promoted p0");
    for _ in 0..12 {
        create_obs_instance(&old_log, 0).await;
    }
    let old = a.mark_origins().read(0).expect("A leads the old log");
    assert_eq!(old.lineage.epoch, stride);
    let old_index = applied_index(old_log.sm_engine()).await;

    // A dead core on another partition makes the promotion repeatable; p0's
    // rebuild waits, so its old member leads under the reserved epoch.
    let dead = a.raft_registry().get(2).expect("promoted p2");
    dead.raft.shutdown().await.expect("clean shutdown");
    let held = a.partition_rebuild_lock(0).lock_owned().await;
    let promoting = {
        let a = a.clone();
        tokio::spawn(async move { a.promote_observer(2).await })
    };
    assert!(
        eventually(|| a.promotion_epoch_is(0, 2 * stride, 3)).await,
        "the re-promotion reserved p0"
    );
    assert!(a.observer_lineage_staged(0));
    assert!(
        a.projects_promoted_partition(0),
        "the old member still leads and projects p0"
    );
    let delayed = a.mark_origins().read(0).map(|o| o.mark(old_index));
    drop(held);
    promoting
        .await
        .expect("the promotion task does not panic")
        .expect("re-promoted");

    // End an instance on the new log, below the delayed mark's index.
    let new_log = a.raft_registry().get(0).expect("re-promoted p0");
    let new = a.mark_origins().read(0).expect("published: marks resume");
    assert_eq!(new.lineage.epoch, 2 * stride);
    assert_eq!((new.term, new.leader), (old.term, old.leader));
    let key = new_log
        .sm_engine()
        .with(|j| j.state().instances.keys().copied().next_back())
        .await
        .expect("an instance is resident");
    let item = new_log
        .propose_result(Command::cancel_instance(key), now_millis())
        .await
        .expect("the cancel commits");
    assert!(item.error.is_none(), "{:?}", item.error);
    assert!(applied_index(new_log.sm_engine()).await <= old_index);
    while applied_index(new_log.sm_engine()).await < old_index {
        create_obs_instance(&new_log, 0).await;
    }
    assert!(
        eventually(|| b.mark_origins().read(0) == Some(new)).await,
        "B follows the new log"
    );
    applies_leader_log(b, a).await;
    let replica = b.engine_handle_for(0).expect("B replicates p0");
    let ended = replica
        .with(move |j| {
            j.instance(key)
                .is_some_and(|i| i.state != nanobpmn_engine_core::ProcessInstanceState::Active)
        })
        .await;
    assert!(ended, "B keeps the ended instance");

    b.apply_retirement_watermark(0, u64::MAX, delayed);
    assert!(
        replica.with(move |j| j.instance(key).is_some()).await,
        "a mark sent during the re-promotion must not reap an unprojected end"
    );
    assert_eq!(delayed, None, "a staged partition sends no mark");
    shutdown_partitions(&[a, b]).await;
}

#[path = "observer_rf3_handoff_crash_matrix.rs"]
mod handoff_crash_matrix;

#[path = "observer_rf3_handoff_incumbent_crash_matrix.rs"]
mod handoff_incumbent_crash_matrix;

/// #4312 review: `dispatch_raft_rpc` must check suspension AFTER every await
/// that follows the Raft dispatch. An await after the check (the snapshot
/// feature sync blocks on another partition's engine probe) lets an adoption
/// suspend the member in between, and the abandoned lineage's leader then
/// counts the acknowledgement. Red before the fix: the snapshot feature sync
/// awaited after the check.
#[test]
fn the_suspension_gate_is_the_last_step_before_a_raft_answer() {
    let src = include_str!("../main.rs");
    let start = src
        .find("pub async fn dispatch_raft_rpc(")
        .expect("dispatch_raft_rpc");
    let body = &src[start..];
    let end = body.find("\n    }\n").expect("end of dispatch_raft_rpc");
    let body = &body[..end];
    let gate = body
        .find("if part.is_suspended()")
        .expect("the suspension gate");
    let dispatch = body
        .find("crate::raft_net::dispatch(")
        .expect("the raft dispatch");
    assert!(dispatch < gate, "the gate follows the dispatch");
    assert!(
        !body[gate..].contains(".await"),
        "an await after the suspension gate reopens the #4312 window"
    );
}

#[path = "observer_rf3_adoption_failure_matrix.rs"]
mod adoption_failure_matrix;

#[path = "observer_rf3_gated_legacy_log.rs"]
mod gated_legacy_log;

#[path = "observer_rf3_hand_back_failure.rs"]
mod hand_back_failure;

#[path = "observer_rf3_durable_hand_back.rs"]
mod durable_hand_back;

/// #5100: an observer learns what the lineage it copies gave up, and says so
/// when the operator made it lead that lineage.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_promoted_observer_reports_what_its_lineage_gave_up() {
    use crate::self_promotion::GaveUp;
    let nodes = start_served_cluster_in_mode(&[OBSERVER], ReplicationMode::LeaderDurable)
        .await
        .nodes;
    let observer = &nodes[OBSERVER as usize];
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(observer, root.path());
    seed_every_partition(&nodes).await;
    let loss = |report: &serde_json::Value| report["partitions"]["0"]["gave_up"].clone();
    let report = observer.replica_lineage_report(None).await;
    assert_eq!(loss(&report), "Unknown", "{report}");

    let leader = observer.engine.topology().leader_of(0) as usize;
    nodes[leader].follow_loss(0, GaveUp::Lost(7));
    observer.track_observed_losses().await;
    let lost = serde_json::json!({ "Lost": 7 });
    let report = observer.replica_lineage_report(None).await;
    assert_eq!(loss(&report), lost, "{report}");

    kill_every_voter(&nodes).await;
    observer.promote_observer(5).await.expect("promoted");
    let report = observer.replica_lineage_report(None).await;
    assert_eq!(loss(&report), lost, "{report}");
    assert_eq!(report["partitions"]["0"]["leads"], true, "{report}");
    shutdown_partitions(&[observer]).await;
}

/// #5109: an observer is promoted that does not know what its lineage gave up:
/// its leader was never asked, or spoke of a newer lineage, which the observer
/// did not receive. It says that it does not know, also after a restart, and
/// names neither "nothing" nor the other lineage's loss.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_promoted_observer_does_not_guess_what_its_lineage_gave_up() {
    use crate::self_promotion::GaveUp;
    for newer_reported in [false, true] {
        let nodes = start_served_cluster_in_mode(&[OBSERVER], ReplicationMode::LeaderDurable)
            .await
            .nodes;
        let observer = &nodes[OBSERVER as usize];
        let root = tempfile::tempdir().expect("tempdir");
        set_promotion_root(observer, root.path());
        seed_every_partition(&nodes).await;
        if newer_reported {
            let id = observer.engine.topology().leader_of(0);
            let leader = &nodes[id as usize];
            leader
                .promotion_epoch
                .lock()
                .expect("register")
                .insert(0, (9, u64::from(id)));
            leader.follow_loss(0, GaveUp::Lost(9));
            let report = leader.replica_lineage_report(None).await;
            let told = &report["partitions"]["0"];
            assert_eq!(told["history"]["epoch"], 9, "{report}");
            assert_eq!(told["gave_up"], serde_json::json!({ "Lost": 9 }));
            observer.track_observed_losses().await;
        }
        kill_every_voter(&nodes).await;
        observer.promote_observer(5).await.expect("promoted");
        let unknown = async |node: &ServerImpl, when: &str| {
            let report = node.replica_lineage_report(None).await;
            let told = &report["partitions"]["0"];
            assert_eq!(told["leads"], true, "{when}: {report}");
            assert_eq!(told["gave_up"], "Unknown", "{when}: {report}");
        };
        unknown(observer, "promoted").await;

        crash_members(observer).await;
        let mut again = restart_process(observer);
        again.replication_mode = ReplicationMode::LeaderDurable;
        set_promotion_root(&again, root.path());
        boot_restarted(&again).await;
        assert!(eventually(|| again.i_lead_raft(0)).await, "it leads again");
        unknown(&again, "restarted").await;
        shutdown_partitions(&[observer, &again]).await;
    }
}

/// #5100: a promoted observer adopts the lineage of another observer, which
/// does not say what it gave up, and crashes right after it recorded that. Boot
/// discards the directory then, so the copy is marked to be kept before the
/// record: of partition 0 while its member runs, of partition 1 when the
/// announcement comes before a restarted process hosts a member.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_promoted_observer_marks_its_copy_before_it_records_an_adoption() {
    const OTHER: u32 = OBSERVER + 1;
    let nodes = start_served_cluster_in_mode(&[OBSERVER, OTHER], ReplicationMode::LeaderDurable)
        .await
        .nodes;
    let observer = &nodes[OBSERVER as usize];
    let root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(observer, root.path());
    seed_every_partition(&nodes).await;
    kill_every_voter(&nodes).await;
    observer.peers.fail_node(OTHER).await;
    observer.promote_observer(5).await.expect("promoted");
    for p in [0, 1] {
        let log = observer.raft_registry().get(p).expect("promoted");
        create_obs_instance(&log, p).await;
    }
    let newer = observer
        .current_app_epoch(0)
        .max(observer.current_app_epoch(1))
        + 1_000;
    // Stops right after the record, like a crash there.
    let adopt = async |node: &ServerImpl, p: u64| {
        node.fail_receiver_rebuild_for_test
            .store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(!node.handle_promotion(p, newer, u64::from(OTHER)).await);
        assert!(crate::adopted_lineage::is_recorded(root.path(), p));
        let dir = node.raft_member_dir(p).expect("dir");
        assert!(dir.exists(), "p{p}: nothing is discarded yet");
        assert!(dir.with_extension("keep.json").exists(), "p{p}: not marked");
    };
    let restarted = async |node: &ServerImpl| {
        crash_members(node).await;
        let mut node = restart_process(node);
        node.replication_mode = ReplicationMode::LeaderDurable;
        set_promotion_root(&node, root.path());
        let topology = node.engine.topology().clone();
        node.recover_promoted_lineage_at_boot(&topology);
        node.recover_adopted_lineages_at_boot(&topology);
        node
    };
    let kept = |p: u64| {
        let prefix = format!("p{p}.diverged-");
        std::fs::read_dir(root.path().join("raft"))
            .expect("listing")
            .filter_map(Result::ok)
            .filter(|e| e.file_name().to_string_lossy().starts_with(&prefix))
            .count()
    };

    adopt(observer, 0).await;
    let second = restarted(observer).await;
    assert_eq!(kept(0), 1);
    assert!(second.raft_registry().get(1).is_none(), "not hosted yet");
    adopt(&second, 1).await;
    let third = restarted(&second).await;
    assert_eq!(kept(1), 1);
    shutdown_partitions(&[observer, &second, &third]).await;
}

/// #5100: an observer knows what the lineage of its leader gave up,
/// but received only a part of it when every voter is lost. Promoted from that
/// part, it leads a lineage with a loss of its own, also after a restart. The
/// owner returns with the whole copy, which names the older loss: it is kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_owner_keeps_its_copy_when_an_observer_was_promoted_from_a_part() {
    use crate::self_promotion::GaveUp;
    let nodes = start_served_cluster_in_mode(&[OBSERVER], ReplicationMode::LeaderDurable)
        .await
        .nodes;
    let observer = &nodes[OBSERVER as usize];
    let owner_id = observer.engine.topology().leader_of(0);
    let owner = &nodes[owner_id as usize];
    let root = tempfile::tempdir().expect("tempdir");
    let owner_root = tempfile::tempdir().expect("tempdir");
    set_promotion_root(observer, root.path());
    set_promotion_root(owner, owner_root.path());
    // Everything is hosted already: only reads the empty disk.
    owner.read_lineages_at_boot(|_| false).await;
    seed_every_partition(&nodes).await;
    // The members of this fixture are in memory; a promoted one is durable.
    owner.promote_partition(0, 1).await;
    let log = owner.raft_registry().get(0).expect("the owner's member");
    assert!(log.has_durable_log());
    let owner_dir = owner.raft_member_dir(0).expect("dir");
    let (epoch, _) = crate::self_promotion::recorded(&owner_dir).expect("readable");
    let epoch = epoch.expect("stamped");
    crate::self_promotion::stamp(&owner_dir, epoch, GaveUp::Lost(7)).expect("stamped");
    owner.follow_loss(0, GaveUp::Lost(7));
    create_obs_on(owner, 0).await;
    let part = log
        .raft
        .metrics()
        .borrow_watched()
        .last_log_index
        .expect("entries")
        + 1;
    for _ in 0..5 {
        create_obs_on(owner, 0).await;
    }
    let entries = log
        .raft
        .metrics()
        .borrow_watched()
        .last_log_index
        .expect("entries")
        + 1;

    // The observer restarts and is sent a part of its first copy only.
    *observer
        .rebuild_depth_probe
        .cut_first_copy
        .lock()
        .expect("probe lock") = Some((0, part));
    let old = observer.raft_registry().get(0).expect("a member");
    old.crash().await.expect("a crash");
    drop(old);
    observer.raft_registry().remove_for_test(0);
    let engine = observer
        .rebuild_engine_for_receiver(0)
        .await
        .expect("engine");
    // Only a rebuild in a running process leaves this mark, not a restart.
    observer
        .unseeded_replicas
        .lock()
        .expect("unseeded lock")
        .remove(&0);
    let transport = observer.raft_transport_for_start().await;
    let receiver = crate::raft::RaftPartition::bootstrap_fresh_receiver(
        u64::from(OBSERVER),
        0,
        engine,
        transport,
    )
    .await
    .expect("a fresh receiver");
    observer.install_member(Arc::new(receiver));
    assert!(await_observer_learner(owner, 0).await, "observer learns p0");
    let received = observer.raft_registry().get(0).expect("the receiver");
    received
        .raft
        .wait(Some(SETUP_WAIT))
        .applied_index_at_least(Some(part - 1), "the observer applies its part")
        .await
        .expect("a part");
    let last = received.raft.metrics().borrow_watched().last_log_index;
    assert_eq!(last, Some(part - 1), "not all {entries} entries");
    observer.follow_loss(0, GaveUp::Unknown);
    observer.track_observed_losses().await;
    let report = observer.replica_lineage_report(None).await;
    let known = serde_json::json!({ "Lost": 7 });
    assert_eq!(report["partitions"]["0"]["gave_up"], known, "{report}");
    assert_eq!(report["partitions"]["0"]["caught_up"], false, "{report}");

    kill_every_voter(&nodes).await;
    let promoted = observer.promote_observer(5).await.expect("promoted");
    let newer = promoted[0].epoch;

    // The owner returns on its disk and follows the observer.
    log.crash().await.expect("the owner stopped");
    drop(log);
    owner.raft_registry().remove_for_test(0);
    owner.promotion_epoch.lock().expect("register").remove(&0);
    owner.restart_lineage_gate();
    set_link(&nodes, owner_id, OBSERVER, true).await;
    owner.read_lineages_at_boot(|_| false).await;
    let copy = owner.known_disk_copy(0).expect("a copy");
    assert!(copy.0 < newer && copy.1 >= entries, "{copy:?}");
    let adopted = owner.handle_promotion(0, newer, u64::from(OBSERVER)).await;
    assert!(adopted, "adopted");
    let kept: Vec<_> = std::fs::read_dir(owner_root.path().join("raft"))
        .expect("listing")
        .filter_map(Result::ok)
        .filter(|e| {
            let name = e.file_name();
            name.to_string_lossy().starts_with("p0.diverged-")
        })
        .collect();
    assert_eq!(kept.len(), 1, "{kept:?}");
    let found = crate::self_promotion::inspect(&kept[0].path(), false).expect("a copy");
    assert!(found.history.entries >= entries, "{found:?}");

    let dir = observer.raft_member_dir(0).expect("dir");
    let (_, loss) = crate::self_promotion::recorded(&dir).expect("readable");
    assert!(
        matches!(loss, GaveUp::Lost(id) if id != 7),
        "a loss of its own is on disk: {loss:?}"
    );
    let loss = serde_json::to_value(loss).expect("json");
    let report = observer.replica_lineage_report(None).await;
    assert_eq!(report["partitions"]["0"]["gave_up"], loss, "{report}");

    // The restarted observer resumes the lineage with the same loss.
    crash_members(observer).await;
    let mut restarted = restart_process(observer);
    restarted.replication_mode = ReplicationMode::LeaderDurable;
    set_promotion_root(&restarted, root.path());
    for i in 0..3u32 {
        restarted.peers.fail_node(i).await;
    }
    boot_restarted(&restarted).await;
    let report = restarted.replica_lineage_report(None).await;
    assert_eq!(report["partitions"]["0"]["gave_up"], loss, "{report}");
    shutdown_partitions(&[&restarted, owner]).await;
}
