//! #3577 / ADR 0072: a non-voting observer node on a REAL in-process Raft
//! cluster — three voters (RF=3, `quorum`) plus one observer.
//!
//! - no partition is owned or led by the observer, and it is never a voter;
//! - it hosts a learner member of every partition's group, and every
//!   committed entry reaches its replica engine;
//! - cutting the observer off has no effect on availability: writes keep
//!   committing on the voters' quorum.

use super::*;

const OBSERVER: u32 = 3;

fn leader_view(node: &ServerImpl, p: u64) -> Option<u64> {
    node.raft_registry()
        .get(p)
        .and_then(|part| part.raft.metrics().borrow().current_leader)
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn observer_learns_every_partition_and_never_votes_owns_or_leads() {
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
    let build_node = |node_id: u32| {
        let topology = cluster::Topology {
            node_id,
            peers: peers.clone(),
            num_partitions: 3,
            replication_factor: 3,
            observers: vec![OBSERVER],
        };
        let journals: Vec<Journal> = topology
            .local_partitions()
            .iter()
            .map(|p| Journal::in_memory_partition(*p))
            .collect();
        build_server_in_memory(journals, topology)
    };
    let nodes = [build_node(0), build_node(1), build_node(2), build_node(3)];
    let observer = &nodes[OBSERVER as usize];
    assert!(
        observer.engine.topology().local_partitions().is_empty(),
        "the observer owns nothing"
    );
    for server in &nodes {
        let listener = listeners.remove(0);
        let registry = falcon::Registry::new();
        falcon::spawn_dispatcher(server.clone(), registry.clone());
        let app = peer_facing_app(server.clone(), registry);
        tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });
    }
    tokio::join!(
        nodes[0].raft_bootstrap(),
        nodes[1].raft_bootstrap(),
        nodes[2].raft_bootstrap(),
        nodes[3].raft_bootstrap()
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
            eventually(|| {
                let m = part.raft.metrics().borrow().membership_config.clone();
                m.membership()
                    .learner_ids()
                    .any(|l| l == u64::from(OBSERVER))
            })
            .await,
            "the observer is a learner of p{p}"
        );
        let m = part.raft.metrics().borrow().membership_config.clone();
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
                .borrow()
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
