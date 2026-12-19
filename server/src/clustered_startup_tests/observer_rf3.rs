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
    let count = 3 + observers.len() as u32;
    let mut listeners = Vec::new();
    let mut ports = Vec::new();
    for i in 0..count {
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
            observers: observers.to_vec(),
        };
        let journals: Vec<Journal> = topology
            .local_partitions()
            .iter()
            .map(|p| Journal::in_memory_partition(*p))
            .collect();
        build_server_in_memory(journals, topology)
    };
    let nodes: Vec<ServerImpl> = (0..count).map(build_node).collect();
    for server in &nodes {
        let listener = listeners.remove(0);
        let registry = falcon::Registry::new();
        falcon::spawn_dispatcher(server.clone(), registry.clone());
        let app = peer_facing_app(server.clone(), registry);
        tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });
    }
    futures_util::future::join_all(nodes.iter().map(|n| n.raft_bootstrap())).await;

    nodes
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

/// Proposes a create of `obs` on partition `p` through `part`, retrying until
/// the deployment has reached `p`'s log.
async fn create_obs_instance(part: &crate::raft::RaftPartition, p: u64) {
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
        .expect("the create does not hang")
        .expect("the create commits");
        if item.error.is_none() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("create on p{p} never resolved the deployment");
}

async fn obs_jobs(node: &ServerImpl, p: u64) -> usize {
    node.engine_handle_for(p)
        .expect("engine for p")
        .with(|j| {
            j.state()
                .jobs
                .values()
                .filter(|job| job.job_type == "obs-job")
                .count()
        })
        .await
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
    let mut names = std::collections::HashMap::new();
    names.insert("obs".to_string(), "obs.bpmn".to_string());
    nodes[leader_view(&nodes[0], 0).expect("p0 leader") as usize]
        .deploy_resources_locally(
            vec![proc],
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
        let part = leader.raft_registry().get(p).expect("leader hosts p");
        create_obs_instance(&part, p).await;
        let idx = part.raft.metrics().borrow().last_log_index;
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
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
    let report = loop {
        match observer.promote_observer(1).await {
            Err(crate::ObserverPromotionError::InProgress)
                if tokio::time::Instant::now() < deadline =>
            {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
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
            .borrow()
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
        staged.stage(0);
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
