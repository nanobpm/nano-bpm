//! The release of an undelivered job on a three-member group whose leader
//! changes (#4970, #5017).
//!
//! Elections of a partition start only where a test starts them or cuts its
//! leader off, and nothing else runs a clock tick.

use nanobpmn_engine_core::{ActivationIdentity, ProcessBuilder};

use super::*;
use crate::clustered_startup_tests::{
    boot_rf3_intake_cluster_with, rf3_harness, rf3_transfer_leadership, transfer_leadership_among,
};

const P: u64 = 0;
const STEP: Duration = Duration::from_secs(20);

struct Cluster {
    nodes: [ServerImpl; 3],
    serve: Vec<tokio::task::JoinHandle<()>>,
}

impl Cluster {
    /// Three nodes with digests, node 0 leading partition [`P`].
    async fn boot(activation: Option<ActivationPolicy>) -> Self {
        let process = ProcessBuilder::new("undelivered")
            .start_event("s")
            .service_task("t", JOB_TYPE)
            .end_event("e")
            .connect("s", "t")
            .connect("t", "e")
            .build()
            .expect("valid process");
        let digest = activation.is_none();
        let (n0, n1, n2, serve) =
            boot_rf3_intake_cluster_with(digest, false, activation, None, vec![process]).await;
        let cluster = Self {
            nodes: [n0, n1, n2],
            serve,
        };
        cluster.lead(0).await;
        cluster
    }

    fn all(&self) -> [&ServerImpl; 3] {
        self.nodes.each_ref()
    }

    async fn lead(&self, to: usize) {
        rf3_transfer_leadership(self.all(), P, to).await;
    }

    fn part(&self, node: usize) -> Arc<crate::raft::RaftPartition> {
        self.nodes[node].raft.get(P).expect("hosted")
    }

    fn leader_seen_by(&self, node: usize) -> Option<u64> {
        self.part(node).current_leader()
    }

    /// Creates an instance on [`P`], led by node 0; returns it and its job, once
    /// every member has it.
    async fn instance(&self) -> (Key, Key) {
        let (events, commit) = self.nodes[0]
            .propose_partition_command(
                nanobpmn_engine_core::compose_key(P, 0),
                Command::create_instance("undelivered"),
                false,
            )
            .await
            .expect("create");
        commit.wait().await;
        rf3_harness::applied_barrier(&self.all()).await;
        events
            .iter()
            .find_map(|event| match event {
                nanobpmn_engine_core::Event::JobCreated {
                    job_key,
                    instance_key,
                    ..
                } => Some((*instance_key, *job_key)),
                _ => None,
            })
            .expect("the job")
    }

    /// Activates the job on node 0 for a worker whose connection refuses it.
    async fn refused(&self, with_lease: bool) -> Vec<UndeliveredJob> {
        let jobs = self.nodes[0]
            .try_activate(JOB_TYPE, "gone", 1, LOCK_MS, None, with_lease)
            .await;
        let (conn, rx) = connection(1);
        drop(rx);
        let refused = refused_jobs(&conn, &jobs);
        assert_eq!(refused.len(), 1, "the push is refused");
        refused
    }

    /// Waits until both followers know the lease from node 0's digest.
    async fn digest_everywhere(&self, job: Key) {
        eventually("the followers have the digest", async || {
            self.nodes[0].run_lease_digest(now_millis()).await;
            self.nodes[1..].iter().all(|node| {
                node.lease_digests
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get(&P)
                    .is_some_and(|digest| digest.leases.contains_key(&job))
            })
        })
        .await;
    }

    /// Every member has applied the leader's log, with the same result.
    async fn assert_replicas_agree(&self) {
        rf3_harness::await_agreed_leaders(&self.all()).await;
        rf3_harness::applied_barrier(&self.all()).await;
        for node in 0..3 {
            assert!(self.part(node).divergence().is_none(), "node {node}");
        }
    }

    async fn shutdown(self) {
        rf3_harness::shutdown(self.nodes.each_ref(), self.serve).await;
    }
}

async fn eventually(what: &str, mut holds: impl AsyncFnMut() -> bool) {
    let deadline = std::time::Instant::now() + STEP;
    while !holds().await {
        assert!(std::time::Instant::now() < deadline, "{what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Runs `release` for a while in which no leader can answer it. An attempt is
/// refused at once then, so a release that is not kept ends in that time.
async fn assert_kept_waiting(release: &mut (impl Future<Output = ()> + Unpin), case: &str) {
    assert!(
        tokio::time::timeout(Duration::from_secs(1), release)
            .await
            .is_err(),
        "{case}: the refused release was dropped"
    );
}

async fn finished(release: impl Future<Output = ()>, case: &str) {
    tokio::time::timeout(STEP, release)
        .await
        .unwrap_or_else(|_| panic!("{case}: the release ends once there is a leader"));
}

/// The push is refused while the partition has no leader at all. Once it has one
/// again, another worker gets the job, far ahead of the lock timeout.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_release_refused_without_a_leader_is_kept_until_there_is_one() {
    for with_lease in [true, false] {
        // The gateway is the former leader, or another member.
        for gateway in [0, 2] {
            let case = format!("with_lease={with_lease} gateway={gateway}");
            let cluster = Cluster::boot(None).await;
            let (instance, job) = cluster.instance().await;
            let undelivered = cluster.refused(with_lease).await;
            if !with_lease {
                cluster.digest_everywhere(job).await;
            }

            // Cut every link and depose the leader, then let each member stand
            // in vain. A leader does not stand (openraft 0.10).
            for node in 0..3 {
                rf3_harness::cut(cluster.all(), node).await;
            }
            for node in 0..3 {
                let part = cluster.part(node);
                part.raft.runtime_config().elect(false);
                if part.current_leader() == Some(node as u64) {
                    part.depose_for_test(9).await.expect("deposed");
                }
                part.raft.trigger().elect(false).await.expect("stands");
            }
            eventually("no member knows a leader", async || {
                (0..3).all(|node| cluster.leader_seen_by(node).is_none())
            })
            .await;

            let server = &cluster.nodes[gateway];
            let mut release = Box::pin(release_undelivered_jobs(server, undelivered));
            assert_kept_waiting(&mut release, &case).await;

            for node in 0..3 {
                rf3_harness::rejoin(cluster.all(), node).await;
            }
            cluster.lead(1).await;
            finished(release, &case).await;
            assert!(
                offered_to_another(&cluster.nodes[1], TickPath::Raft, with_lease, instance).await,
                "{case}: the job stayed leased to a worker that never got it"
            );
            cluster.assert_replicas_agree().await;
            cluster.shutdown().await;
        }
    }
}

/// The leader is lost between the activation and the release (#5017). The new one
/// knows a leader-local lock from the digest only, and a late copy of that digest
/// must not bring it back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_release_after_the_leader_was_lost_reaches_its_successor() {
    for with_lease in [true, false] {
        let case = format!("with_lease={with_lease}");
        let cluster = Cluster::boot(None).await;
        let (instance, job) = cluster.instance().await;
        let undelivered = cluster.refused(with_lease).await;
        // A lock with a token is in the log, never in a digest.
        if !with_lease {
            cluster.digest_everywhere(job).await;
        }
        let late_digest = cluster.nodes[1]
            .lease_digests
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&P)
            .cloned();
        assert_eq!(late_digest.is_none(), with_lease, "{case}");

        rf3_harness::cut(cluster.all(), 0).await;
        let survivors = [&cluster.nodes[1], &cluster.nodes[2]];
        rf3_harness::await_agreed_leaders(&survivors).await;
        let leader = usize::try_from(cluster.leader_seen_by(1).expect("led")).expect("a node");
        let owner = &cluster.nodes[leader];
        let gateway = &cluster.nodes[3 - leader];
        finished(release_undelivered_jobs(gateway, undelivered), &case).await;

        if let Some(digest) = late_digest {
            owner
                .lease_digests
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(P, digest);
        }
        owner.clock_tick(TickPath::Raft, now_millis(), true).await;
        assert!(
            lock_deadline(owner, job)
                .await
                .is_none_or(|deadline| deadline <= now_millis()),
            "{case}: a late digest brought the lease back"
        );
        assert!(
            offered_to_another(owner, TickPath::Raft, with_lease, instance).await,
            "{case}: the job stayed leased to a worker that never got it"
        );
        rf3_harness::rejoin(cluster.all(), 0).await;
        cluster.lead(leader).await;
        cluster.assert_replicas_agree().await;
        cluster.shutdown().await;
    }
}

/// The gateway is a leader that is cut off and does not know yet that it will be
/// replaced. Ending the leader-local lock there is not enough: its successor
/// recovers the lease from the digest.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_release_on_a_cut_off_leader_also_reaches_its_successor() {
    let case = "cut off";
    let cluster = Cluster::boot(None).await;
    let (instance, job) = cluster.instance().await;
    let undelivered = cluster.refused(false).await;
    cluster.digest_everywhere(job).await;

    rf3_harness::cut(cluster.all(), 0).await;
    assert_eq!(cluster.leader_seen_by(0), Some(0), "not aware of it yet");
    let mut release = Box::pin(release_undelivered_jobs(&cluster.nodes[0], undelivered));
    assert_kept_waiting(&mut release, case).await;

    rf3_harness::await_agreed_leaders(&[&cluster.nodes[1], &cluster.nodes[2]]).await;
    let leader = usize::try_from(cluster.leader_seen_by(1).expect("led")).expect("a node");
    let owner = &cluster.nodes[leader];
    owner.run_lease_digest(now_millis()).await;
    assert!(
        lock_deadline(owner, job).await.is_some(),
        "the successor recovered the lease"
    );
    rf3_harness::rejoin(cluster.all(), 0).await;
    cluster.lead(leader).await;
    finished(release, case).await;
    assert!(
        offered_to_another(owner, TickPath::Raft, false, instance).await,
        "the job stayed leased to a worker that never got it"
    );
    cluster.assert_replicas_agree().await;
    cluster.shutdown().await;
}

/// The new leader has the activation in its log but has not applied it when the
/// release arrives: the release must wait for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_release_waits_until_the_new_leader_applied_the_activation() {
    let cluster = Cluster::boot(None).await;
    let (instance, job) = cluster.instance().await;
    // Hold node 1's engine, so that it applies nothing from here on.
    let (held_tx, held) = tokio::sync::oneshot::channel::<()>();
    let (resume, resumed) = std::sync::mpsc::channel::<()>();
    let holder = tokio::spawn({
        let handle = cluster.nodes[1].engine_handle_for(P).expect("hosted");
        async move {
            handle
                .with(move |_| {
                    held_tx.send(()).expect("the test waits");
                    resumed.recv().expect("the test resumes the engine");
                })
                .await;
        }
    });
    held.await.expect("the engine is held");
    let undelivered = cluster.refused(true).await;
    cluster.lead(1).await;
    let metrics = cluster.part(1).raft.metrics().borrow_watched().clone();
    assert!(
        metrics.last_applied.map(|id| id.index) < metrics.last_log_index,
        "the new leader has not applied its log: {metrics:?}"
    );

    let mut release = Box::pin(release_undelivered_jobs(&cluster.nodes[2], undelivered));
    assert_kept_waiting(&mut release, "unapplied").await;
    resume.send(()).expect("the engine is held");
    holder.await.expect("holder");
    finished(release, "unapplied").await;
    assert!(
        lock_deadline(&cluster.nodes[1], job)
            .await
            .is_none_or(|deadline| deadline <= now_millis()),
        "the release ended the lock it waited for"
    );
    assert!(offered_to_another(&cluster.nodes[1], TickPath::Raft, true, instance).await);
    cluster.assert_replicas_agree().await;
    cluster.shutdown().await;
}

/// A leader compares the activation, loses its leadership and regains it before
/// it ends the lock. Meanwhile another leader gave the job to a second worker,
/// whose lock the repeated release must leave alone, with and without a token.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repeated_release_never_ends_the_lock_of_a_second_worker() {
    for with_lease in [true, false] {
        let case = format!("with_lease={with_lease}");
        // Every lock is in the log, also one without a token.
        let cluster = Cluster::boot(Some(ActivationPolicy::Always)).await;
        let (_, job) = cluster.instance().await;
        let undelivered = cluster.refused(with_lease).await;
        let granted = lock_deadline(&cluster.nodes[0], job).await.expect("locked");

        let park = crate::rest::JobPark::default();
        let release = tokio::spawn(crate::rest::BEFORE_LOCK_END.scope(park.clone(), {
            let server = cluster.nodes[0].clone();
            async move { release_undelivered_jobs(&server, undelivered).await }
        }));
        tokio::time::timeout(STEP, park.reached.notified())
            .await
            .expect("the release has compared the activation");

        cluster.lead(1).await;
        let expired = granted + 1;
        for command in [
            Command::ExpireJobs { now: expired },
            Command::ActivateJobsByKey {
                job_keys: vec![job],
                worker: "second".into(),
                timeout: LOCK_MS,
                now: expired,
                fetch_variables: Vec::new(),
                with_lease,
            },
        ] {
            let applied = cluster
                .part(1)
                .propose_result(command, expired)
                .await
                .expect("committed");
            assert_eq!(applied.error, None, "{case}");
        }
        cluster.lead(0).await;
        park.resume.notify_one();
        finished(async { release.await.expect("the release") }, &case).await;

        cluster.assert_replicas_agree().await;
        for node in cluster.all() {
            assert_eq!(
                lock_deadline(node, job).await,
                Some(expired + LOCK_MS),
                "{case}: the second worker keeps its whole lock on every member"
            );
        }
        cluster.shutdown().await;
    }
}

/// A gateway without a member of the partition knows only its first owner. The
/// release must find the leader that took over.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_gateway_outside_the_group_finds_the_new_leader() {
    let nodes = boot_nodes(3, 3, 2).await;
    let gateway = nodes
        .iter()
        .find(|node| node.raft.get(P).is_none())
        .expect("one node has no member");
    let first = gateway.remote_owner_of(P).expect("led elsewhere") as usize;
    let members = nodes[first].engine.topology().members_of(P);
    let next = *members
        .iter()
        .find(|id| **id as usize != first)
        .expect("two members") as usize;
    deploy(&nodes[first]).await;
    let mut instance = create(&nodes[first]).await;
    while partition_of(instance) != P {
        instance = create(&nodes[first]).await;
    }

    transfer_leadership_among(&[&nodes[first], &nodes[next]], P, next).await;

    let granted = eventually_activated(&nodes[next], instance).await;
    let key: Key = granted.job_key.parse().expect("key");
    let activation = ActivationIdentity {
        worker: granted.worker,
        activated_at: granted.activated_at.expect("locked"),
        lease_token: granted.job_lease_token,
    };
    assert_eq!(
        gateway
            .release_job_activation(key, activation, now_millis() + LOCK_MS)
            .await,
        Ok(true)
    );
    assert!(offered_to_another(&nodes[next], TickPath::Raft, true, instance).await);
}

/// The transfer that the scenario above relies on must not leave an election
/// queued on the new leader of a two-member group either: it would depose that
/// leader before the activation or the release.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transfer_in_a_two_member_group_outlasts_a_queued_election() {
    let nodes = boot_nodes(3, 3, 2).await;
    let members: Vec<&ServerImpl> = nodes
        .iter()
        .filter(|node| node.raft.get(P).is_some())
        .collect();
    assert_eq!(members.len(), 2);
    for member in &members {
        let to = rf3_harness::node_id(member) as usize;
        rf3_harness::assert_transfer_outlasts_a_queued_election(&members, P, to).await;
    }
}

/// Activates jobs on `owner` until it gets the one of `instance`.
async fn eventually_activated(owner: &ServerImpl, instance: Key) -> UndeliveredJob {
    let mut found = None;
    eventually("the job is available", async || {
        found = owner
            .activate_for_stream_with_lease(JOB_TYPE, "gone", 1, LOCK_MS, None, true)
            .await
            .into_iter()
            .find(|job| job.process_instance_key.0 == instance.to_string());
        found.is_some()
    })
    .await;
    let job = found.expect("found");
    let key: Key = job.job_key.0.parse().expect("key");
    let activated_at = owner
        .engine_handle_for(P)
        .expect("hosted")
        .with(move |journal| journal.state().jobs.get(&key).and_then(|j| j.activated_at))
        .await;
    UndeliveredJob::of(&crate::GrantedJob { job, activated_at })
}
