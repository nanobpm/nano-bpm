//! #4902: a job activated for a stream worker that never got it must not stay
//! leased to that worker for the whole lock timeout.
//!
//! Every test uses a lock of [`LOCK_MS`], far longer than the test may run, so
//! the job can only come back because it was given up, never by lease expiry.

use nanobpmn_engine_core::{Command, Key, partition_of};
use openraft::async_runtime::WatchReceiver as _;

use super::*;
use crate::{ActivationPolicy, Journal, TickPath, build_server_in_memory, cluster};

#[path = "falcon_undelivered_rf3_tests.rs"]
mod rf3;

pub(crate) const LOCK_MS: u64 = 600_000;
pub(crate) const JOB_TYPE: &str = "undelivered-work";

const BPMN: &str = r#"
  <bpmn:definitions
      xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
      xmlns:zeebe="http://camunda.org/schema/zeebe/1.0"
      xmlns:bpmndi="http://www.omg.org/spec/BPMN/20100524/DI"
      xmlns:dc="http://www.omg.org/spec/DD/20100524/DC"
      xmlns:di="http://www.omg.org/spec/DD/20100524/DI">
    <bpmn:process id="undelivered">
      <bpmn:startEvent id="s" />
      <bpmn:serviceTask id="t">
        <bpmn:extensionElements><zeebe:taskDefinition type="undelivered-work" /></bpmn:extensionElements>
      </bpmn:serviceTask>
      <bpmn:endEvent id="e" />
      <bpmn:sequenceFlow id="f0" sourceRef="s" targetRef="t" />
      <bpmn:sequenceFlow id="f1" sourceRef="t" targetRef="e" />
    </bpmn:process>
    <bpmndi:BPMNDiagram id="d">
      <bpmndi:BPMNPlane id="p" bpmnElement="undelivered">
        <bpmndi:BPMNShape id="s_di" bpmnElement="s"><dc:Bounds x="100" y="100" width="36" height="36" /></bpmndi:BPMNShape>
        <bpmndi:BPMNShape id="t_di" bpmnElement="t"><dc:Bounds x="190" y="78" width="100" height="80" /></bpmndi:BPMNShape>
        <bpmndi:BPMNShape id="e_di" bpmnElement="e"><dc:Bounds x="350" y="100" width="36" height="36" /></bpmndi:BPMNShape>
        <bpmndi:BPMNEdge id="f0_di" bpmnElement="f0"><di:waypoint x="136" y="118" /><di:waypoint x="190" y="118" /></bpmndi:BPMNEdge>
        <bpmndi:BPMNEdge id="f1_di" bpmnElement="f1"><di:waypoint x="290" y="118" /><di:waypoint x="350" y="118" /></bpmndi:BPMNEdge>
      </bpmndi:BPMNPlane>
    </bpmndi:BPMNDiagram>
  </bpmn:definitions>"#;

fn connection(id: ConnId) -> (Arc<Connection>, mpsc::Receiver<ServerFrame>) {
    let (tx, rx) = mpsc::channel::<ServerFrame>(8);
    let conn = Arc::new(Connection {
        id,
        tx,
        subs: Mutex::new(HashMap::new()),
        submission_outstanding: AtomicI64::new(0),
        submission_window: 0,
        create_slots: Arc::new(tokio::sync::Semaphore::new(0)),
        await_slots: Arc::new(tokio::sync::Semaphore::new(8)),
        limits: FalconLimits::client_from_env(),
        closed: AtomicBool::new(false),
        disconnected: tokio::sync::watch::channel(false).0,
        peer_stops: tokio::sync::watch::Sender::new(false),
        wants_redispatch: Arc::new(AtomicBool::new(false)),
        last_seen_ms: AtomicU64::new(0),
        reply_overflow: Arc::new(AtomicUsize::new(0)),
        shutdown: Notify::new(),
    });
    (conn, rx)
}

/// Registers a worker with credit for every job of a test in its own registry.
async fn subscribed(
    server: &ServerImpl,
    worker: &str,
    with_lease: bool,
) -> (Arc<Registry>, Arc<Connection>, mpsc::Receiver<ServerFrame>) {
    let registry = Registry::new();
    let (conn, rx) = connection(1);
    registry.register(conn.clone());
    handle_client_frame(
        server,
        &registry,
        &conn,
        worker,
        ClientFrame::Subscribe {
            job_type: JOB_TYPE.into(),
            with_lease,
            job_credits: 8,
            fetch_variable: None,
            timeout: Some(LOCK_MS),
            worker: Some(worker.into()),
            tenant_ids: None,
            tenant_filter: None,
        },
        Channel::Client,
    )
    .await;
    (registry, conn, rx)
}

pub(crate) async fn single_node() -> ServerImpl {
    let server = build_server_in_memory(
        vec![Journal::in_memory_partition(0)],
        cluster::Topology::single(1),
    );
    deploy(&server).await;
    server
}

pub(crate) async fn deploy(server: &ServerImpl) {
    server
        .deploy_centralized(
            vec![("undelivered.bpmn".into(), BPMN.into())],
            "<default>".into(),
        )
        .await
        .expect("deploy");
}

/// Creates one instance on `server`; returns its key.
pub(crate) async fn create(server: &ServerImpl) -> Key {
    server
        .create_for_stream(Some("undelivered".into()), None, Default::default())
        .await
        .expect("create")
        .0
}

/// Whether the job of `instance` was ever activated, on its leader `owner`.
async fn was_activated(owner: &ServerImpl, instance: Key) -> bool {
    owner
        .engine_handle_for(partition_of(instance))
        .expect("the owner hosts the partition")
        .with(move |journal| {
            journal
                .state()
                .jobs
                .values()
                .any(|job| job.instance_key == instance && job.activated)
        })
        .await
}

/// Runs the owner's clock tick until another worker is offered the job of
/// `instance`; false when it stays leased.
async fn offered_to_another(
    owner: &ServerImpl,
    path: TickPath,
    with_lease: bool,
    instance: Key,
) -> bool {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while std::time::Instant::now() < deadline {
        owner.clock_tick(path, now_millis(), true).await;
        let jobs = owner
            .activate_for_stream_with_lease(JOB_TYPE, "next", 1, LOCK_MS, None, with_lease)
            .await;
        if jobs
            .iter()
            .any(|j| j.process_instance_key.0 == instance.to_string())
        {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    false
}

/// The connection dies while the pass activates for it: `send_job` is refused.
#[tokio::test]
async fn a_job_refused_by_a_gone_connection_is_offered_to_the_next_worker() {
    for with_lease in [true, false] {
        let server = single_node().await;
        let instance = create(&server).await;
        let (registry, _conn, rx) = subscribed(&server, "gone", with_lease).await;
        // The writer has just stopped: the connection is not unregistered yet.
        drop(rx);
        dispatch_jobs(&server, &registry).await;
        assert!(
            was_activated(&server, instance).await,
            "the pass must have activated the job for the gone worker"
        );
        assert!(
            offered_to_another(&server, TickPath::Local, with_lease, instance).await,
            "with_lease={with_lease}: the job stayed leased to a worker that never got it"
        );
    }
}

/// A write fails while the reader still awaits a command, so only the writer
/// notices. The connection must be gone BEFORE its queued job is released, or
/// the dispatcher leases that job to the dead stream again and again.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_write_ends_the_connection_before_its_jobs_are_released() {
    let (server, key) = raft_node_with_a_job().await;
    let (registry, conn, rx) = subscribed(&server, "gone", true).await;
    // The write that fails is this frame or the writer's own first heartbeat,
    // so the job behind it is still queued.
    assert!(conn.send(ServerFrame::Heartbeat));
    dispatch_jobs(&server, &registry).await;
    assert!(
        lock_deadline(&server, key).await.is_some(),
        "the job is leased to the worker"
    );
    let broken = Box::pin(futures_util::sink::unfold(
        (),
        |(), _: Message| async move { Err::<(), ()>(()) },
    ));
    let writer = writer_task(
        conn.wants_redispatch.clone(),
        broken,
        rx,
        Arc::new(Notify::new()),
        conn.disconnected.subscribe(),
    );
    let park = crate::rest::JobPark::default();
    let ended = tokio::spawn(crate::rest::BEFORE_LOCK_END.scope(
        park.clone(),
        end_with_writer(server.clone(), registry.clone(), conn.clone(), writer),
    ));
    tokio::time::timeout(Duration::from_secs(10), park.reached.notified())
        .await
        .expect("the queued job is being released");
    assert_eq!(
        registry.connection_count(),
        0,
        "no pass can lease a job to the dead stream once its jobs are released"
    );
    tokio::time::timeout(Duration::from_secs(10), conn.shutdown.notified())
        .await
        .expect("the reader is told to stop");

    park.resume.notify_one();
    ended.await.expect("the release ends");
    server.clock_tick(TickPath::Raft, now_millis(), true).await;
    dispatch_jobs(&server, &registry).await;
    let next = activated(&server, "next", LOCK_MS, true).await;
    assert_eq!(next.job_key, key.to_string());
}

/// Activates the one job for `worker`; returns it as the gateway saw it.
async fn activated(
    server: &ServerImpl,
    worker: &str,
    lock_ms: u64,
    with_lease: bool,
) -> UndeliveredJob {
    let jobs = server
        .try_activate(JOB_TYPE, worker, 1, lock_ms, None, with_lease)
        .await;
    UndeliveredJob::of(jobs.first().expect("the job is available"))
}

/// The deadline of the job's current lock, on its leader.
pub(crate) async fn lock_deadline(owner: &ServerImpl, job_key: Key) -> Option<u64> {
    owner
        .engine_handle_for(partition_of(job_key))
        .expect("the owner hosts the partition")
        .with(move |journal| journal.state().jobs.get(&job_key).and_then(|j| j.deadline))
        .await
}

/// A queued job whose lock expired and was taken by the next worker before the
/// cleanup ran: the late release must not end the new worker's lock, whichever
/// of the two activations has a lease token.
#[tokio::test]
async fn a_late_release_never_ends_a_later_activation() {
    for (old_lease, new_lease) in [(false, true), (true, false), (false, false), (true, true)] {
        let server = single_node().await;
        create(&server).await;
        let stale = activated(&server, "gone", 1, old_lease).await;
        tokio::time::sleep(Duration::from_millis(5)).await;
        server.clock_tick(TickPath::Local, now_millis(), true).await;
        // A token-free worker is only offered a job without a token, so the
        // (true, false) case reuses the stale token on a token-free lock.
        let mut stale = stale;
        if old_lease && !new_lease {
            let server = single_node().await;
            create(&server).await;
            let current = activated(&server, "next", LOCK_MS, false).await;
            stale.job_key = current.job_key.clone();
            assert_kept(&server, stale, &current).await;
            continue;
        }
        // The same worker name: only the activation itself differs.
        let current = activated(&server, "gone", LOCK_MS, new_lease).await;
        assert_eq!(stale.job_key, current.job_key);
        assert_kept(&server, stale, &current).await;
    }
}

async fn assert_kept(server: &ServerImpl, stale: UndeliveredJob, current: &UndeliveredJob) {
    let key: Key = current.job_key.parse().expect("key");
    let granted = lock_deadline(server, key).await;
    assert!(granted.is_some());
    release_undelivered_jobs(server, vec![stale]).await;
    assert_eq!(
        lock_deadline(server, key).await,
        granted,
        "the later activation keeps its whole lock"
    );
    release_undelivered_jobs(server, vec![current.clone()]).await;
    assert!(
        lock_deadline(server, key)
            .await
            .is_some_and(|d| Some(d) < granted),
        "its own release does end it"
    );
}

/// A cluster of `count` nodes in which every node leads one partition.
async fn boot_nodes(count: u32, num_partitions: u64, replication_factor: u32) -> Vec<ServerImpl> {
    let mut listeners = Vec::new();
    let mut peers = Vec::new();
    for _ in 0..count {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        peers.push(crate::test_peer_url::peer_url(
            listener.local_addr().expect("addr").port(),
        ));
        listeners.push(listener);
    }
    let nodes: Vec<ServerImpl> = (0..count)
        .map(|node_id| {
            let topology = cluster::Topology::genesis(cluster::ClusterSettings {
                node_id,
                peers: peers.clone(),
                num_partitions,
                replication_factor,
                observers: Vec::new(),
            });
            let journals = topology
                .local_partitions()
                .iter()
                .map(|p| Journal::in_memory_partition(*p))
                .collect();
            let mut node = build_server_in_memory(journals, topology);
            node.activation_policy = ActivationPolicy::Auto;
            node
        })
        .collect();
    for (node, listener) in nodes.iter().zip(listeners) {
        let app = crate::clustered_startup_tests::peer_facing_app(node.clone(), Registry::new());
        tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });
    }
    futures_util::future::join_all(nodes.iter().map(ServerImpl::raft_bootstrap)).await;
    let settled = std::time::Instant::now() + Duration::from_secs(20);
    while nodes.iter().any(|node| node.led_partitions().len() != 1) {
        assert!(std::time::Instant::now() < settled, "one leader per node");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    nodes
}

/// The same for a job of a partition led by ANOTHER node: the gateway whose
/// worker went away must give the lease back to the partition's leader.
#[tokio::test]
async fn a_peers_job_refused_by_a_gone_connection_is_offered_to_the_next_worker() {
    let nodes = boot_nodes(2, 2, 2).await;
    let (owner, gateway) = (&nodes[0], &nodes[1]);
    deploy(owner).await;

    for with_lease in [true, false] {
        // Creates rotate over the partitions: take one on a partition the
        // gateway does not lead.
        let mut instance = create(owner).await;
        if !owner.led_partitions().contains(&partition_of(instance)) {
            instance = create(owner).await;
        }
        assert!(
            owner.led_partitions().contains(&partition_of(instance)),
            "creates rotate over both partitions"
        );
        let (registry, _conn, rx) = subscribed(gateway, "gone", with_lease).await;
        drop(rx);
        let activated = std::time::Instant::now() + Duration::from_secs(10);
        while !was_activated(owner, instance).await {
            assert!(
                std::time::Instant::now() < activated,
                "the gateway pulls the job from its peer"
            );
            dispatch_jobs(gateway, &registry).await;
        }
        assert!(
            offered_to_another(owner, TickPath::Raft, with_lease, instance).await,
            "with_lease={with_lease}: the job stayed leased to a worker that never got it"
        );
        assert_release_reaches_the_log_only_if_durable(owner, gateway, instance, with_lease).await;
    }
}

/// Followers never saw a soft lock, so they would refuse a replicated change to
/// it that the leader accepts, and the replicas would diverge. Releases the
/// current activation (by "next") and compares the partition's log.
async fn assert_release_reaches_the_log_only_if_durable(
    owner: &ServerImpl,
    follower: &ServerImpl,
    instance: Key,
    with_lease: bool,
) {
    let p = partition_of(instance);
    let (key, activation) = owner
        .engine_handle_for(p)
        .expect("the owner hosts the partition")
        .with(move |journal| {
            let state = journal.state();
            let job = state
                .jobs
                .values()
                .find(|job| job.instance_key == instance)
                .expect("the job");
            (
                job.key,
                nanobpmn_engine_core::ActivationIdentity {
                    worker: job.worker.clone().expect("worker"),
                    activated_at: job.activated_at.expect("locked"),
                    lease_token: job.lease_token.clone(),
                },
            )
        })
        .await;
    let part = owner.raft.get(p).expect("the owner hosts the partition");
    let last_log = || part.raft.metrics().borrow_watched().last_log_index;
    // Nothing else writes to this partition: the test drives every tick itself.
    let before = last_log();
    assert_eq!(
        owner.release_job_activation(key, activation, 0).await,
        Ok(true)
    );
    if !with_lease {
        assert_eq!(last_log(), before, "a soft lock is never ended in the log");
        return;
    }
    assert!(last_log() > before, "a durable lock is ended in the log");
    let ended = lock_deadline(owner, key).await;
    let applied = std::time::Instant::now() + Duration::from_secs(10);
    while lock_deadline(follower, key).await != ended {
        assert!(
            std::time::Instant::now() < applied,
            "the follower ends the same lock"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(part.divergence().is_none());
}

/// A single Raft member that leads partition 0, with the job of one instance.
pub(crate) async fn raft_node_with_a_job() -> (ServerImpl, Key) {
    let topology = cluster::Topology::genesis(cluster::ClusterSettings {
        node_id: 0,
        peers: vec!["http://127.0.0.1:1".into()],
        num_partitions: 1,
        replication_factor: 1,
        observers: Vec::new(),
    });
    let server = build_server_in_memory(vec![Journal::in_memory_partition(0)], topology);
    server.raft_bootstrap().await;
    let settled = std::time::Instant::now() + Duration::from_secs(20);
    while server.led_partitions().is_empty() {
        assert!(std::time::Instant::now() < settled, "the member leads");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    deploy(&server).await;
    let instance = create(&server).await;
    let key = server
        .engine_handle_for(0)
        .expect("hosted")
        .with(move |journal| {
            let jobs = &journal.state().jobs;
            jobs.values()
                .find(|job| job.instance_key == instance)
                .map(|job| job.key)
        })
        .await
        .expect("the job");
    (server, key)
}

/// A new leader can have its predecessor's activation in the log and not yet in
/// its engine: the job still looks free. The release must wait for it, not drop.
#[tokio::test(flavor = "multi_thread")]
async fn a_release_waits_for_a_committed_activation_that_is_not_applied_yet() {
    let (server, key) = raft_node_with_a_job().await;
    let handle = server.engine_handle_for(0).expect("hosted");
    let part = server.raft.get(0).expect("hosted");
    // Hold the engine, so nothing committed from here on is applied.
    let (held_tx, held) = tokio::sync::oneshot::channel::<()>();
    let (resume, resumed) = std::sync::mpsc::channel::<()>();
    let holder = tokio::spawn({
        let handle = handle.clone();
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

    let now = now_millis();
    let activation = nanobpmn_engine_core::ActivationIdentity {
        worker: "gone".into(),
        activated_at: now,
        lease_token: None,
    };
    // The first poll queues the release's comparison, ahead of the apply.
    let mut release = Box::pin(server.release_job_activation(key, activation, now + LOCK_MS));
    assert!(futures_util::poll!(release.as_mut()).is_pending());
    let before = part.raft.metrics().borrow_watched().last_log_index;
    let proposal = tokio::spawn({
        let part = part.clone();
        async move {
            // Straight into the log, as the predecessor left it: a proposal of
            // this member would first ask the engine.
            let entry = crate::raft::ReplicatedCommand::new(
                Command::ActivateJobsByKey {
                    job_keys: vec![key],
                    worker: "gone".into(),
                    timeout: LOCK_MS,
                    now,
                    fetch_variables: Vec::new(),
                    with_lease: false,
                },
                now,
            );
            part.raft
                .client_write(crate::raft::ReplicatedBatch::new(vec![entry]))
                .await
                .map(|written| written.data.items.iter().all(|item| item.error.is_none()))
                .map_err(|e| e.to_string())
        }
    });
    let logged = std::time::Instant::now() + Duration::from_secs(10);
    while part.raft.metrics().borrow_watched().last_log_index == before {
        assert!(std::time::Instant::now() < logged, "the entry is logged");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    resume.send(()).expect("the engine is held");

    assert_eq!(release.await, Ok(true), "the activation was released");
    holder.await.expect("holder");
    assert!(proposal.await.expect("proposal").expect("activated"));
    assert!(
        lock_deadline(&server, key)
            .await
            .is_none_or(|deadline| deadline < now + LOCK_MS),
        "the job stayed leased to a worker that never got it"
    );
}

/// This node compares the activation, loses its leadership, and leads again
/// before it proposes the end of the lock. Meanwhile another leader gave the job
/// to the next worker. Neither activation has a lease token, so nothing in the
/// command itself protects the later one.
#[tokio::test(flavor = "multi_thread")]
async fn a_release_compared_in_an_earlier_term_never_ends_a_later_activation() {
    let (server, key) = raft_node_with_a_job().await;
    let part = server.raft.get(0).expect("hosted");
    let activate = |worker: &str, now: u64| Command::ActivateJobsByKey {
        job_keys: vec![key],
        worker: worker.into(),
        timeout: LOCK_MS,
        now,
        fetch_variables: Vec::new(),
        with_lease: false,
    };
    let identity = |worker: &str, activated_at: u64| nanobpmn_engine_core::ActivationIdentity {
        worker: worker.into(),
        activated_at,
        lease_token: None,
    };
    let commit = async |command: Command, now: u64| {
        let applied = part.propose_result(command, now).await.expect("committed");
        assert_eq!(applied.error, None);
    };
    let granted = now_millis();
    commit(activate("gone", granted), granted).await;

    let park = crate::rest::JobPark::default();
    let release = tokio::spawn(crate::rest::BEFORE_LOCK_END.scope(park.clone(), {
        let server = server.clone();
        let stale = identity("gone", granted);
        async move {
            server
                .release_job_activation(key, stale, granted + LOCK_MS)
                .await
        }
    }));
    park.reached.notified().await;

    let compared_in = part.raft.metrics().borrow_watched().current_term;
    part.raft.runtime_config().elect(false);
    part.depose_for_test(9).await.expect("deposed");
    part.raft
        .trigger()
        .elect(false)
        .await
        .expect("a new election");
    part.raft
        .wait(Some(Duration::from_secs(10)))
        .metrics(
            |m| m.current_term > compared_in && m.state == openraft::ServerState::Leader,
            "leads again in a later term",
        )
        .await
        .expect("re-elected");
    // Written to the log as the other leader would have: the release holds this
    // node's activation guard.
    let expired = granted + LOCK_MS + 1;
    commit(Command::ExpireJobs { now: expired }, expired).await;
    commit(activate("next", expired), expired).await;
    assert_eq!(lock_deadline(&server, key).await, Some(expired + LOCK_MS));

    park.resume.notify_one();
    let outcome = release.await.expect("the release ends");
    assert_eq!(
        lock_deadline(&server, key).await,
        Some(expired + LOCK_MS),
        "the later activation keeps its whole lock"
    );
    assert_eq!(outcome.map_err(|(status, _)| status), Err(503));

    // Compared in the current term, a release does end the lock.
    assert_eq!(
        server
            .release_job_activation(key, identity("next", expired), expired + LOCK_MS)
            .await,
        Ok(true)
    );
    assert!(
        lock_deadline(&server, key)
            .await
            .is_none_or(|deadline| deadline < expired + LOCK_MS)
    );
}

/// After a takeover the new leader knows a soft lease from its predecessor's
/// digest only. A release ends it whether or not it was recovered yet, and the
/// next tick must not recover it again.
#[tokio::test]
async fn a_lease_known_from_a_digest_is_released_for_good() {
    for recovered_first in [false, true] {
        let (server, key) = raft_node_with_a_job().await;
        let now = now_millis();
        server.record_lease_digest(
            0,
            vec![(key, now + LOCK_MS)],
            vec![(key, "gone".into())],
            vec![(key, now)],
            now,
        );
        if recovered_first {
            server.run_lease_digest(now).await;
            assert_eq!(lock_deadline(&server, key).await, Some(now + LOCK_MS));
        }
        let activation = |activated_at| nanobpmn_engine_core::ActivationIdentity {
            worker: "gone".into(),
            activated_at,
            lease_token: None,
        };
        assert_eq!(
            server
                .release_job_activation(key, activation(now - 1), now + LOCK_MS)
                .await,
            Ok(false),
            "another activation is not the digest's"
        );
        assert_eq!(
            server
                .release_job_activation(key, activation(now), now + LOCK_MS)
                .await,
            Ok(true)
        );
        let handle = server.engine_handle_for(0).expect("hosted");
        handle
            .with(|journal| journal.expire_jobs(now_millis()))
            .await;
        server.run_lease_digest(now_millis()).await;
        assert_eq!(
            lock_deadline(&server, key).await,
            None,
            "recovered_first={recovered_first}: the released lease came back"
        );
    }
}

/// A digest its former leader sent before it learned of the takeover can arrive
/// after the release, whether or not this leader knew the lease until then.
#[tokio::test]
async fn a_late_digest_never_brings_a_released_lease_back() {
    for known_before in [false, true] {
        let (server, key) = raft_node_with_a_job().await;
        let now = now_millis();
        let digest = |activated_at| {
            server.record_lease_digest(
                0,
                vec![(key, now + LOCK_MS)],
                vec![(key, "gone".into())],
                vec![(key, activated_at)],
                now,
            );
        };
        if known_before {
            digest(now);
            server.run_lease_digest(now).await;
        }
        let activation = nanobpmn_engine_core::ActivationIdentity {
            worker: "gone".into(),
            activated_at: now,
            lease_token: None,
        };
        assert_eq!(
            server
                .release_job_activation(key, activation, now + LOCK_MS)
                .await,
            Ok(known_before)
        );
        let handle = server.engine_handle_for(0).expect("hosted");
        handle
            .with(|journal| journal.expire_jobs(now_millis()))
            .await;

        digest(now);
        server.run_lease_digest(now_millis()).await;
        assert_eq!(
            lock_deadline(&server, key).await,
            None,
            "known_before={known_before}: the released lease came back"
        );

        digest(now + 1);
        server.run_lease_digest(now_millis()).await;
        assert_eq!(
            lock_deadline(&server, key).await,
            Some(now + LOCK_MS),
            "another activation of the same job is still recovered"
        );

        server.run_lease_digest(now + LOCK_MS).await;
        let released = server.released_leases.lock().expect("released leases");
        assert!(
            released.is_empty(),
            "a release is kept no longer than its lock"
        );
    }
}

/// Recovering a lease may read a cold instance from storage. The node-wide lease
/// tables must stay free meanwhile, for the releases of the other partitions.
#[test]
fn no_lease_table_is_locked_while_a_lease_is_recovered() {
    let released = std::sync::Mutex::new(HashMap::from([(0, crate::ReleasedLeases::default())]));
    let digest = crate::ReceivedDigest {
        leases: [(1, 100), (2, 200)].into(),
        workers: HashMap::new(),
        activated_at: HashMap::new(),
    };
    let mut recovered = Vec::new();
    crate::recover_digest_leases(&released, 0, &digest, |job_key, deadline, _, _| {
        assert!(released.try_lock().is_ok(), "the table is locked");
        recovered.push((job_key, deadline));
    });
    assert_eq!(recovered, [(1, 100), (2, 200)]);
}

/// One digest can name released and open leases of many jobs. Each job is judged
/// by its own activation and deadline.
#[test]
fn a_digest_recovers_exactly_the_leases_that_were_not_released() {
    const JOBS: u64 = 4096;
    let activation = |activated_at| nanobpmn_engine_core::ActivationIdentity {
        worker: "gone".into(),
        activated_at,
        lease_token: None,
    };
    let mut released = crate::ReleasedLeases::default();
    for key in 0..JOBS {
        match key % 4 {
            0 => {}                                                    // never released
            1 => assert!(released.add(key, &activation(key + 1), 10)), // another activation
            _ => assert!(released.add(key, &activation(key), 10)),
        }
    }
    let digest = crate::ReceivedDigest {
        leases: (0..JOBS).map(|key| (key, 1000 + key)).collect(),
        workers: (0..JOBS).map(|key| (key, "gone".to_string())).collect(),
        activated_at: (0..JOBS).map(|key| (key, key)).collect(),
    };
    let open: Vec<_> = (0..JOBS)
        .filter(|key| key % 4 < 2)
        .map(|key| (key, 1000 + key))
        .collect();
    assert_eq!(released.unreleased(&digest), open);

    // Each release is now kept until its own job's deadline in the digest.
    released.prune(1000 + JOBS / 2);
    let mut kept: Vec<_> = released.0.into_keys().collect();
    kept.sort_unstable();
    let expected: Vec<_> = (JOBS / 2 + 1..JOBS).filter(|key| key % 4 >= 2).collect();
    assert_eq!(kept, expected);
}

/// The leader reads an activated job for its worker in a later turn than the
/// activation. A timeout update in between moves the deadline, but the gateway
/// must still name the activation it was given, also through a peer's answer.
#[tokio::test]
async fn a_timeout_update_before_the_projection_does_not_hide_the_activation() {
    for through_peer in [false, true] {
        let (server, key) = raft_node_with_a_job().await;
        let offer = activated(&server, "gone", LOCK_MS, true).await;
        let granted = nanobpmn_engine_core::ActivationIdentity {
            worker: "gone".into(),
            activated_at: offer.activated_at.expect("locked"),
            lease_token: offer.job_lease_token.clone(),
        };
        server
            .update_job_core(
                key,
                crate::rest::JobChanges {
                    retries: None,
                    timeout: Some(2 * LOCK_MS as i64),
                    priority: None,
                },
                None,
                None,
            )
            .await
            .expect("the timeout is updated");
        let handle = server.engine_handle_for(0).expect("hosted");
        let mut jobs: Vec<crate::GrantedJob> =
            ServerImpl::project_activated(&handle, vec![(key, granted)])
                .await
                .into_iter()
                .map(|job| crate::GrantedJob::project(job, None))
                .collect();
        assert_eq!(jobs.len(), 1, "the activation still holds the job");
        if through_peer {
            jobs = crate::GrantedJob::from_peer_body(crate::GrantedJob::peer_body(&jobs, 0));
        }
        release_undelivered_jobs(&server, jobs.iter().map(UndeliveredJob::of).collect()).await;
        assert!(
            lock_deadline(&server, key)
                .await
                .is_some_and(|deadline| deadline <= now_millis()),
            "through_peer={through_peer}: the job stayed leased to a worker that never got it"
        );
    }
}

/// This node commits an activation and pauses before it reads the job for its
/// worker. Meanwhile the lock ends and another leader gives the job to the next
/// worker. The first worker must not be offered the job under the next worker's
/// identity: when that push fails, the cleanup would end the next worker's lock.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_taken_before_the_projection_is_not_offered_to_the_first_worker() {
    // The next worker has another name, or the same one.
    for (next, with_lease) in [
        ("next", false),
        ("next", true),
        ("gone", false),
        ("gone", true),
    ] {
        let case = format!("next={next} with_lease={with_lease}");
        let (mut server, key) = raft_node_with_a_job().await;
        // Through the log also without a lease token.
        server.activation_policy = ActivationPolicy::Always;
        let part = server.raft.get(0).expect("hosted");

        let park = crate::rest::JobPark::default();
        let activation = tokio::spawn(crate::rest::BEFORE_PROJECTION.scope(park.clone(), {
            let server = server.clone();
            async move {
                server
                    .activate_on_raft(0, JOB_TYPE, "gone", 1, LOCK_MS, None, with_lease)
                    .await
            }
        }));
        tokio::time::timeout(Duration::from_secs(10), park.reached.notified())
            .await
            .expect("the activation is committed");
        // Written to the log as the other leader would have: the activation holds
        // this node's activation guard.
        let expired = lock_deadline(&server, key).await.expect("locked") + 1;
        for command in [
            Command::ExpireJobs { now: expired },
            Command::ActivateJobsByKey {
                job_keys: vec![key],
                worker: next.into(),
                timeout: LOCK_MS,
                now: expired,
                fetch_variables: Vec::new(),
                with_lease,
            },
        ] {
            let applied = part
                .propose_result(command, expired)
                .await
                .expect("committed");
            assert_eq!(applied.error, None, "{case}");
        }
        park.resume.notify_one();

        let offered: Vec<_> = activation
            .await
            .expect("the activation ends")
            .into_iter()
            .map(|job| UndeliveredJob::of(&crate::GrantedJob::project(job, None)))
            .collect();
        let offers = offered.len();
        release_undelivered_jobs(&server, offered).await;
        assert_eq!(
            lock_deadline(&server, key).await,
            Some(expired + LOCK_MS),
            "{case}: the next worker keeps its whole lock"
        );
        assert_eq!(offers, 0, "{case}: the first worker lost the job");
    }
}

/// A job frame as the dispatcher queues it.
fn job_frame(key: u64) -> ServerFrame {
    let job = serde_json::json!({
        "jobKey": key.to_string(),
        "worker": "gone",
        "deadline": LOCK_MS,
        FENCE: format!("fence-{key}"),
    });
    ServerFrame::Job {
        job: serde_json::value::to_raw_value(&job).expect("raw job"),
        activated_at: Some(0),
    }
}

const FENCE: &str = "jobLeaseToken";

/// Jobs still queued when the writer stops are undelivered too. The one whose
/// write is cut off is not: the sink took it, so the worker may have it.
#[tokio::test(start_paused = true)]
async fn the_writer_hands_back_only_the_jobs_still_queued() {
    // The sink accepts job 2 and stalls flushing it. Keyed on the job, not on a frame count:
    // the writer's first heartbeat may go out before, between or after them.
    let sink = Box::pin(futures_util::sink::unfold(
        (),
        |(), m: Message| async move {
            if m.to_text().is_ok_and(|text| text.contains("fence-2")) {
                std::future::pending::<()>().await;
            }
            Ok::<_, ()>(())
        },
    ));
    let (tx, rx) = mpsc::channel::<ServerFrame>(8);
    for key in [1, 2] {
        tx.try_send(job_frame(key)).expect("room");
    }
    tx.try_send(ServerFrame::Heartbeat).expect("room");
    tx.try_send(job_frame(3)).expect("room");
    let (gone, gone_rx) = tokio::sync::watch::channel(false);
    let writer = tokio::spawn(writer_task(
        Arc::new(AtomicBool::new(false)),
        sink,
        rx,
        Arc::new(Notify::new()),
        gone_rx,
    ));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!writer.is_finished(), "the second write is stalled");
    gone.send_replace(true);
    let undelivered = writer.await.expect("writer");
    let keys: Vec<&str> = undelivered.iter().map(|j| j.job_key.as_str()).collect();
    assert_eq!(
        keys,
        ["3"],
        "the worker may have job 2, so it keeps its lease"
    );
    assert_eq!(undelivered[0].job_lease_token.as_deref(), Some("fence-3"));
    assert!(tx.is_closed(), "a later push is refused, not lost");
}

/// A forwarded deployment runs on the reader's stack, so the frame dispatch
/// must not keep its own very large debug-build poll frame below it: that
/// overflowed a worker thread's 2 MiB stack and aborted the node in the rolling
/// upgrade harness. Handling the frame took 1500 to 1600 KiB then, and takes
/// 1100 to 1150 KiB now. The bound leaves 768 KiB of a worker's stack for the
/// socket and reader frames beneath the dispatch.
#[test]
fn forwarded_deploy_frame_leaves_room_on_a_worker_stack() {
    // Built on the default stack: only the frame's handling is bounded.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("runtime");
    let server = runtime.block_on(async {
        build_server_in_memory(
            vec![Journal::in_memory_partition(0)],
            cluster::Topology::single(1),
        )
    });
    let handle = runtime.handle().clone();
    let reply = std::thread::Builder::new()
        .stack_size(1280 * 1024)
        .spawn(move || {
            handle.block_on(async {
                let (conn, mut rx) = connection(1);
                handle_client_frame(
                    &server,
                    &Registry::new(),
                    &conn,
                    "peer",
                    ClientFrame::Deploy {
                        corr: 7,
                        resources: vec![("undelivered.bpmn".into(), BPMN.into())],
                        tenant_id: None,
                    },
                    Channel::Cluster,
                )
                .await;
                rx.try_recv().expect("the deploy is answered")
            })
        })
        .expect("spawn")
        .join()
        .expect("handling a deploy frame");
    assert!(
        matches!(
            reply,
            ServerFrame::CommandResult {
                corr: 7,
                status: 200,
                ..
            }
        ),
        "{reply:?}"
    );
}
