//! Requests that depend on an engine or a peer that does not answer are still
//! answered at a shutdown, and no job stays leased to a client that never got it
//! (#5138). Every job lock is far longer than a test may run.

use nano_falcon_protocol::{ClientFrame, cluster_join};
use nanobpmn_engine_core::Key;

use super::*;
use crate::{
    ForwardCreateOutcome, ServerImpl, apis,
    falcon::undelivered_tests::{
        JOB_TYPE, LOCK_MS, create, deploy, lock_deadline, raft_node_with_a_job, single_node,
    },
    models,
    peer_forward_tests::{cluster_topology, serve_cluster_node, silent_cluster_member},
};

fn state() -> &'static Shutdown {
    Box::leak(Box::new(Shutdown::new()))
}

/// The time by which a request is answered: before the drain limit.
const ANSWERED: Duration = Duration::from_secs(5);

/// Keeps an engine busy until the sender is dropped.
async fn hold_engine(server: &ServerImpl, partition: u64) -> std::sync::mpsc::Sender<()> {
    let handle = server.engine_handle_for(partition).expect("hosted");
    let (held_tx, held) = tokio::sync::oneshot::channel::<()>();
    let (resume, resumed) = std::sync::mpsc::channel::<()>();
    tokio::spawn(async move {
        handle
            .with(move |_| {
                held_tx.send(()).expect("the test waits");
                let _ = resumed.recv();
            })
            .await;
    });
    held.await.expect("the engine is held");
    resume
}

/// A long-polling activation request that belongs to the shutdown `down`.
fn activate(
    server: &ServerImpl,
    down: &'static Shutdown,
) -> tokio::task::JoinHandle<Vec<models::ActivatedJobResult>> {
    activate_up_to(1, server, down)
}

fn activate_up_to(
    max_jobs: i32,
    server: &ServerImpl,
    down: &'static Shutdown,
) -> tokio::task::JoinHandle<Vec<models::ActivatedJobResult>> {
    let server = server.clone();
    tokio::spawn(scope(down, async move {
        let mut body = models::JobActivationRequest::new(JOB_TYPE.into(), LOCK_MS as i64, max_jobs);
        body.request_timeout = Some(60_000);
        match server.activate_jobs_impl(&body).await.expect("answered") {
            apis::job::ActivateJobsResponse::Status200_TheListOfActivatedJobs(r) => r.jobs,
            other => panic!("{other:?}"),
        }
    }))
}

async fn answer<T>(request: tokio::task::JoinHandle<T>) -> T {
    tokio::time::timeout(ANSWERED, request)
        .await
        .expect("answered before the drain limit")
        .expect("the request ends")
}

/// Lets a request that is not answered yet reach its wait.
async fn let_it_wait() {
    tokio::time::sleep(Duration::from_millis(300)).await;
}

async fn job_of(server: &ServerImpl, instance: Key) -> Key {
    server
        .engine_handle_for(nanobpmn_engine_core::partition_of(instance))
        .expect("hosted")
        .with(move |journal| {
            let jobs = &journal.state().jobs;
            jobs.values()
                .find(|job| job.instance_key == instance)
                .map(|job| job.key)
        })
        .await
        .expect("the job")
}

/// Whether the job is free, or its lock was ended ahead of time.
async fn is_given_back(server: &ServerImpl, job: Key) -> bool {
    let now = crate::now_millis();
    lock_deadline(server, job)
        .await
        .is_none_or(|deadline| deadline < now + LOCK_MS / 2)
}

async fn eventually(what: &str, mut holds: impl AsyncFnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !holds().await {
        assert!(Instant::now() < deadline, "not in time: {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Starts the shutdown as if [`ANSWER_LIMIT`] had already passed.
fn begin_with_the_answer_due(down: &Shutdown) {
    let since = Instant::now()
        .checked_sub(ANSWER_LIMIT)
        .expect("a valid instant");
    down.since.set(since).expect("not started");
    down.begin();
}

/// An activation that is still queued behind a busy engine when the shutdown
/// starts is answered, and leases nothing when its turn comes.
async fn assert_a_queued_activation_leases_nothing(server: ServerImpl, job: Key) {
    let down = state();
    let resume = hold_engine(&server, 0).await;
    let request = activate(&server, down);
    let_it_wait().await;
    down.begin();
    assert_eq!(answer(request).await.len(), 0);
    drop(resume);
    // The engine takes its commands in order, so the activation had its turn.
    assert_eq!(lock_deadline(&server, job).await, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_queued_activation_leases_nothing_after_the_shutdown_started() {
    let server = single_node().await;
    let instance = create(&server).await;
    let job = job_of(&server, instance).await;
    assert_a_queued_activation_leases_nothing(server, job).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_queued_raft_activation_leases_nothing_after_the_shutdown_started() {
    let (server, job) = raft_node_with_a_job().await;
    assert_a_queued_activation_leases_nothing(server, job).await;
}

/// The gateway is node 0 with partition 0; the peer is node 1.
fn gateway(peer: String) -> ServerImpl {
    crate::build_server_in_memory(
        vec![crate::Journal::in_memory_partition(0)],
        cluster_topology(vec!["http://self-unused".into(), peer]),
    )
}

/// A gateway and its serving peer, with the test process deployed on both.
async fn gateway_and_peer() -> (ServerImpl, ServerImpl) {
    let topology = cluster_topology(vec!["http://unused".into(), "http://unused".into()]);
    let (url, peer) = serve_cluster_node(topology, 1).await;
    let gateway = gateway(url);
    deploy(&gateway).await;
    (gateway, peer)
}

/// A peer with `features` that never answers a request, and the frames it gets.
async fn silent_peer(features: String) -> (String, tokio::sync::mpsc::UnboundedReceiver<Vec<u8>>) {
    let (tx, frames) = tokio::sync::mpsc::unbounded_channel();
    let url = silent_cluster_member(2, None, features, tx).await;
    (url, frames)
}

/// An engine or a peer that never answers. A real peer request has a time limit
/// of its own, which an operator may set above the drain limit.
#[tokio::test]
async fn an_activation_step_that_hangs_does_not_keep_the_request_from_its_answer() {
    let server = single_node().await;
    let down = state();
    let request = tokio::spawn(scope(down, async move {
        server.answer_or_give_back(std::future::pending()).await
    }));
    down.begin();
    assert_eq!(answer(request).await.len(), 0);
}

/// The client goes away after the step has handed over its jobs and before the
/// request has taken them.
#[tokio::test]
async fn a_job_handed_to_a_request_that_is_then_cancelled_is_given_back() {
    let server = single_node().await;
    let instance = create(&server).await;
    let job = job_of(&server, instance).await;
    let step = {
        let server = server.clone();
        async move {
            server
                .try_activate(JOB_TYPE, "gone", 1, LOCK_MS, None, false)
                .await
        }
    };
    let mut request = Box::pin(server.answer_or_give_back(step));
    assert!(futures_util::poll!(request.as_mut()).is_pending());
    // The step runs on its own task; the request is not polled again.
    let_it_wait().await;
    assert!(!is_given_back(&server, job).await, "the job is leased");
    drop(request);
    eventually("the job is given back", async || {
        is_given_back(&server, job).await
    })
    .await;
}

/// The client goes away while the request holds a local job and asks a peer for
/// more.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_held_by_a_request_that_is_cancelled_at_a_peer_is_given_back() {
    let (url, _frames) = silent_peer(cluster_join::local_features_header()).await;
    let gateway = gateway(url);
    deploy(&gateway).await;
    let instance = create(&gateway).await;
    let job = job_of(&gateway, instance).await;
    let request = activate_up_to(2, &gateway, state());
    eventually("the local job is leased", async || {
        !is_given_back(&gateway, job).await
    })
    .await;
    let_it_wait().await;
    assert!(!request.is_finished(), "the peer does not answer");
    request.abort();
    eventually("the job is given back", async || {
        is_given_back(&gateway, job).await
    })
    .await;
}

/// The peer leases a job for a request that was already answered without it.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_that_a_peer_grants_too_late_is_given_back() {
    let (gateway, peer) = gateway_and_peer().await;
    let (instance, _) = gateway
        .create_forwarded_stream(1, Some("undelivered".into()), None, None)
        .await
        .expect("created on the peer");
    let job = job_of(&peer, instance).await;
    let down = state();
    let resume = hold_engine(&peer, 1).await;
    let request = activate(&gateway, down);
    let_it_wait().await;
    // The answer is due at once, so the peer grants the job well before the
    // gateway's own time limit for peer requests.
    begin_with_the_answer_due(down);
    assert_eq!(answer(request).await.len(), 0);
    drop(resume);

    let activated = |journal: &mut crate::Journal| {
        let jobs = &journal.state().jobs;
        jobs.values().any(|job| job.activated_at.is_some())
    };
    eventually("the job is leased and given back", async || {
        let handle = peer.engine_handle_for(1).expect("hosted");
        handle.with(activated).await && is_given_back(&peer, job).await
    })
    .await;
}

/// A create that awaits its completion on node 1.
fn create_on_peer(
    gateway: &ServerImpl,
    down: &'static Shutdown,
) -> tokio::task::JoinHandle<ForwardCreateOutcome> {
    let gateway = gateway.clone();
    tokio::spawn(scope(down, async move {
        gateway
            .forward_create_once(
                1,
                Some("undelivered".into()),
                None,
                None,
                Vec::new(),
                None,
                true,
                None,
                Some(60_000),
                None,
                "rest",
            )
            .await
    }))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_forwarded_create_that_awaits_completion_returns_its_key() {
    let (gateway, peer) = gateway_and_peer().await;
    let down = state();
    let request = create_on_peer(&gateway, down);
    let_it_wait().await;
    assert!(!request.is_finished(), "the instance is running");
    down.begin();
    let ForwardCreateOutcome::Created(result) = answer(request).await else {
        panic!("the create is answered with its result");
    };
    assert!(!result.process_completed);
    let instance = result.process_instance_key.0.parse().expect("a key");
    job_of(&peer, instance).await;
}

/// A peer that does not answer leaves the outcome unknown, which must not invite
/// a retry. Only a peer that can decode it is sent the request to answer.
#[tokio::test(flavor = "multi_thread")]
async fn a_forwarded_create_without_an_answer_is_not_retryable() {
    let current = cluster_join::local_features_header();
    let older = current.replace(cluster_join::FEATURE_END_COMPLETION_WAITS, "unknown");
    let request_to_answer = serde_json::to_value(ClientFrame::EndCompletionWaits).expect("encodes")
        ["type"]
        .as_str()
        .expect("a tagged frame")
        .to_string();
    for (features, asked) in [(current, true), (older, false)] {
        let (url, mut frames) = silent_peer(features).await;
        let gateway = gateway(url);
        gateway.peer_link(1).await.expect("the peer accepts");
        let down = state();
        let request = create_on_peer(&gateway, down);
        let_it_wait().await;
        down.begin();
        let ForwardCreateOutcome::Error(status, _) = answer(request).await else {
            panic!("the outcome is unknown");
        };
        assert_ne!(status, 503);
        let mut got = false;
        while let Ok(frame) = frames.try_recv() {
            got |= String::from_utf8_lossy(&frame).contains(&request_to_answer);
        }
        assert_eq!(got, asked);
    }
}

/// Well before the default time limit of one dial (2 s).
const PROMPTLY: Duration = Duration::from_secs(1);

/// A peer that accepts TCP and never answers the WebSocket handshake. Reports
/// every accepted connection.
async fn stalled_peer() -> (String, tokio::sync::mpsc::UnboundedReceiver<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let port = listener.local_addr().expect("addr").port();
    let (tx, dialed) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut open = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            open.push(stream);
            let _ = tx.send(());
        }
    });
    (crate::test_peer_url::peer_url(port), dialed)
}

/// Nothing was sent while the link is pending, so the client may retry.
#[tokio::test(flavor = "multi_thread")]
async fn a_create_that_waits_for_the_link_to_a_peer_is_answered_as_not_sent() {
    let (url, mut dialed) = stalled_peer().await;
    let gateway = gateway(url);
    let down = state();
    let request = create_on_peer(&gateway, down);
    dialed.recv().await.expect("the gateway dials the peer");
    begin_with_the_answer_due(down);
    let outcome = tokio::time::timeout(PROMPTLY, request)
        .await
        .expect("answered before the dial times out")
        .expect("the request ends");
    let ForwardCreateOutcome::Error(status, detail) = outcome else {
        panic!("the create is neither rerouted nor done");
    };
    assert_eq!(status, 503);
    assert!(detail.contains("not sent"), "{detail}");
}

/// The answer ends the reroute loop: no other peer is tried, and the caller does
/// not create the instance locally.
#[tokio::test(flavor = "multi_thread")]
async fn a_create_that_waits_for_the_link_to_a_peer_is_not_rerouted() {
    let (first, mut first_dialed) = stalled_peer().await;
    let (second, mut second_dialed) = stalled_peer().await;
    let gateway = crate::build_server_in_memory(
        vec![crate::Journal::in_memory_partition(0)],
        cluster_topology(vec!["http://self-unused".into(), first, second]),
    );
    let down = state();
    let request = tokio::spawn(scope(down, async move {
        gateway
            .forward_create_rerouting(
                Some(1),
                Some("undelivered".into()),
                None,
                None,
                Vec::new(),
                None,
                true,
                None,
                Some(60_000),
                None,
                "rest",
            )
            .await
    }));
    first_dialed.recv().await.expect("the gateway dials");
    begin_with_the_answer_due(down);
    let response = tokio::time::timeout(PROMPTLY, request)
        .await
        .expect("answered before the dial times out")
        .expect("the request ends");
    assert!(
        matches!(
            response,
            Some(
                apis::process_instance::CreateProcessInstanceResponse::Status503_TheServiceIsCurrentlyUnavailable(_)
            )
        ),
        "{response:?}"
    );
    assert!(second_dialed.try_recv().is_err(), "no other peer is tried");
}
