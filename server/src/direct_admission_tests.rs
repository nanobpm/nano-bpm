//! #4043: bounded command admission on the non-Raft apply paths. Each test
//! stalls a partition's engine actor and checks that a client's command is
//! answered with the retryable overload at its queue deadline, without the
//! actor's help, and never applies afterwards.

use std::sync::mpsc;
use std::time::Duration;

use futures_util::{SinkExt as _, StreamExt as _};
use nano_server_runtime::command_admission::{DEFAULT_MAX_QUEUE_WAIT, OVERLOADED_DETAIL};
use nano_server_storage::caller_scope;
use nanobpmn_engine_core::identity::IdentityCommand;
use tokio_tungstenite::tungstenite::Message;

use super::*;
use crate::clustered_startup_tests::{serve_router, versioned_cluster_request};
use crate::resource_deletion_tests::eventually;

/// Parks `engine`'s actor until the returned sender is used or dropped.
fn stall(engine: &DeepthiHandle) -> mpsc::Sender<()> {
    let (tx, rx) = mpsc::channel::<()>();
    engine.spawn_job(move |_| {
        let _ = rx.recv();
    });
    tx
}

/// Runs `fut` as a client command, bounded well past the queue budget.
async fn as_client<F: std::future::Future>(fut: F) -> F::Output {
    tokio::time::timeout(DEFAULT_MAX_QUEUE_WAIT * 3, caller_scope::ingress(None, fut))
        .await
        .expect("answered at the queue deadline while the actor is stalled")
}

fn overloaded() -> (u16, String) {
    (503, OVERLOADED_DETAIL.to_string())
}

#[tokio::test]
async fn a_stalled_partition_sheds_by_key_mutations_and_creates() {
    let server = ServerImpl::default();
    let engine = server.engine.for_create().clone();
    let release = stall(&engine);
    let ran = Arc::new(AtomicBool::new(false));
    let create_ran = Arc::clone(&ran);
    // Stands for the create's payload, which its closure owns.
    let payload = Arc::new(());
    let create_payload = Arc::clone(&payload);
    let mutation = server.apply_partition_command(
        1,
        Command::CancelInstance {
            instance_key: 1,
            terminate_suspended: false,
        },
    );
    let create = async {
        let rx = server.submit_create_detached_on(
            CreateAccounting::enter(&server, 1),
            engine.clone(),
            move |_| {
                let _payload = create_payload;
                create_ran.store(true, Ordering::SeqCst);
                Err::<CreatedInstanceDirect, _>((400, "ran".to_string()))
            },
            None,
        );
        ServerImpl::observe_create(rx).await
    };
    let stalled_mutation = stall(server.engine.by_key(1));
    let (mutation, create) = as_client(async { tokio::join!(mutation, create) }).await;
    assert_eq!(mutation.err(), Some(overloaded()));
    assert_eq!(create.err(), Some(overloaded()));
    // The byte charge is released with the payload it stands for, while the
    // actor is still stalled: retries never pile up uncharged payloads.
    assert_eq!(server.pipeline_bytes.load(Ordering::SeqCst), 0);
    assert_eq!(Arc::strong_count(&payload), 1, "the shed payload is freed");
    drop((release, stalled_mutation));
    engine.with_low(|_| ()).await;
    assert!(!ran.load(Ordering::SeqCst), "a shed create never runs");
}

/// The detached identity owner runs its authoritative apply as the client's
/// command: it keeps the admission mark across its plain `tokio::spawn`.
#[tokio::test]
async fn the_detached_identity_owner_keeps_the_admission_mark() {
    let server = ServerImpl {
        // Observe the owner's own answer, not the caller's shorter wait limit.
        resource_deletion_proposal_limit: DEFAULT_MAX_QUEUE_WAIT * 2,
        ..ServerImpl::default()
    };
    let command = IdentityCommand::CreateRole {
        role_id: "shed".into(),
        name: "shed".into(),
        description: String::new(),
    };
    let release = stall(server.engine.deploy_partition());
    let applied = as_client(server.apply_identity_command_local(command)).await;
    let (status, detail, kind) = applied.expect_err("shed at the queue deadline");
    assert_eq!((status, detail), overloaded());
    assert!(kind.is_none());
    drop(release);
}

#[tokio::test]
async fn internal_work_on_a_stalled_partition_is_never_shed() {
    let server = ServerImpl::default();
    let release = stall(server.engine.by_key(1));
    let work = caller_scope::ingress(
        None,
        caller_scope::internal(server.apply_partition_command(
            1,
            Command::CancelInstance {
                instance_key: 1,
                terminate_suspended: false,
            },
        )),
    );
    tokio::pin!(work);
    let waited = tokio::time::timeout(DEFAULT_MAX_QUEUE_WAIT + Duration::from_secs(1), &mut work);
    assert!(waited.await.is_err(), "still queued past the client budget");
    drop(release);
    assert_eq!(work.await.err().map(|e| e.0), Some(404), "it still ran");
}

/// An actor that dies while it runs a command may have persisted it, so the
/// answer is an unknown outcome (500), never the retry-safe 503. A command the
/// dead actor never started was not applied and stays retryable.
#[tokio::test]
async fn a_command_the_actor_died_running_is_never_reported_retryable() {
    let server = ServerImpl::default();
    let engine = server.engine.for_create();
    let died = engine
        .try_with_admitted(|_| -> () { panic!("boom: dies mid-apply") })
        .await
        .ran_or_unavailable();
    assert_eq!(died, Err((500, PARTITION_OUTCOME_UNKNOWN.to_string())));
    let never_started = engine.try_with_admitted(|_| ()).await.ran_or_unavailable();
    assert_eq!(
        never_started,
        Err((503, PARTITION_ENGINE_UNAVAILABLE.to_string()))
    );
}

/// The `commandResult` that answers `corr` on a peer's socket.
async fn next_result<S>(ws: &mut S, corr: u64) -> serde_json::Value
where
    S: futures_util::Stream<Item = Result<Message, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    loop {
        let message = ws.next().await.expect("open").expect("reads");
        if let Message::Text(text) = message {
            let frame: serde_json::Value = serde_json::from_str(&text).unwrap();
            if frame["type"] == "commandResult" && frame["corr"] == corr {
                return frame;
            }
        }
    }
}

/// #4575 (R9356): the two marks a peer puts on a forwarded command have
/// separate jobs on the receiver. While strict enforcement waits and the
/// partition is stalled, a frame with only `internalOrigin` is refused, one
/// with only `internalWork` is admitted but shed at the queue deadline, and a
/// continuation, which carries both, is neither refused nor shed.
#[tokio::test]
async fn a_forwarded_continuation_is_neither_refused_nor_shed() {
    use nano_falcon_protocol::{ClientFrame, encode_forwarded_work};

    let server = ServerImpl::default();
    server
        .engine_enforcement
        .configure(crate::engine_enforcement::Setting {
            desired: Some(true),
            strict: true,
        });
    assert!(!server.refresh_engine_enforcement_effective().await);
    let registry = crate::falcon::Registry::new();
    let app = crate::falcon::cluster_router(server.clone(), registry, None);
    let (_, port) = serve_router(app).await;
    let request = versioned_cluster_request(&format!("ws://127.0.0.1:{port}/cluster"));
    let (mut ws, _) = tokio_tungstenite::connect_async(request).await.unwrap();

    let release = stall(server.engine.by_key(1));
    // Sends one cancellation with the marks; its reply within `bound`, if any.
    let mut forward = async |corr, internal, continuation, bound| {
        let cancel = ClientFrame::CancelInstance {
            corr,
            instance_key: "1".into(),
            operation_reference: None,
        };
        let text = encode_forwarded_work(&cancel, None, false, internal, continuation).unwrap();
        ws.send(Message::text(text)).await.unwrap();
        tokio::time::timeout(bound, next_result(&mut ws, corr)).await
    };
    let past_deadline = DEFAULT_MAX_QUEUE_WAIT * 3;
    for (corr, internal) in [(1, false), (2, true)] {
        let refused = forward(corr, internal, false, past_deadline).await.unwrap();
        assert_eq!(refused["status"], 503, "{refused}");
        assert!(
            refused
                .to_string()
                .contains(crate::engine_enforcement::STRICT_REFUSAL),
            "internalOrigin={internal}: {refused}"
        );
    }
    let shed = forward(3, false, true, past_deadline).await.unwrap();
    assert_eq!(shed["status"], 503, "{shed}");
    assert!(shed.to_string().contains(OVERLOADED_DETAIL), "{shed}");

    let held = forward(
        4,
        true,
        true,
        DEFAULT_MAX_QUEUE_WAIT + Duration::from_secs(1),
    )
    .await;
    assert!(
        held.is_err(),
        "still queued past the client budget: {held:?}"
    );
    drop(release);
    let ran = tokio::time::timeout(past_deadline, next_result(&mut ws, 4))
        .await
        .unwrap();
    assert_eq!(ran["status"], 404, "it still ran: {ran}");
}

/// #4781: a real peer link forwards to an owner whose actor is stalled. The
/// frame it marks `internalOrigin` waits the stall out and applies. A client's
/// command, and the unmarked frame an older peer sends for its internal work,
/// are answered with the retryable overload during the stall and never apply.
#[tokio::test]
async fn a_stalled_owner_sheds_every_forwarded_frame_but_the_internal_one() {
    use nano_falcon_protocol::{ClientFrame, INTERNAL_MEMBER};
    use nanobpmn_engine_core::ProcessInstanceState;

    use crate::peer::PeerLink;

    let owner = ServerImpl::default();
    let mut keys = Vec::new();
    for _ in 0..3 {
        let created = owner.create_for_stream(Some("demo".into()), None, Default::default());
        keys.push(created.await.expect("creates an instance").0);
    }
    let [internal_key, client_key, older_key] = keys[..] else {
        unreachable!("three instances")
    };
    let registry = crate::falcon::Registry::new();
    let app = crate::falcon::cluster_router(owner.clone(), registry, None);
    let (url, port) = serve_router(app).await;
    // One connection each, as from three peers: the owner handles the frames of
    // one connection in turn, so a waiting frame holds up those behind it.
    let internal_link = PeerLink::connect(&url).await.expect("links to the owner");
    let client_link = PeerLink::connect(&url).await.expect("links to the owner");
    let request = versioned_cluster_request(&format!("ws://127.0.0.1:{port}/cluster"));
    let (mut older_peer, _) = tokio_tungstenite::connect_async(request).await.unwrap();

    let engine = owner.engine.by_key(internal_key).clone();
    let release = stall(&engine);
    let cancel = |corr, key: u64| ClientFrame::CancelInstance {
        corr,
        instance_key: key.to_string(),
        operation_reference: None,
    };
    let past_deadline = DEFAULT_MAX_QUEUE_WAIT * 3;
    // Outside any client scope, so the link marks it.
    let internal = internal_link.request_within(past_deadline, |corr| cancel(corr, internal_key));
    tokio::pin!(internal);
    let client = caller_scope::ingress(
        None,
        client_link.request_within(past_deadline, |corr| cancel(corr, client_key)),
    );
    let older = async {
        let text = serde_json::to_string(&cancel(1, older_key)).unwrap();
        assert!(!text.contains(INTERNAL_MEMBER), "{text}");
        older_peer.send(Message::text(text)).await.unwrap();
        tokio::time::timeout(past_deadline, next_result(&mut older_peer, 1))
            .await
            .expect("answered while the owner is stalled")
    };
    let past_budget = tokio::time::sleep(DEFAULT_MAX_QUEUE_WAIT + Duration::from_secs(1));
    let (client, older, ()) = tokio::select! {
        answer = &mut internal => panic!("answered during the stall: {answer:?}"),
        shed = async { tokio::join!(client, older, past_budget) } => shed,
    };
    let client = client.expect("the owner answers");
    assert_eq!(client.status, 503, "{client:?}");
    let detail = client.body.expect("a problem detail").to_string();
    assert!(detail.contains(OVERLOADED_DETAIL), "{detail}");
    assert_eq!(older["status"], 503, "{older}");
    assert!(older.to_string().contains(OVERLOADED_DETAIL), "{older}");

    drop(release);
    let internal = internal.await.expect("the owner answers");
    assert!((200..300).contains(&internal.status), "{internal:?}");
    // The answer does not keep an ended instance in the engine: the exporter
    // evicts it once the read model holds its end (#5071). So the end is read
    // from the read model, and only the live instances from the engine.
    eventually("the internal cancel projects", || {
        owner
            .store
            .process_instance(internal_key)
            .is_some_and(|row| row.state == ProcessInstanceState::Terminated)
    })
    .await;
    let active = engine
        .with(move |j| {
            [internal_key, client_key, older_key].map(|key| {
                j.instance(key)
                    .is_some_and(|i| i.state == ProcessInstanceState::Active)
            })
        })
        .await;
    assert_eq!(active, [false, true, true], "only the internal one applied");
}
