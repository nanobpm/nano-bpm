//! #3270: bounded job-command durability waits (`await_job_command_durable`).

use std::sync::Arc;

use tokio::sync::oneshot;

use super::{Commit, await_job_command_durable};

#[tokio::test]
async fn acked_or_ready_write_is_durable() {
    let (tx, rx) = oneshot::channel();
    tx.send(()).unwrap();
    assert!(
        await_job_command_durable(Commit::from_ack(rx))
            .await
            .is_ok()
    );
    assert!(await_job_command_durable(Commit::ready()).await.is_ok());
}

/// #3189 defect class: a vanished writer or a write that never reached it
/// must yield the retryable 503 body, never a success.
#[tokio::test]
async fn unacknowledged_write_is_a_503() {
    let (tx, rx) = oneshot::channel::<()>();
    drop(tx);
    for commit in [Commit::from_ack(rx), Commit::failed()] {
        let problem = await_job_command_durable(commit).await.unwrap_err();
        assert_eq!(problem.status, 503);
        assert_eq!(problem.detail, crate::falcon::JOB_COMMAND_NOT_DURABLE);
    }
}

/// #3270 (Raft path): a job-command proposal that never finishes (its
/// apply waits on a wedged journal writer) is answered with a retryable
/// 503 within the bound, and the detached proposal keeps running so it
/// still owns its eventual completion.
#[tokio::test(start_paused = true)]
async fn stalled_raft_proposal_is_a_bounded_503_and_keeps_running() {
    let (release_tx, release_rx) = oneshot::channel::<()>();
    let (done_tx, done_rx) = oneshot::channel::<()>();
    let proposal = tokio::spawn(async move {
        let _ = release_rx.await;
        let _ = done_tx.send(());
        Ok::<u8, (u16, String)>(7)
    });
    let before = crate::metrics::job_ack_timeouts();
    let err = super::bound_job_proposal(proposal, std::time::Duration::from_secs(1))
        .await
        .unwrap_err();
    assert_eq!(err.0, 503);
    assert_eq!(err.1, crate::falcon::JOB_COMMAND_ACK_TIMED_OUT);
    assert!(crate::metrics::job_ack_timeouts() > before);
    release_tx.send(()).unwrap();
    done_rx
        .await
        .expect("the detached proposal must run to completion");
}

#[tokio::test]
async fn finished_raft_proposal_passes_through() {
    let ok = tokio::spawn(async { Ok::<u8, (u16, String)>(7) });
    assert_eq!(
        super::bound_job_proposal(ok, std::time::Duration::from_secs(1)).await,
        Ok(7)
    );
    let rejected = tokio::spawn(async { Err::<u8, _>((409, "x".to_string())) });
    assert_eq!(
        super::bound_job_proposal(rejected, std::time::Duration::from_secs(1)).await,
        Err((409, "x".to_string()))
    );
}

/// #3270: the durability gate a routing task holds (a `tee`d half) still
/// sees an ack that lands AFTER the reply's bounded wait timed out, so a
/// late-durable completion still routes its off-partition follow-ups.
#[tokio::test(start_paused = true)]
async fn routing_gate_sees_an_ack_after_the_reply_deadline() {
    let (tx, rx) = oneshot::channel::<()>();
    let (reply, gate) = Commit::from_ack(rx).tee();
    let problem = await_job_command_durable(reply).await.unwrap_err();
    assert_eq!(problem.detail, crate::falcon::JOB_COMMAND_ACK_TIMED_OUT);
    tx.send(()).unwrap();
    assert!(gate.wait_durable().await);
}

/// #3270: a REST job command whose write is never answered (a wedged
/// writer) is answered with a retryable 503 within the bound instead of
/// hanging its request forever.
#[tokio::test(start_paused = true)]
async fn unanswered_write_is_a_bounded_503() {
    let (_held_tx, rx) = oneshot::channel::<()>();
    let problem = await_job_command_durable(Commit::from_ack(rx))
        .await
        .unwrap_err();
    assert_eq!(problem.status, 503);
    assert_eq!(problem.detail, crate::falcon::JOB_COMMAND_ACK_TIMED_OUT);
}

/// Structural guard: no REST job-command handler (complete / fail /
/// throwError, on either the Raft or the direct path) may gate its success
/// reply on the fail-open `Commit::wait`.
#[test]
fn rest_job_command_handlers_never_use_fail_open_wait() {
    // The job REST handlers live in their area module (#3380).
    let src = include_str!("rest/jobs.rs");
    // The needles are assembled with `concat!` so this test's own source
    // never contains them verbatim: `find` must hit the real declaration
    // (indented inside the impl block), not a literal in this array.
    let names = [
        concat!("\n    pub(crate) async fn complete_", "job_impl("),
        concat!("\n    pub(crate) async fn fail_", "job_impl("),
        concat!("\n    pub(crate) async fn throw_", "job_error_impl("),
    ];
    for name in names {
        assert_eq!(
            src.matches(name).count(),
            1,
            "{name} must be declared exactly once"
        );
        let start = src.find(name).unwrap();
        let rest = &src[start + name.len()..];
        let end = rest.find("\n    pub(crate) async fn ").unwrap();
        let body = &rest[..end];
        let wait = concat!("commit", ".wait()");
        assert!(
            !body.contains(wait),
            "{name} uses the fail-open Commit::wait"
        );
        assert!(
            body.contains("await_job_command_durable(commit)"),
            "{name} must gate its reply on await_job_command_durable"
        );
        assert!(
            !body.contains("spawn_routing_if_needed("),
            "{name} must gate routing with route_after_durable before its bounded wait (#3270)"
        );
        // Post-durability effects (settlement accounting, long-poll wakes)
        // must ride on the writer's ack, not on the request future, so a
        // reply timeout cannot drop them (#3270).
        for effect in [
            concat!("self.signal_jobs", "_available"),
            concat!("self.note_job", "_completion("),
            concat!("self.job", "_statistics"),
            concat!("self.observe_job", "_sojourn("),
            concat!("self.record_adhoc", "_events("),
        ] {
            assert!(
                !body.contains(effect),
                "{name} runs {effect} on the request future; attach it with run_after_durable / on_durable"
            );
        }
        assert!(
            !body.contains(concat!(".propose_partition", "_command(")),
            "{name} must propose through propose_job_command_bounded (#3270)"
        );
    }
}

/// #3270: a write that turns durable AFTER the reply's bounded wait timed out
/// still runs its post-durability effects (accounting, long-poll wake) —
/// exactly once — because they ride on the writer's ack, not the request.
#[tokio::test(start_paused = true)]
async fn late_durable_write_runs_its_effects_exactly_once() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let runs = Arc::new(AtomicUsize::new(0));
    let (tx, rx) = oneshot::channel::<()>();
    let counted = Arc::clone(&runs);
    let reply = super::run_after_durable(Commit::from_ack(rx), move || {
        counted.fetch_add(1, Ordering::SeqCst);
    });
    let problem = await_job_command_durable(reply).await.unwrap_err();
    assert_eq!(problem.detail, crate::falcon::JOB_COMMAND_ACK_TIMED_OUT);
    assert_eq!(runs.load(Ordering::SeqCst), 0, "not durable yet");
    tx.send(()).unwrap();
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    tokio::time::sleep(std::time::Duration::from_secs(60)).await;
    assert_eq!(
        runs.load(Ordering::SeqCst),
        1,
        "effects must run exactly once"
    );
}

/// The effects of a write that never becomes durable (writer gone) never run,
/// and those of an already-durable write run once.
#[tokio::test]
async fn effects_follow_durability_only() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let runs = Arc::new(AtomicUsize::new(0));
    let (tx, rx) = oneshot::channel::<()>();
    drop(tx);
    for commit in [Commit::from_ack(rx), Commit::failed()] {
        let counted = Arc::clone(&runs);
        let reply = super::run_after_durable(commit, move || {
            counted.fetch_add(1, Ordering::SeqCst);
        });
        assert!(await_job_command_durable(reply).await.is_err());
    }
    let counted = Arc::clone(&runs);
    let reply = super::run_after_durable(Commit::ready(), move || {
        counted.fetch_add(1, Ordering::SeqCst);
    });
    assert!(await_job_command_durable(reply).await.is_ok());
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(runs.load(Ordering::SeqCst), 1);
}

/// #3270 review: a detached Raft proposal's output is dropped by Tokio after a
/// caller timeout, so it must carry a settled receipt (never a Pending commit,
/// which panics on drop in debug), and its effects run once, on durability.
#[tokio::test]
async fn settled_job_proposal_yields_a_droppable_receipt_after_its_effects() {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let ran = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = Arc::clone(&ran);
    let effects: super::JobEffects = Box::new(move |_, _| {
        seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    });
    let task = tokio::spawn(super::settle_job_proposal(
        Ok((Arc::new(Vec::new()), Commit::from_ack(rx))),
        None,
        Some(effects),
    ));
    tokio::task::yield_now().await;
    assert_eq!(ran.load(std::sync::atomic::Ordering::SeqCst), 0);
    tx.send(()).unwrap();
    let (_, receipt) = task.await.unwrap().unwrap();
    assert_eq!(ran.load(std::sync::atomic::Ordering::SeqCst), 1);
    // Dropping the receipt unwaited must not trip the #1855 drop bomb.
    drop(receipt);
}

/// A write whose writer vanished unacknowledged is a 503 with no effects.
#[tokio::test]
async fn unacknowledged_job_proposal_is_a_503_without_effects() {
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    drop(tx);
    let effects: super::JobEffects = Box::new(|_, _| panic!("effects must not run"));
    let out = super::settle_job_proposal(
        Ok((Arc::new(Vec::new()), Commit::from_ack(rx))),
        None,
        Some(effects),
    )
    .await;
    assert_eq!(out.err().map(|(s, _)| s), Some(503));
}

/// #3270 review: stream settlements carry their accounting and wakes on the
/// write's durability (both the Raft and the direct path), never on the
/// Falcon reply, so a late-durable write still settles exactly once.
#[test]
fn stream_job_commands_settle_on_durability_not_on_the_reply() {
    let main = include_str!("main.rs");
    for name in [
        "complete_job_for_stream_with_lease(",
        "fail_job_for_stream_with_lease(",
        "throw_error_for_stream_with_lease(",
    ] {
        let start = main.find(&format!("pub(crate) async fn {name}")).unwrap();
        let rest = &main[start + 10..];
        let body = &rest[..rest
            .find("\n    pub(crate) async fn ")
            .or_else(|| rest.find("\n    fn "))
            .unwrap()];
        assert!(
            body.contains("Some(self.stream_job_effects("),
            "{name} Raft path must attach stream_job_effects"
        );
        assert!(
            body.contains("self.stream_job_direct("),
            "{name} direct path must attach stream_job_effects"
        );
        assert!(!body.contains(", None, None)"), "{name} drops its effects");
    }
    let falcon = include_str!("falcon.rs");
    let start = falcon.find("fn pipeline_job_command(").unwrap();
    let body = &falcon[start..start + falcon[start..].find("\n}\n").unwrap()];
    assert!(!body.contains(concat!("note_job_", "completion")));
    assert!(!body.contains(concat!("signal_jobs_", "available")));
}

/// #3438 red/green: a direct-path actor round-trip that stalls (the engine
/// actor blocked on the journal writer) yields the bounded retryable `503`
/// instead of hanging, and the late apply still runs its effects exactly
/// once, on the detached owner that also settles the commit (#1855).
#[tokio::test(start_paused = true)]
async fn stalled_direct_round_trip_is_a_bounded_503_and_a_late_apply_settles_once() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let runs = Arc::new(AtomicUsize::new(0));
    let (release, stalled) = oneshot::channel::<()>();
    let (ack, acked) = oneshot::channel::<()>();
    let counted = Arc::clone(&runs);
    let round_trip = async move {
        // The actor answers only once released (a writer stall).
        stalled.await.unwrap();
        let commit = super::run_after_durable(Commit::from_ack(acked), move || {
            counted.fetch_add(1, Ordering::SeqCst);
        });
        nano_server_runtime::deepthi::Admitted::Ran(Ok((Arc::new(Vec::new()), commit)))
    };
    let limit = std::time::Duration::from_secs(1);
    let before = crate::metrics::job_ack_timeouts();
    let outcome = super::bound_direct_job_round_trip(round_trip, limit).await;
    assert_eq!(
        outcome.err(),
        Some(crate::falcon::JOB_COMMAND_ACK_TIMED_OUT)
    );
    assert!(
        crate::metrics::job_ack_timeouts() > before,
        "timeout is counted"
    );
    assert_eq!(runs.load(Ordering::SeqCst), 0);
    // The late apply lands, then turns durable: its effects run once.
    release.send(()).unwrap();
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(runs.load(Ordering::SeqCst), 0, "not durable yet");
    ack.send(()).unwrap();
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    tokio::time::sleep(std::time::Duration::from_secs(60)).await;
    assert_eq!(runs.load(Ordering::SeqCst), 1, "effects run exactly once");
}

/// #3438: a request cancelled after the owner queued its outcome but before
/// the caller received it must not drop the queued Pending `Commit` (#1855
/// drop bomb); the receiver guard settles it and its effects still run.
#[tokio::test]
async fn cancel_after_send_settles_the_queued_commit() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let runs = Arc::new(AtomicUsize::new(0));
    let (ack, acked) = oneshot::channel::<()>();
    let counted = Arc::clone(&runs);
    let round_trip = async move {
        let commit = super::run_after_durable(Commit::from_ack(acked), move || {
            counted.fetch_add(1, Ordering::SeqCst);
        });
        nano_server_runtime::deepthi::Admitted::Ran(Ok((Arc::new(Vec::new()), commit)))
    };
    let mut call = Box::pin(super::bound_direct_job_round_trip(
        round_trip,
        std::time::Duration::from_secs(60),
    ));
    // Poll once (spawns the owner), then let the owner send without polling.
    tokio::select! {
        biased;
        _ = &mut call => panic!("owner cannot have answered before running"),
        () = std::future::ready(()) => {}
    }
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    drop(call); // cancellation with the outcome queued in the channel
    ack.send(()).unwrap();
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(runs.load(Ordering::SeqCst), 1, "queued commit was settled");
}

/// A prompt round-trip hands the outcome (and its commit) to the caller.
#[tokio::test]
async fn prompt_direct_round_trip_returns_its_outcome() {
    let outcome = super::bound_direct_job_round_trip(
        async {
            nano_server_runtime::deepthi::Admitted::Ran(Ok((Arc::new(Vec::new()), Commit::ready())))
        },
        std::time::Duration::from_secs(1),
    )
    .await
    .unwrap();
    let (_, commit) = outcome.unwrap();
    assert!(commit.wait_durable().await);
}

/// #4020: a round trip that bounded command admission refused or shed (the
/// command never ran) answers the retryable overload at once, without
/// waiting out the ack timeout.
#[tokio::test(start_paused = true)]
async fn refused_direct_round_trip_answers_the_retryable_overload() {
    let started = tokio::time::Instant::now();
    let outcome = super::bound_direct_job_round_trip(
        async { nano_server_runtime::deepthi::Admitted::Overloaded },
        std::time::Duration::from_secs(30),
    )
    .await;
    assert_eq!(
        outcome.err(),
        Some(nano_server_runtime::command_admission::OVERLOADED_DETAIL)
    );
    assert!(started.elapsed() < std::time::Duration::from_secs(1));
}

/// #4020 review: an actor that died (possibly mid-apply) is NOT an overload —
/// the overload detail promises the command was not applied, which a dead
/// actor cannot guarantee — so it answers the generic round-trip failure.
#[tokio::test(start_paused = true)]
async fn dead_actor_round_trip_is_not_reported_as_unapplied_overload() {
    let outcome = super::bound_direct_job_round_trip(
        async { nano_server_runtime::deepthi::Admitted::Dead },
        std::time::Duration::from_secs(30),
    )
    .await;
    assert_eq!(outcome.err(), Some(super::JOB_COMMAND_ROUND_TRIP_FAILED));
    assert_ne!(
        super::JOB_COMMAND_ROUND_TRIP_FAILED,
        nano_server_runtime::command_admission::OVERLOADED_DETAIL
    );
}

/// #3438 defect class: the raw (unbounded) direct-path actor round-trip is
/// reachable only through the bounded owner, so no job handler can await the
/// engine actor without the `job_ack_timeout` bound.
#[test]
fn raw_direct_job_apply_is_only_reached_through_the_bounded_owner() {
    let src = include_str!("main.rs");
    let call = concat!(".apply_job_command_direct", "_with(");
    let owner = concat!("\n    async fn apply_job_command_direct", "_bounded<");
    let start = src.find(owner).unwrap();
    let rest = &src[start + owner.len()..];
    let body = &rest[..rest.find("\n    async fn ").unwrap()];
    assert_eq!(body.matches(call).count(), 1, "the owner applies once");
    assert_eq!(
        src.matches(call).count(),
        1,
        "the raw direct apply is called outside apply_job_command_direct_bounded"
    );
    // Handlers moved out of `main.rs` (#3380) may not call it either.
    for (name, area) in crate::rest::AREA_SOURCES {
        assert_eq!(
            area.matches(call).count(),
            0,
            "rest/{name} calls the raw direct apply; go through the bounded owner"
        );
    }
}

/// #3806: a Raft proposal that never completes is reported as the proposal
/// stage, not as a journal-writer stall.
#[tokio::test(start_paused = true)]
async fn stalled_raft_proposal_names_the_proposal_stage() {
    let stuck = tokio::spawn(std::future::pending::<Result<u8, (u16, String)>>());
    let _ = crate::falcon::take_last_ack_timeout_stage();
    let outcome = super::bound_job_proposal(stuck, std::time::Duration::from_secs(1)).await;
    assert_eq!(outcome.unwrap_err().0, 503);
    assert_eq!(
        crate::falcon::take_last_ack_timeout_stage(),
        Some(crate::falcon::JobAckStage::RaftProposal)
    );
}

/// #3806: a blocked direct-path actor round-trip is reported as the actor
/// stage, not as a journal-writer stall.
#[tokio::test(start_paused = true)]
async fn stalled_actor_round_trip_names_the_actor_stage() {
    let _ = crate::falcon::take_last_ack_timeout_stage();
    let outcome = super::bound_direct_job_round_trip(
        std::future::pending(),
        std::time::Duration::from_secs(1),
    )
    .await;
    assert_eq!(
        outcome.err(),
        Some(crate::falcon::JOB_COMMAND_ACK_TIMED_OUT)
    );
    assert_eq!(
        crate::falcon::take_last_ack_timeout_stage(),
        Some(crate::falcon::JobAckStage::ActorRoundTrip)
    );
}

/// #3806: a durable write whose post-durability effects panic still reads as
/// durable: the reply never depends on the effects.
#[tokio::test(start_paused = true)]
async fn panicking_effects_do_not_unmake_a_durable_write() {
    let (tx, rx) = oneshot::channel::<()>();
    tx.send(()).unwrap();
    let reply = super::run_after_durable(Commit::from_ack(rx), || panic!("effects panicked"));
    assert!(await_job_command_durable(reply).await.is_ok());
}

/// #4020 defect class: every inbound command path goes through the same
/// bounded admission. Both ingress points (the REST middleware and the Falcon
/// frame handler) must mark their work as a client command, or the queues in
/// front of the engine would treat it as never-shed engine work.
#[tokio::test]
async fn every_ingress_marks_its_work_as_a_client_command() {
    assert_rest_requests_run_as_client_commands().await;
    assert_only_cluster_marks_change_how_a_frame_runs().await;
    let main = include_str!("main.rs");
    // #4043: a detached owner restores the whole captured context; `scope`
    // alone would restore the caller and silently bypass admission.
    assert!(
        !main.contains("caller_scope::scope("),
        "use caller_scope::capture() and Captured::run in main.rs"
    );
    // Handlers moved out of `main.rs` (#3380) stay under the scan.
    for (name, area) in crate::rest::AREA_SOURCES {
        assert!(
            !area.contains("caller_scope::scope("),
            "use caller_scope::capture() and Captured::run in rest/{name}"
        );
    }
    let owner = concat!("\n    async fn apply_job_command_direct", "_with<");
    let start = main.find(owner).unwrap();
    let rest_of = &main[start + owner.len()..];
    let body = &rest_of[..rest_of.find("\n    async fn ").unwrap()];
    assert!(
        body.contains(".try_with_admitted("),
        "the direct job apply must go through bounded admission"
    );
}

/// A request through the REST middleware reaches its handler as a client
/// command and never as a continuation, whatever it claims.
async fn assert_rest_requests_run_as_client_commands() {
    use tower::ServiceExt as _;
    let app = axum::Router::new()
        .route(
            "/kind",
            axum::routing::get(|| async {
                use nano_server_storage::caller_scope::{is_client_command, is_continuation};
                format!("{} {}", is_client_command(), is_continuation())
            }),
        )
        .layer(axum::middleware::from_fn(
            crate::security_gate::scope_rest_caller,
        ));
    let request = axum::extract::Request::get("/kind?internalWork=true")
        .header("internalWork", "true")
        .body(axum::body::Body::empty())
        .unwrap();
    let response = app.oneshot(request).await.unwrap();
    let body = axum::body::to_bytes(response.into_body(), 64)
        .await
        .unwrap();
    assert_eq!(
        &body[..],
        b"true false",
        "the REST middleware must run requests as client commands"
    );
}

/// Sends frames over real `/falcon` and `/cluster` sockets and observes, inside
/// the frame handler, how each one runs. On `/falcon` every frame is a client
/// command and nothing else, whatever it claims. On `/cluster` only a literal
/// `"internalOrigin": true` stops a client-command frame from being one
/// (#4043), and only a literal `"internalWork": true` on a non-Raft frame makes
/// it a continuation (#4575); neither mark, nor `operatorOrigin`, implies the
/// other.
async fn assert_only_cluster_marks_change_how_a_frame_runs() {
    use futures_util::SinkExt as _;
    use serde_json::{Value, json};
    use tokio_tungstenite::tungstenite::{Message, client::IntoClientRequest as _};

    use crate::clustered_startup_tests::{serve_router, versioned_cluster_request};

    let server = super::build_server_in_memory(
        vec![super::Journal::in_memory()],
        crate::cluster::Topology::single(1),
    );
    let (probe, mut seen) = tokio::sync::mpsc::unbounded_channel();
    *server.frame_work_kind_for_test.lock().unwrap() = Some(probe);
    let registry = crate::falcon::Registry::new();
    let app = crate::falcon::router(server.clone(), registry.clone())
        .merge(crate::falcon::cluster_router(server, registry, None));
    let (_, port) = serve_router(app).await;

    let public = [
        ("heartbeat", json!({"type": "heartbeat"})),
        (
            "create_instance",
            json!({"type": "createInstance", "corr": 1, "processDefinitionId": "missing"}),
        ),
        (
            "complete_job",
            json!({"type": "completeJob", "corr": 2, "jobKey": "42"}),
        ),
    ];
    let peer_only = [
        (
            "update_job",
            json!({"type": "updateJob", "corr": 3, "jobKey": "42"}),
        ),
        (
            "raft",
            json!({"type": "raft", "corr": 4, "partition": 0, "rpc": ""}),
        ),
    ];
    let marks = [
        None,
        Some(json!(true)),
        Some(json!(false)),
        Some(json!("true")),
        Some(json!(1)),
        Some(Value::Null),
    ];
    for cluster in [false, true] {
        let request = if cluster {
            versioned_cluster_request(&format!("ws://127.0.0.1:{port}/cluster"))
        } else {
            format!("ws://127.0.0.1:{port}/falcon")
                .into_client_request()
                .unwrap()
        };
        let (mut ws, _) = tokio_tungstenite::connect_async(request).await.unwrap();
        let frames = public.iter().chain(peer_only.iter().filter(|_| cluster));
        for (frame_type, frame) in frames {
            for (origin, work, operator) in marks.iter().flat_map(|origin| {
                marks
                    .iter()
                    .flat_map(move |work| [(origin, work, false), (origin, work, true)])
            }) {
                let mut frame = frame.clone();
                if let Some(origin) = origin {
                    frame["internalOrigin"] = origin.clone();
                }
                if let Some(work) = work {
                    frame["internalWork"] = work.clone();
                }
                if operator {
                    frame["operatorOrigin"] = json!(true);
                }
                let text = frame.to_string();
                ws.send(Message::text(text.clone())).await.unwrap();
                let ran = tokio::time::timeout(std::time::Duration::from_secs(10), seen.recv())
                    .await
                    .unwrap_or_else(|_| panic!("frame never reached the handler: {text}"))
                    .unwrap();
                let set = |mark: &Option<Value>| *mark == Some(json!(true));
                let raft = *frame_type == "raft";
                let client = !cluster || !(raft || set(origin));
                let continuation = cluster && !raft && set(work);
                assert_eq!(
                    ran,
                    (*frame_type, client, continuation),
                    "(frame type, client command, continuation); cluster={cluster} {text}"
                );
            }
        }
    }
}
