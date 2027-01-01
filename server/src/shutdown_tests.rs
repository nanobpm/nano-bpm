use axum::{Router, routing::get};
use futures_util::StreamExt as _;
use tower::ServiceExt as _;

use super::*;

/// One shutdown notification must release every listener waiting on it
/// (the gateway and its loopback companion), so `main` can await both.
#[tokio::test]
async fn one_shutdown_notification_releases_every_waiter() {
    let (tx, rx) = tokio::sync::watch::channel(false);
    let a = tokio::spawn(shutdown_wait(rx.clone()));
    let b = tokio::spawn(shutdown_wait(rx));
    tokio::task::yield_now().await;
    assert!(
        !a.is_finished() && !b.is_finished(),
        "must wait for the signal"
    );
    tx.send(true).expect("receivers alive");
    let both = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        a.await.expect("a");
        b.await.expect("b");
    });
    assert!(both.await.is_ok(), "both halves drain on one notification");
}

/// A dropped sender (the plaintext server panicked/returned) still
/// releases the TLS half instead of wedging shutdown forever.
#[tokio::test]
async fn dropped_sender_releases_waiter() {
    let (tx, rx) = tokio::sync::watch::channel(false);
    drop(tx);
    tokio::time::timeout(std::time::Duration::from_secs(5), shutdown_wait(rx))
        .await
        .expect("released");
}

fn state() -> &'static Shutdown {
    Box::leak(Box::new(Shutdown::new()))
}

/// The response of a route that never ends, sent as `content_type`.
async fn endless(state: &'static Shutdown, content_type: &'static str) -> Response {
    let app = Router::new()
        .route(
            "/stream/{name}",
            get(move || async move {
                let chunks = futures_util::stream::iter([Ok::<_, io::Error>("one")])
                    .chain(futures_util::stream::pending());
                (
                    [(header::CONTENT_TYPE, content_type)],
                    Body::from_stream(chunks),
                )
            }),
        )
        .layer(axum::middleware::from_fn(move |req, next| {
            tracked(state, req, next)
        }));
    let req = Request::get("/stream/secret").body(Body::empty()).unwrap();
    app.oneshot(req).await.unwrap()
}

/// Every event stream ends at shutdown, whoever produces it.
#[tokio::test]
async fn an_event_stream_ends_when_the_shutdown_starts() {
    let state = state();
    let response = endless(state, "Text/Event-Stream; charset=utf-8").await;
    let mut body = response.into_body().into_data_stream();
    assert_eq!(body.next().await.unwrap().unwrap(), "one");
    let rest = tokio::spawn(async move { body.next().await.is_none() });
    tokio::task::yield_now().await;
    assert!(!rest.is_finished());
    state.begin();
    let ended = tokio::time::timeout(Duration::from_secs(5), rest).await;
    assert!(ended.expect("the stream ends").unwrap());
    assert!(state.open.lock().unwrap().is_empty());
}

/// Another response, e.g. a download, is not cut off, but it is on the list of
/// what is open, by route template and not by URI.
#[tokio::test(start_paused = true)]
async fn the_limit_ends_the_wait_for_another_response() {
    let state = state();
    let response = endless(state, "application/octet-stream").await;
    let mut body = response.into_body().into_data_stream();
    assert_eq!(body.next().await.unwrap().unwrap(), "one");
    let limit = Duration::from_secs(3);
    let started = tokio::time::Instant::now();
    let drained = state.drain_within(body.next(), async {}, limit).await;
    assert!(drained.is_none(), "still open at the limit");
    assert_eq!(started.elapsed(), limit);
    let open = state.describe_open();
    assert!(open.starts_with("GET /stream/{name} (for "), "{open}");
    drop(body);
    assert!(state.open.lock().unwrap().is_empty());
}

/// The limit counts the time spent stopping the supervised projects.
#[tokio::test(start_paused = true)]
async fn the_limit_covers_the_supervised_projects() {
    let limit = Duration::from_secs(3);
    let started = tokio::time::Instant::now();
    let drained = state()
        .drain_within(async { 7 }, std::future::pending(), limit)
        .await;
    assert_eq!(drained, Some(7), "the listeners did drain");
    assert_eq!(started.elapsed(), limit);
}

/// The wrapper keeps the known length of a body (`Content-Length`).
#[tokio::test]
async fn a_tracked_body_keeps_its_length() {
    let state = state();
    let app = Router::new()
        .route("/", get(|| async { "hello" }))
        .layer(axum::middleware::from_fn(move |req, next| {
            tracked(state, req, next)
        }));
    let req = Request::get("/").body(Body::empty()).unwrap();
    let response = app.oneshot(req).await.unwrap();
    assert_eq!(http_body::Body::size_hint(response.body()).exact(), Some(5));
}
