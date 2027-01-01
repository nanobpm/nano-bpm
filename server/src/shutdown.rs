//! Orderly shutdown within a time limit (#5138).
//!
//! `c8ctl nano stop` sends SIGTERM and, 8 seconds later, SIGKILL. axum's
//! graceful shutdown waits for every open response without a limit, so one
//! response that does not end on its own used to end every stop in SIGKILL.
//!
//! [`serve`] runs the public listener. At the signal it starts the shutdown for
//! the whole process:
//!
//! - every listener stops accepting ([`subscribe`]);
//! - every event stream ends, whoever produces it, because [`layer`] wraps all
//!   responses: the console's own streams and those proxied from an app;
//! - a handler that waits for something to happen gives up ([`started`]);
//! - the supervised projects are stopped.
//!
//! All of that together gets [`DRAIN_LIMIT`]. What is still open then is
//! logged, and `main` returns as usual. Upgraded connections (WebSockets) do
//! not hold up the shutdown.

use std::{
    collections::BTreeMap,
    future::{Future, IntoFuture},
    io,
    pin::Pin,
    sync::{
        LazyLock, Mutex, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};

use axum::{
    body::{Body, Bytes},
    extract::{MatchedPath, Request},
    http::{Method, header},
    middleware::Next,
    response::Response,
};
use http_body::{Frame, SizeHint};
use tokio::sync::watch;

/// How long c8ctl waits between SIGTERM and SIGKILL (its `STOP_GRACE_MS`).
const C8CTL_STOP_GRACE: Duration = Duration::from_secs(8);

/// The limit for the open requests and the supervised projects together,
/// counted from the signal.
const DRAIN_LIMIT: Duration = Duration::from_millis(6_500);

/// When a handler stops waiting for something that should be quick and may hang
/// (an engine turn, a peer's answer), counted from the signal. What was committed
/// just before the signal normally arrives sooner and is still returned.
const ANSWER_LIMIT: Duration = Duration::from_secs(2);

/// The limit for the whole exit, counted from the signal: after the drain, the
/// runtime waits for blocking tasks (a running query, a file write).
const EXIT_LIMIT: Duration = Duration::from_secs(7);

/// What the blocking tasks get at least.
const MIN_BLOCKING_WAIT: Duration = Duration::from_millis(250);

const _: () = {
    assert!(ANSWER_LIMIT.as_millis() < DRAIN_LIMIT.as_millis());
    assert!(DRAIN_LIMIT.as_millis() + MIN_BLOCKING_WAIT.as_millis() <= EXIT_LIMIT.as_millis());
    assert!(EXIT_LIMIT.as_millis() < C8CTL_STOP_GRACE.as_millis());
};
// Stopping the projects must not be cut short: their processes would be left
// behind.
#[cfg(feature = "console")]
const _: () =
    assert!((nano_server_console::projects::STOP_ALL_BUDGET_MS as u128) < DRAIN_LIMIT.as_millis());

/// How many open requests the log names at the limit.
const MAX_LOGGED: usize = 20;

/// A request whose response has not ended.
struct OpenRequest {
    method: Method,
    /// The route template. The URI may carry secrets, so it is not kept.
    route: Option<MatchedPath>,
    since: Instant,
}

/// The shutdown state of one process.
pub(crate) struct Shutdown {
    down: watch::Sender<bool>,
    since: OnceLock<Instant>,
    open: Mutex<BTreeMap<u64, OpenRequest>>,
    next_id: AtomicU64,
}

impl Shutdown {
    fn new() -> Self {
        Self {
            down: watch::Sender::new(false),
            since: OnceLock::new(),
            open: Mutex::new(BTreeMap::new()),
            next_id: AtomicU64::new(0),
        }
    }

    /// Whether the shutdown has started.
    pub(crate) fn has_started(&self) -> bool {
        *self.down.borrow()
    }

    /// Resolves once the shutdown has started.
    pub(crate) async fn started(&self) {
        shutdown_wait(self.down.subscribe()).await;
    }

    /// Resolves [`ANSWER_LIMIT`] after the start of the shutdown.
    pub(crate) async fn answer_due(&self) {
        self.started().await;
        let since = self.since.get().map_or(Duration::ZERO, Instant::elapsed);
        tokio::time::sleep(ANSWER_LIMIT.saturating_sub(since)).await;
    }

    fn begin(&self) {
        self.since.get_or_init(Instant::now);
        self.down.send_replace(true);
    }

    fn track(&'static self, req: &Request) -> OpenGuard {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let request = OpenRequest {
            method: req.method().clone(),
            route: req.extensions().get::<MatchedPath>().cloned(),
            since: Instant::now(),
        };
        self.open
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(id, request);
        OpenGuard { state: self, id }
    }

    /// The open requests for the log, oldest first.
    fn describe_open(&self) -> String {
        let open = self.open.lock().unwrap_or_else(|e| e.into_inner());
        if open.is_empty() {
            return "no request (a connection is still open)".to_string();
        }
        let mut lines: Vec<String> = open
            .values()
            .take(MAX_LOGGED)
            .map(|r| {
                let route = r.route.as_ref().map_or("unmatched", MatchedPath::as_str);
                let secs = r.since.elapsed().as_secs_f64();
                format!("{} {route} (for {secs:.1} s)", r.method)
            })
            .collect();
        if open.len() > MAX_LOGGED {
            lines.push(format!("and {} more", open.len() - MAX_LOGGED));
        }
        lines.join(", ")
    }

    /// Starts the shutdown and gives `drain` and `stop_projects` together
    /// `limit`. `None` when they did not finish.
    async fn drain_within<T>(
        &self,
        drain: impl Future<Output = T>,
        stop_projects: impl Future<Output = ()>,
        limit: Duration,
    ) -> Option<T> {
        self.begin();
        let mut drained = None;
        let mut projects_stopped = false;
        let both = async {
            tokio::join!(async { drained = Some(drain.await) }, async {
                stop_projects.await;
                projects_stopped = true;
            });
        };
        if crate::store_read::within(limit, both).await.is_err() {
            if drained.is_none() {
                tracing::warn!(
                    "shutdown limit of {limit:?} reached, exiting with open requests: {}",
                    self.describe_open()
                );
            }
            if !projects_stopped {
                tracing::warn!(
                    "shutdown limit of {limit:?} reached while stopping supervised projects"
                );
            }
        }
        drained
    }
}

static SHUTDOWN: LazyLock<Shutdown> = LazyLock::new(Shutdown::new);

/// Turns true when the shutdown starts.
pub(crate) fn subscribe() -> watch::Receiver<bool> {
    SHUTDOWN.down.subscribe()
}

/// The shutdown that the current task belongs to: the process's, or in a test
/// the one set by [`scope`]. Take it before handing work to another thread.
pub(crate) fn current() -> &'static Shutdown {
    #[cfg(test)]
    if let Ok(state) = TEST_SHUTDOWN.try_with(|state| *state) {
        return state;
    }
    &SHUTDOWN
}

/// Runs `fut` with `state` as its [`current`] shutdown. A spawned task needs
/// this to keep its parent's; it only makes a difference in tests.
pub(crate) async fn scope<F: Future>(state: &'static Shutdown, fut: F) -> F::Output {
    #[cfg(test)]
    return TEST_SHUTDOWN.scope(state, fut).await;
    #[cfg(not(test))]
    {
        let _ = state;
        fut.await
    }
}

#[cfg(test)]
tokio::task_local! {
    static TEST_SHUTDOWN: &'static Shutdown;
}

/// Whether the shutdown has started.
pub(crate) fn has_started() -> bool {
    current().has_started()
}

/// Resolves once the shutdown has started.
pub(crate) async fn started() {
    current().started().await;
}

/// Resolves once `rx` observes the shutdown flag (or its sender is dropped),
/// so one signal can gracefully drain several servers (#2575).
pub(crate) async fn shutdown_wait(mut rx: watch::Receiver<bool>) {
    let _ = rx.wait_for(|down| *down).await;
}

/// Takes a request off the list of open ones when its response has ended.
struct OpenGuard {
    state: &'static Shutdown,
    id: u64,
}

impl Drop for OpenGuard {
    fn drop(&mut self) {
        self.state
            .open
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.id);
    }
}

/// A response body that keeps its request on the list of open ones and, for an
/// event stream, ends when the shutdown starts.
struct TrackedBody {
    inner: Body,
    /// Set for an event stream.
    stop: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
    _open: OpenGuard,
}

impl http_body::Body for TrackedBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, axum::Error>>> {
        // First, so that a stream that always has more to send ends too.
        if let Some(stop) = self.stop.as_mut()
            && stop.as_mut().poll(cx).is_ready()
        {
            // Ready futures must not be polled again.
            self.stop = None;
            self.inner = Body::empty();
        }
        Pin::new(&mut self.inner).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

/// The `Router::layer` middleware of every listener that serves HTTP requests.
/// Outermost, so that it sees every response.
pub(crate) async fn layer(req: Request, next: Next) -> Response {
    tracked(&SHUTDOWN, req, next).await
}

async fn tracked(state: &'static Shutdown, req: Request, next: Next) -> Response {
    let open = state.track(&req);
    let response = next.run(req).await;
    let is_event_stream = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next())
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("text/event-stream"));
    let stop = is_event_stream.then(|| {
        Box::pin(shutdown_wait(state.down.subscribe())) as Pin<Box<dyn Future<Output = ()> + Send>>
    });
    response.map(|inner| {
        Body::new(TrackedBody {
            inner,
            stop,
            _open: open,
        })
    })
}

/// Runs `main_future` and then ends the runtime, within [`EXIT_LIMIT`] of the
/// signal: dropping a runtime waits for its blocking tasks without a limit.
#[allow(
    clippy::expect_used,
    reason = "startup-only: without a runtime there is no server"
)]
pub(crate) fn run_main(main_future: impl Future<Output = ()>) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    runtime.block_on(main_future);
    if let Some(since) = SHUTDOWN.since.get() {
        let left = EXIT_LIMIT.saturating_sub(since.elapsed());
        runtime.shutdown_timeout(left.max(MIN_BLOCKING_WAIT));
    }
}

/// Runs `server`, whose graceful shutdown waits for [`started`], until the
/// process is told to stop; then drains it and the other `listeners` within
/// [`DRAIN_LIMIT`].
pub(crate) async fn serve(
    server: impl IntoFuture<Output = io::Result<()>>,
    listeners: Vec<(&'static str, tokio::task::JoinHandle<()>)>,
) -> io::Result<()> {
    let drain = async {
        let served = server.into_future().await;
        await_drain(listeners).await;
        served
    };
    tokio::pin!(drain);
    tokio::select! {
        served = &mut drain => return served,
        () = shutdown_signal() => {}
    }
    SHUTDOWN
        .drain_within(drain, reap_supervised_projects(), DRAIN_LIMIT)
        .await
        .unwrap_or(Ok(()))
}

/// Awaits every secondary listener's graceful drain (#2575, #2674): the
/// internal cluster listener, the standby source and the loopback companion.
async fn await_drain(tasks: Vec<(&'static str, tokio::task::JoinHandle<()>)>) {
    for (name, task) in tasks {
        if let Err(e) = task.await {
            tracing::error!("{name} task failed: {e}");
        }
    }
}

/// Resolves on SIGINT (ctrl-c) or SIGTERM. Without a SIGTERM handler the
/// process would die abruptly and leave its supervised apps behind.
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = match signal(SignalKind::terminate()) {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!(error = %e, "failed to install SIGTERM handler; SIGINT only");
                let _ = tokio::signal::ctrl_c().await;
                return;
            }
        };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => tracing::info!("shutdown signal received (SIGINT)"),
            _ = term.recv() => tracing::info!("shutdown signal received (SIGTERM)"),
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
        tracing::info!("shutdown signal received");
    }
}

/// Reaps every studio-supervised project (and its process group) before the
/// server exits, so runs started from the console don't orphan to init on
/// `c8 nano stop`/`restart`. No-op without the `console` feature.
async fn reap_supervised_projects() {
    #[cfg(feature = "console")]
    {
        tracing::info!("stopping supervised project runs");
        nano_server_console::projects::supervisor().stop_all().await;
    }
}

#[cfg(test)]
#[path = "shutdown_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "shutdown_answer_tests.rs"]
mod answer_tests;
