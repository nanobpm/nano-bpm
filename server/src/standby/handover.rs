//! The planned go-live (ADR 0074 sections 5 to 8, #4333).
//!
//! **Source.** Two more routes on the standby listener: `drain` (S1) pauses
//! writes and names the fence position `F`; `fence` (S3) durably records the
//! fence, the commit point. A drain that is not fenced in time ends by itself
//! and the source serves again. Once fenced, the process replaces itself with
//! a fresh one that finds the fence at boot ([`serve_if_fenced`]): no stream,
//! timer or background writer of the old leader outlives the fence. That node
//! answers every request with 503 and the new leader's address, and repeats
//! the fence reply to the standby.
//!
//! **Standby.** `standby go-live` follows the tail until it is ready, drains
//! the source, applies through `F`, compares the engine state, the continuation
//! metadata and the job locks ([`HandoverDigests`]) and the history
//! ([`super::history_check`]) at `F`, has the source fenced, records the proof
//! and then the lead. Run again after any interruption, it continues from its
//! own `handover.json`. The rollback
//! commands give the lead back while nothing was written.
//!
//! Every transition goes through the kernel in
//! [`nano_server_runtime::takeover`], which is checked exhaustively.

use std::sync::Mutex;
use std::time::{Duration, Instant};

use nano_server_runtime::takeover::{
    SourceAction, SourcePhase, StandbyAction, StandbyPhase, TakeoverTrigger, decide_takeover,
    source_step, standby_step,
};
use nano_server_storage::basecopy::history_digest::{CopyTableDigest, differing_tables};
use nano_server_storage::handover::{self, Record, Ticket};
use nano_server_storage::journal::Commit;
use nano_server_storage::seglog;
use nanobpmn_engine_core::digest::{HandoverDigests, handover_digests};

use super::history_check::{self, Comparison, Follower};
use super::retention::RetentionSettings;
use super::*;

const DRAIN_PATH: &str = "/standby/v1/handover/drain";
const ABORT_PATH: &str = "/standby/v1/handover/abort";
const FENCE_PATH: &str = "/standby/v1/handover/fence";
/// Names the new leader on every answer of a fenced node.
const NEW_LEADER_HEADER: &str = "x-nano-new-leader";

/// How long the source pauses writes for one go-live before it resumes. The
/// standby reads the same setting for how long it waits for the drain.
const DRAIN_TIMEOUT_ENV: &str = "NANOBPMN_STANDBY_DRAIN_TIMEOUT_MS";
const DRAIN_TIMEOUT: Duration = Duration::from_secs(30);

/// Lets the fence reply leave before the source restarts itself.
const RESTART_DELAY: Duration = Duration::from_millis(300);
/// How long the standby asks for the fence before it gives up for this run.
const FENCE_WAIT: Duration = Duration::from_secs(30);
/// How long a fence, abort or history request waits for its answer.
pub(super) const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// How much longer than the drain timeout the standby waits for the drain, so
/// that a source that gives up can still say why.
const DRAIN_REPLY_MARGIN: Duration = Duration::from_secs(5);
/// How long a fenced node waits for the data-directory lock at its start.
const LOCK_WAIT: Duration = Duration::from_secs(10);

fn crash_point(at: &str) {
    handover::crash_point(at);
}

// ----------------------------------------------------------------- source

#[derive(serde::Serialize, serde::Deserialize)]
struct DrainRequest {
    journal: String,
    standby_id: String,
    new_leader: String,
    /// The standby's durable position, and the lag it calls ready.
    position: u64,
    max_lag_events: u64,
    /// The history comparison that both sides are ready for.
    comparison: String,
    /// The last document change the standby applied; `None` without a local
    /// document store, or from a standby that does not say.
    #[serde(default)]
    documents: Option<u64>,
    /// What the standby will lead with.
    retention: RetentionSettings,
}

impl DrainRequest {
    /// Refuses a standby that the source, at `events` and `documents`, is too
    /// far ahead of: writes would be paused until it caught up on both. They
    /// would also be paused until the source's own read model, at `projected`,
    /// reached the last event (#4537).
    fn check_lag(
        &self,
        events: u64,
        documents: Option<u64>,
        projected: u64,
    ) -> Result<(), Refusal> {
        let unprojected = events.saturating_sub(projected);
        let events = events.saturating_sub(self.position);
        let documents = match (documents, self.documents) {
            (Some(head), Some(applied)) => head.saturating_sub(applied),
            _ => 0,
        };
        let max = self.max_lag_events;
        let why = if events.saturating_add(documents) > max {
            format!(
                "the standby is {events} events and {documents} document changes behind (at \
                 most {max} together)\n"
            )
        } else if unprojected > max {
            format!("the source's read model is {unprojected} events behind (at most {max})\n")
        } else {
            return Ok(());
        };
        Err((StatusCode::TOO_EARLY, why))
    }
}

/// The source's answer to a [`DrainRequest`].
#[derive(Clone, serde::Serialize, serde::Deserialize)]
struct Drained {
    ticket: Ticket,
    /// The source's clock once drained: both sides compare the job locks that
    /// end later.
    locks_at: u64,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct FenceRequest {
    ticket: Ticket,
    /// The standby's engine at the fence position; `None` once it restarted.
    /// A source of an earlier release reads this and [`Self::ticket`] alone.
    digests: Option<HandoverDigests>,
    /// The standby's history at `ticket.position`; empty once it restarted, or
    /// from a standby that does not say, which matches no history.
    #[serde(default)]
    history: Vec<CopyTableDigest>,
    /// Its [`State::documents`].
    #[serde(default)]
    documents: Option<String>,
}

impl FenceRequest {
    fn new(ticket: Ticket, standby: Option<State>, history: Vec<CopyTableDigest>) -> Self {
        let (digests, documents) = standby.map(|s| (s.digests, s.documents)).unzip();
        Self {
            ticket,
            digests,
            history,
            documents: documents.flatten(),
        }
    }

    /// The standby's state at the fence position; `None` once it restarted.
    fn standby(&self) -> Option<State> {
        self.digests.clone().map(|digests| State {
            digests,
            documents: self.documents.clone(),
        })
    }
}

/// What both sides hold at the fence position: the engine's digests, and the
/// documents' [`document_tail::inventory`] when the source keeps a local
/// document store.
#[derive(Clone, Default)]
struct State {
    digests: HandoverDigests,
    documents: Option<String>,
}

impl State {
    /// What of `standby`'s differs from this source's, in words.
    fn difference(&self, standby: &State) -> Option<&'static str> {
        self.digests
            .difference(&standby.digests)
            .or((self.documents != standby.documents).then_some("set of documents"))
    }
}

/// The source's answer to a [`FenceRequest`]. An HTTP error, whatever its
/// status and whoever sent it, says nothing about the fence.
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(tag = "fence", rename_all = "snake_case")]
enum FenceAnswer {
    /// The fence is durable.
    Proven { ticket: Ticket },
    /// This ticket is not fenced and never will be: its abort is on record
    /// ([`not_fenced`]).
    Never { ticket: Ticket, why: String },
    /// This data directory holds neither the fence nor the abort. It may be a
    /// source that restarted during the drain, another node, or a backup of a
    /// source that is fenced.
    Unknown,
}

/// The answer for a ticket that the source in `dir` did not fence.
fn not_fenced(dir: &Path, ticket: Ticket, why: &str) -> Result<FenceAnswer, Refusal> {
    Ok(
        if handover::aborted(dir, &ticket.attempt).map_err(unavailable)? {
            FenceAnswer::Never {
                ticket,
                why: why.into(),
            }
        } else {
            FenceAnswer::Unknown
        },
    )
}

/// What the source knows at the fence position.
#[derive(Clone)]
struct AtFence {
    ticket: Ticket,
    /// Where clients go next.
    new_leader: String,
    state: State,
    /// Kept until the drain ends, because retention waits only while it
    /// lives; the history is read from it at the fence.
    history: Arc<Comparison>,
}

struct Drain {
    phase: SourcePhase,
    /// The current attempt; the fence is only for its ticket.
    attempt: String,
    /// Set once the source is drained.
    ready: Option<AtFence>,
    /// The fence write failed: whether it is on disk is unknown, so the
    /// source neither resumes nor drains again until a retry or a restart.
    in_doubt: bool,
    /// When the write pause began.
    since: Option<Instant>,
}

/// Held across a whole transition, so an abort never interleaves with a fence.
static DRAIN: tokio::sync::Mutex<Drain> = tokio::sync::Mutex::const_new(Drain {
    phase: SourcePhase::Serving,
    attempt: String::new(),
    ready: None,
    in_doubt: false,
    since: None,
});

/// The internal listener's address, which the restarted source binds again.
static INTERNAL_ADDR: Mutex<Option<SocketAddr>> = Mutex::new(None);

pub(super) fn note_internal_addr(addr: SocketAddr) {
    *INTERNAL_ADDR.lock().unwrap_or_else(|e| e.into_inner()) = Some(addr);
}

pub(super) type Refusal = (StatusCode, String);

pub(super) fn conflict(why: impl std::fmt::Display) -> Refusal {
    (StatusCode::CONFLICT, format!("{why}\n"))
}

fn unavailable(why: impl std::fmt::Display) -> Refusal {
    (StatusCode::SERVICE_UNAVAILABLE, format!("{why}\n"))
}

pub(super) fn internal(why: impl std::fmt::Display) -> Refusal {
    (StatusCode::INTERNAL_SERVER_ERROR, format!("{why}\n"))
}

pub(super) fn source_router() -> axum::Router {
    axum::Router::new()
        .route(DRAIN_PATH, axum::routing::post(drain_route))
        .route(ABORT_PATH, axum::routing::post(abort_route))
        .route(FENCE_PATH, axum::routing::post(fence_route))
}

/// Runs a transition to its end even when the caller hangs up.
pub(super) async fn detached<T: serde::Serialize + Send + 'static>(
    headers: &HeaderMap,
    work: impl Future<Output = Result<T, Refusal>> + Send + 'static,
) -> Response {
    if let Err(r) = secret_gate(headers) {
        return r.into_response();
    }
    match tokio::spawn(work).await {
        Ok(Ok(body)) => axum::Json(body).into_response(),
        Ok(Err(r)) => r.into_response(),
        Err(e) => internal(e).into_response(),
    }
}

pub(super) fn parse<T: serde::de::DeserializeOwned>(body: &[u8]) -> Result<T, Refusal> {
    serde_json::from_slice(body).map_err(|e| (StatusCode::BAD_REQUEST, format!("{e}\n")))
}

async fn drain_route(headers: HeaderMap, body: axum::body::Bytes) -> Response {
    detached(&headers, async move { drain(parse(&body)?).await }).await
}

async fn abort_route(headers: HeaderMap, body: axum::body::Bytes) -> Response {
    detached(&headers, async move {
        let ticket: Ticket = parse(&body)?;
        abort(&ticket.attempt).await;
        Ok(())
    })
    .await
}

async fn fence_route(headers: HeaderMap, body: axum::body::Bytes) -> Response {
    detached(&headers, async move { fence(parse(&body)?).await }).await
}

fn drain_timeout() -> Duration {
    std::env::var(DRAIN_TIMEOUT_ENV)
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .map_or(DRAIN_TIMEOUT, Duration::from_millis)
}

/// S1: pauses writes, document changes and ticks, and names the fence position.
/// A new drain replaces an unfinished one, whose ticket can then never be fenced.
async fn drain(req: DrainRequest) -> Result<Drained, Refusal> {
    handover::check_platform().map_err(conflict)?;
    check_journal(Some(&req.journal)).map_err(conflict)?;
    let new_leader = leader_url(&req.new_leader).map_err(conflict)?;
    // Before anything is paused.
    RetentionSettings::configured()
        .and_then(|own| own.check(&req.retention))
        .map_err(conflict)?;
    let (source, shard) = crate::base_copy_trigger::registered()?;
    let events = || {
        source
            .shared
            .total_events
            .load(std::sync::atomic::Ordering::Acquire)
    };
    // Nothing is paused yet: the standby follows on and asks again.
    let documents = documents::store().tail().map(|t| t.head());
    req.check_lag(events(), documents, shard.exported_position() as u64)?;
    let attempt = uuid::Uuid::new_v4().simple().to_string();
    // One budget for the whole drain, as the standby waits no longer for it.
    let began = Instant::now();
    let (commit, comparison) = {
        let mut state = DRAIN.lock().await;
        // From here on it belongs to this drain and ends with it.
        let comparison = history_check::take_ready(&req.comparison)?;
        supersede(&mut state).await?;
        state.phase = source_step(state.phase, SourceAction::BeginDrain);
        state.attempt = attempt.clone();
        state.ready = None;
        state.since = Some(Instant::now());
        // Under the lock, so an older attempt's abort cannot lift this hold.
        documents::store().pause();
        let held = source.engine.try_with(|j| j.hold_for_handover()).await;
        let commit = match held {
            Some(Ok(commit)) => commit,
            Some(Err(e)) => {
                resume(&mut state).await;
                return Err(unavailable(e));
            }
            None => {
                resume(&mut state).await;
                return Err(unavailable("the engine stopped"));
            }
        };
        let commit = if handover::hooked("source-journal-stalls") {
            let (never, ack) = tokio::sync::oneshot::channel();
            std::mem::forget(never);
            commit.detach();
            Commit::from_ack(ack)
        } else {
            commit
        };
        let timer = attempt.clone();
        tokio::spawn(async move {
            tokio::time::sleep(drain_timeout()).await;
            if abort(&timer).await {
                tracing::warn!("the go-live was not fenced in time; this source serves again");
            }
        });
        (commit, comparison)
    };
    // Without the lock, so the timer can end this drain while the journal's
    // writer stalls.
    let durable = crate::store_read::within(drain_timeout(), async {
        if handover::hooked("source-journal-slow") {
            tokio::time::sleep(DRAIN_TIMEOUT + Duration::from_secs(1)).await;
        }
        commit.wait_durable().await
    })
    .await;
    if !matches!(durable, Ok(true)) {
        abort(&attempt).await;
        return Err(unavailable("the journal could not be made durable"));
    }
    // Before `F` is read: a change under way may name a later position. Within
    // the same budget too, as another process may hold the store's lock.
    let settled = tokio::task::spawn_blocking(|| documents::store().settle());
    let left = drain_timeout().saturating_sub(began.elapsed());
    let documents = match crate::store_read::within(left, settled).await {
        Ok(Ok(Ok(documents))) => documents,
        failure => {
            abort(&attempt).await;
            let why = match failure {
                Ok(Ok(Err(e))) => e.detail(),
                Ok(Err(e)) => e.to_string(),
                _ => "a document change does not end".to_string(),
            };
            return Err(unavailable(format!(
                "the documents could not be read: {why}"
            )));
        }
    };
    let (documents, inventory) = documents.unzip();
    crash_point("source-draining");
    // Nothing is written from here on, so this is the end of the journal.
    let position = events();
    while (shard.exported_position() as u64) < position {
        if began.elapsed() > drain_timeout() {
            abort(&attempt).await;
            return Err(unavailable(
                "the read model did not reach the journal's end",
            ));
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let locks_at = crate::now_millis();
    let digests = source
        .engine
        .try_with(move |j| j.handover_digests(locks_at))
        .await;
    let Some(digests) = digests.flatten() else {
        abort(&attempt).await;
        return Err(unavailable("the engine state could not be digested"));
    };
    let ticket = Ticket {
        attempt: attempt.clone(),
        position,
        standby_id: req.standby_id,
        documents,
    };
    let mut state = DRAIN.lock().await;
    if state.phase != SourcePhase::Draining || state.attempt != attempt {
        return Err(conflict("this go-live was aborted"));
    }
    state.ready = Some(AtFence {
        ticket: ticket.clone(),
        new_leader,
        state: State {
            digests,
            documents: inventory,
        },
        history: Arc::new(comparison),
    });
    tracing::info!(position, "drained for a go-live; writes are paused");
    Ok(Drained { ticket, locks_at })
}

/// Ends an unfinished drain in favour of a newer go-live. Refuses once a fence
/// is or may be on disk.
async fn supersede(state: &mut Drain) -> Result<(), Refusal> {
    if state.in_doubt {
        return Err(unavailable(
            "an earlier fence write is in doubt; restart the source",
        ));
    }
    match state.phase {
        SourcePhase::Serving => {}
        SourcePhase::Draining => resume(state).await,
        SourcePhase::Fenced => return Err(conflict("this source is already fenced")),
    }
    Ok(())
}

/// Ends an unfinished drain, and lets none start, fence or end while the
/// result lives. A new history comparison takes the retention hold, and the
/// drain's totals count only while the hold is its own.
pub(super) async fn without_drain() -> Result<impl Send, Refusal> {
    let mut state = DRAIN.lock().await;
    supersede(&mut state).await?;
    Ok(state)
}

/// Ends the drain `attempt` before its fence. `false` when there is nothing
/// to end: another attempt, a fence, or a fence that may be on disk.
async fn abort(attempt: &str) -> bool {
    let mut state = DRAIN.lock().await;
    if state.phase != SourcePhase::Draining || state.in_doubt || state.attempt != attempt {
        return false;
    }
    resume(&mut state).await;
    true
}

/// Ends the current drain unfenced: the source serves again, then records the
/// abort. Without that record the standby keeps its ticket.
async fn resume(state: &mut Drain) {
    state.phase = source_step(state.phase, SourceAction::Abort);
    state.ready = None;
    if state.phase == SourcePhase::Serving
        && let Ok((source, _)) = crate::base_copy_trigger::registered()
    {
        let _ = source.engine.try_with(|j| j.release_handover_hold()).await;
        documents::store().resume();
        let (dir, attempt) = (source.shared.dir.clone(), state.attempt.clone());
        let noted = tokio::task::spawn_blocking(move || handover::note_abort(&dir, &attempt)).await;
        if let Err(e) = noted.unwrap_or_else(|e| Err(io::Error::other(e))) {
            tracing::warn!("the aborted go-live could not be recorded: {e}");
        }
    }
}

/// S3: durably fences this source for the ticket (see [`FenceAnswer`]).
async fn fence(req: FenceRequest) -> Result<FenceAnswer, Refusal> {
    let mut state = DRAIN.lock().await;
    let (source, _) = crate::base_copy_trigger::registered()?;
    let dir = source.shared.dir.clone();
    let aborted = "the source serves on: this go-live was aborted";
    let ready = state.ready.clone();
    let Some(AtFence {
        ticket,
        new_leader,
        state: at_fence,
        history,
    }) = ready.filter(|d| d.ticket == req.ticket)
    else {
        return not_fenced(&dir, req.ticket, aborted);
    };
    if state.phase == SourcePhase::Fenced {
        return Ok(FenceAnswer::Proven { ticket });
    }
    // In doubt, this ticket's digests already matched and its fence may be on
    // disk: only the fence can follow, also for a standby that restarted and
    // no longer knows them.
    if !state.in_doubt {
        let differs = |what: String| {
            format!(
                "the consistency check failed: the standby's {what} at the fence position; the \
                 source serves on, take a new base copy"
            )
        };
        let why = match &req.standby() {
            None => Some(
                "the standby restarted before the fence; the source serves on, run \
                 `standby go-live` again"
                    .to_string(),
            ),
            Some(standby) => match at_fence.difference(standby) {
                Some(what) => Some(differs(format!("{what} differs"))),
                None => {
                    let position = ticket.position;
                    let ours = tokio::task::spawn_blocking(move || history.totals(position)).await;
                    match ours.unwrap_or_else(|e| Err(e.to_string())) {
                        Err(e) => Some(format!(
                            "the history could not be compared: {e}; the source serves on, run \
                             `standby go-live` again"
                        )),
                        Ok(ours) => {
                            let tables = differing_tables(&ours, &req.history)
                                .map_err(|e| (StatusCode::BAD_REQUEST, e))?;
                            (!tables.is_empty()).then(|| {
                                differs(format!("history differs in {}", tables.join(", ")))
                            })
                        }
                    }
                }
            },
        };
        if let Some(why) = why {
            resume(&mut state).await;
            return not_fenced(&dir, ticket, &why);
        }
    }
    let next = source_step(state.phase, SourceAction::Fence { ack_current: true });
    if next != SourcePhase::Fenced {
        return not_fenced(&dir, ticket, aborted);
    }
    crash_point("source-before-fence");
    if handover::hooked("source-fence-stalls") {
        eprintln!("nanobpm: the fence stalls");
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    let fenced_for = ticket.clone();
    state.in_doubt = true;
    let record = tokio::task::spawn_blocking(move || handover::fence(&dir, fenced_for, new_leader))
        .await
        .map_err(|e| unavailable(format!("the fence is in doubt: {e}")))?
        .map_err(|e| unavailable(format!("the fence is in doubt: {e}")))?;
    state.in_doubt = false;
    state.phase = next;
    crash_point("source-fenced");
    let paused_ms = state.since.map(|t| t.elapsed().as_millis() as u64);
    tracing::warn!(paused_ms, "{record}");
    // A unit test's process is not the node's.
    if !cfg!(test) {
        std::thread::spawn(|| {
            std::thread::sleep(RESTART_DELAY);
            restart_fenced();
        });
    }
    Ok(FenceAnswer::Proven { ticket })
}

/// Replaces this process with a fresh start of itself, which finds the fence.
/// Where that is impossible it ends, for its supervisor to start again.
fn restart_fenced() -> ! {
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        let mut command = std::process::Command::new(std::env::current_exe().unwrap_or_default());
        command.args(std::env::args_os().skip(1));
        if let Some(addr) = *INTERNAL_ADDR.lock().unwrap_or_else(|e| e.into_inner()) {
            command.env("NANOBPMN_INTERNAL_ADDR", addr.to_string());
        }
        let e = command.exec();
        eprintln!("nanobpm: cannot restart as a fenced node: {e}");
    }
    std::process::exit(75);
}

/// Locks `dir`, and reads its fence and makes it durable under the lock: a
/// `rollback-resume` may have lifted the one seen before, and a fence that a
/// power loss could take back must not be proven to the standby. `None`, with the lock released, when it did.
///
/// Waits up to `wait` for the lock: after [`restart_fenced`], the kernel may
/// release the replaced image's files only some milliseconds into this one.
fn lock_fenced(dir: &Path, wait: Duration) -> io::Result<Option<(std::fs::File, Ticket, String)>> {
    let started = Instant::now();
    let lock = loop {
        match basecopy_transfer::lock_data_dir(dir) {
            Err(e) if e.kind() == io::ErrorKind::WouldBlock && started.elapsed() < wait => {
                std::thread::sleep(Duration::from_millis(10));
            }
            locked => break locked?,
        }
    };
    Ok(match handover::load_settled(dir)? {
        Some(Record::Fenced {
            ticket, new_leader, ..
        }) => Some((lock, ticket, new_leader)),
        _ => None,
    })
}

/// Serves as a fenced node, and returns `true` at shutdown, when one of the
/// data directories was handed over. `false`: this is not a fenced node.
pub(crate) async fn serve_if_fenced(
    dirs: &[PathBuf],
    public_tls: Option<Arc<nano_server_net::public_tls::ServerConfigTls>>,
) -> bool {
    // An unreadable record is refused with the serving lock.
    let is_fenced = |dir: &&PathBuf| matches!(handover::load(dir), Ok(Some(Record::Fenced { .. })));
    let Some(dir) = dirs.iter().find(is_fenced) else {
        return false;
    };
    let fenced = lock_fenced(dir, LOCK_WAIT).unwrap_or_else(|e| refuse_boot(&e.to_string()));
    let Some((_lock, ticket, new_leader)) = fenced else {
        return false;
    };
    if let Err(e) = serve_fenced(dir, ticket, new_leader, public_tls).await {
        refuse_boot(&e);
    }
    true
}

async fn serve_fenced(
    dir: &Path,
    ticket: Ticket,
    new_leader: String,
    public_tls: Option<Arc<nano_server_net::public_tls::ServerConfigTls>>,
) -> Result<(), String> {
    let mut listeners = Vec::new();
    if source_enabled()
        && let Some(addr) = crate::falcon::internal_addr_from_env()?
    {
        let tls = nano_server_net::cluster_tls::ClusterTls::effective()
            .server_config()
            .map_err(|e| e.to_string())?;
        let dir = dir.to_path_buf();
        let routes = axum::Router::new()
            .route(
                FENCE_PATH,
                axum::routing::post(move |headers: HeaderMap, body: axum::body::Bytes| {
                    fenced_reply(headers, body, dir, ticket)
                }),
            )
            .fallback(|| async { conflict("this source handed over and is fenced") });
        let source = serve_source(addr, routes, tls, crate::shutdown::subscribe()).await?;
        listeners.push(("standby source listener", source));
    }
    let port = std::env::var("PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(8080);
    let addr = SocketAddr::new(crate::listen_ip_or_exit(), port);
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|e| format!("cannot bind {addr}: {e}"))?;
    let port = listener.local_addr().map_or(port, |a| a.port());
    println!("LISTENING_PORT={port}\nSTANDBY_FENCED new_leader={new_leader}");
    let _ = io::Write::flush(&mut io::stdout());
    tracing::warn!("this node handed over to {new_leader}; it answers 503 only");
    let app = moved_app(&new_leader);
    match public_tls {
        Some(tls) => {
            let listener =
                nano_server_net::cluster_tls::TlsListener::with_loopback_plaintext(listener, tls)
                    .map_err(|e| e.to_string())?;
            let server =
                axum::serve(listener, app).with_graceful_shutdown(crate::shutdown::started());
            crate::shutdown::serve(server, listeners).await
        }
        None => {
            let server =
                axum::serve(listener, app).with_graceful_shutdown(crate::shutdown::started());
            crate::shutdown::serve(server, listeners).await
        }
    }
    .map_err(|e| e.to_string())
}

/// Repeats the fence reply, whose first copy may have been lost.
async fn fenced_reply(
    headers: HeaderMap,
    body: axum::body::Bytes,
    dir: PathBuf,
    ticket: Ticket,
) -> Response {
    detached(&headers, async move {
        let req: FenceRequest = parse(&body)?;
        if req.ticket == ticket {
            Ok(FenceAnswer::Proven { ticket })
        } else {
            not_fenced(
                &dir,
                req.ticket,
                "this source is fenced for another go-live",
            )
        }
    })
    .await
}

/// Answers every request with 503 and the new leader.
fn moved_app(new_leader: &str) -> axum::Router {
    let body = serde_json::json!({
        "type": "about:blank",
        "title": "HANDED_OVER",
        "status": 503,
        "detail": format!("This node handed over to {new_leader}. Send requests there."),
        "newLeader": new_leader,
    })
    .to_string();
    let leader = new_leader.to_string();
    crate::retry_after::layer(axum::Router::new().fallback(move || async move {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            [
                ("content-type", "application/problem+json".to_string()),
                (NEW_LEADER_HEADER, leader),
            ],
            body,
        )
    }))
}

/// The new leader's client address: an absolute http(s) URL.
fn leader_url(raw: &str) -> Result<String, String> {
    match reqwest::Url::parse(raw) {
        Ok(url) if matches!(url.scheme(), "http" | "https") && url.has_host() => {
            Ok(url.as_str().trim_end_matches('/').to_string())
        }
        _ => Err(format!("{raw:?} is not an http(s) URL for the new leader")),
    }
}

// ---------------------------------------------------------------- standby

const GO_LIVE_USAGE: &str = "usage: standby go-live --source <source internal listener URL> \
--data-dir <attached directory> --new-leader <client URL of this node> [--max-lag-events <n>] \
[--ready-ms <n>] [--serve]\n\n\
Makes this standby the leader (ADR 0074). It follows the source until its lag stays under the \
bound (1000 events and document changes for 2000 ms by default), has the source stop writes, applies the rest, \
compares both engines and histories, has the source fence itself durably, and records the lead in \
<data-dir>. \
When the source keeps a local document store, set NANOBPM_DOCUMENT_STORE=local and \
NANOBPM_DOCUMENT_STORE_PATH=<data-dir>/external/documents, here and for the server. \
Then start the server on <data-dir>; --serve does so in this process. Run the same command \
again after any interruption. A failure before the fence returns the source to service; after \
it the source answers 503 and names <client URL>, also after a restart.\n\n\
When the source is gone for good: add --source-unreachable --confirm-source-stopped. The second \
flag is your statement that the source's host is off or its data directory can never be served \
again. Nothing checks it: a source that comes back would lead too. Events the standby had not \
received are lost.\n\n\
To go back while the new leader has written nothing (no event, job or document), stop it and run on its host:\n\
  standby rollback-release --data-dir <new leader's directory> --proof <file to write>\n\
then stop the fenced source, copy the file to its host, and run there:\n\
  standby rollback-resume --data-dir <source's directory> --proof <file>\n\
and start the source again.";

/// Exit code: the fence is unknown; the command must be run again.
const EXIT_UNKNOWN: i32 = 5;

#[derive(Debug, Clone, PartialEq, Eq)]
struct GoLive {
    source: String,
    data_dir: PathBuf,
    new_leader: String,
    max_lag_events: u64,
    ready: Duration,
    serve: bool,
    unreachable: bool,
    confirmed: bool,
}

#[derive(Debug, PartialEq, Eq)]
enum Handover {
    GoLive(GoLive),
    Release { data_dir: PathBuf, proof: PathBuf },
    Resume { data_dir: PathBuf, proof: PathBuf },
}

/// Whether `args` run a go-live, which talks to a source as `attach` does.
pub(super) fn is_go_live(args: &[String]) -> bool {
    matches!(parse_handover(args), Ok(Some(Handover::GoLive(_))))
}

/// Parses the handover commands: `Ok(None)` for another command.
fn parse_handover(args: &[String]) -> Result<Option<Handover>, String> {
    let sub = match (args.first().map(String::as_str), args.get(1)) {
        (Some("standby"), Some(sub))
            if matches!(
                sub.as_str(),
                "go-live" | "rollback-release" | "rollback-resume"
            ) =>
        {
            sub.as_str()
        }
        _ => return Ok(None),
    };
    let usage = || GO_LIVE_USAGE.to_string();
    let (mut source, mut data_dir, mut leader, mut proof) = (None, None, None, None);
    let (mut max_lag_events, mut ready_ms) = (1000u64, 2000u64);
    let (mut serve, mut unreachable, mut confirmed) = (false, false, false);
    let mut rest = args[2..].iter();
    while let Some(a) = rest.next() {
        let mut value = || rest.next().cloned().ok_or_else(usage);
        match (sub, a.as_str()) {
            (_, "--data-dir") => data_dir = Some(PathBuf::from(value()?)),
            // Read by the config loader (cluster secret and TLS).
            (_, "--config") => drop(value()?),
            ("go-live", "--source") => source = Some(value()?.trim_end_matches('/').to_string()),
            ("go-live", "--new-leader") => leader = Some(leader_url(&value()?)?),
            ("go-live", "--max-lag-events") => {
                max_lag_events = value()?.parse().map_err(|_| usage())?;
            }
            ("go-live", "--ready-ms") => ready_ms = value()?.parse().map_err(|_| usage())?,
            ("go-live", "--serve") => serve = true,
            ("go-live", "--source-unreachable") => unreachable = true,
            ("go-live", "--confirm-source-stopped") => confirmed = true,
            ("rollback-release" | "rollback-resume", "--proof") => {
                proof = Some(PathBuf::from(value()?));
            }
            _ => return Err(usage()),
        }
    }
    let data_dir = data_dir.ok_or_else(usage)?;
    Ok(Some(match sub {
        "go-live" => Handover::GoLive(GoLive {
            source: source.ok_or_else(usage)?,
            data_dir,
            new_leader: leader.ok_or_else(usage)?,
            max_lag_events,
            ready: Duration::from_millis(ready_ms),
            serve,
            unreachable,
            confirmed,
        }),
        "rollback-release" => Handover::Release {
            data_dir,
            proof: proof.ok_or_else(usage)?,
        },
        _ => Handover::Resume {
            data_dir,
            proof: proof.ok_or_else(usage)?,
        },
    }))
}

/// Why a handover command stopped, with its exit code.
type Stop = (i32, String);

fn failed(e: impl std::fmt::Display) -> Stop {
    (1, e.to_string())
}

/// Runs a handover command, returning the exit code, or `None` for another.
pub(super) async fn run_cli(args: &[String]) -> Option<i32> {
    let command = match parse_handover(args) {
        Ok(None) => return None,
        Ok(Some(c)) => c,
        Err(usage) => {
            eprintln!("{usage}");
            return Some(2);
        }
    };
    let handle = tokio::runtime::Handle::current();
    let done = match command {
        Handover::GoLive(go) => {
            if let Err(e) = crate::config_file::boot(args) {
                eprintln!("nanobpm: standby go-live: {e}");
                return Some(2);
            }
            let remote = match Remote::new(go.source.clone()) {
                Ok(r) => r,
                Err(e) => {
                    eprintln!("nanobpm: standby go-live: {e}");
                    return Some(2);
                }
            };
            let config = args.iter().position(|a| a == "--config");
            let config = config.and_then(|i| args.get(i + 1)).cloned();
            let serve = go.serve.then(|| (go.data_dir.clone(), config));
            let led = tokio::task::spawn_blocking(move || go_live(&remote, &handle, &go)).await;
            match (led, serve) {
                (Ok(Ok(())), Some((dir, config))) => return Some(serve_on(&dir, config)),
                (led, _) => led,
            }
        }
        Handover::Release { data_dir, proof } => {
            tokio::task::spawn_blocking(move || release(&data_dir, &proof)).await
        }
        Handover::Resume { data_dir, proof } => {
            tokio::task::spawn_blocking(move || resume_source(&data_dir, &proof)).await
        }
    };
    Some(match done {
        Ok(Ok(())) => 0,
        Ok(Err((code, why))) => {
            eprintln!("nanobpm: standby {}: {why}", args[1]);
            code
        }
        Err(e) => {
            eprintln!("nanobpm: standby {}: {e}", args[1]);
            1
        }
    })
}

/// Starts the server on the data directory that now leads.
fn serve_on(dir: &Path, config: Option<String>) -> i32 {
    let mut command = std::process::Command::new(std::env::current_exe().unwrap_or_default());
    command
        .env("NANOBPMN_DATA_DIR", dir)
        .env_remove("NANOBPMN_JOURNAL")
        .env_remove("NANOBPMN_READ_DB");
    if let Some(config) = config {
        command.args(["--config", &config]);
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        let e = command.exec();
        eprintln!("nanobpm: this node leads, but the server did not start: {e}");
        1
    }
    #[cfg(not(unix))]
    match command.status() {
        Ok(status) => status.code().unwrap_or(1),
        Err(e) => {
            eprintln!("nanobpm: this node leads, but the server did not start: {e}");
            1
        }
    }
}

/// The standby's phase as its directory records it.
fn standby_phase(record: Option<&Record>) -> Option<StandbyPhase> {
    match record {
        None => Some(StandbyPhase::Tailing),
        Some(Record::Applied { .. }) => Some(StandbyPhase::Applied),
        Some(Record::FenceProof { .. }) => Some(StandbyPhase::FenceProof),
        Some(Record::Leading { .. }) => Some(StandbyPhase::Leading),
        Some(Record::RolledBack { .. }) => Some(StandbyPhase::RolledBack),
        Some(Record::Fenced { .. } | Record::Resumed { .. }) => None,
    }
}

/// Whether the standby in `dir` may take over from `source`, with or without
/// its help. Returns the source's journal identity.
fn check_takeover(dir: &Path, source: &str) -> Result<String, Stop> {
    let (journal, _) = basecopy_transfer::check_attached(dir, source).map_err(failed)?;
    Ok(journal)
}

/// The last document change the standby in `dir` recorded, when it follows a
/// source with a local document store. Its document directory must exist.
fn takes_documents(dir: &Path, source: &str) -> io::Result<Option<u64>> {
    let attached = basecopy_transfer::check_attached(dir, source);
    let last = attached.ok().and_then(|(_, documents)| documents);
    if last.is_some() {
        basecopy::existing_documents_dir(dir)?;
    }
    Ok(last)
}

fn go_live(remote: &Remote, handle: &tokio::runtime::Handle, go: &GoLive) -> Result<(), Stop> {
    let dir = go.data_dir.as_path();
    if go.unreachable != go.confirmed {
        return Err((
            2,
            "--source-unreachable and --confirm-source-stopped go together: this node cannot \
             see whether an unreachable source still serves"
                .into(),
        ));
    }
    handover::check_platform().map_err(failed)?;
    // First of all, so that no attach changes what is checked below.
    let _lock = basecopy_transfer::lock_data_dir(dir).map_err(failed)?;
    // The server that will lead, before the source is asked for anything: under
    // these settings it must open the stores this go-live hands over. One
    // started later is checked again when it locks the directory.
    takes_documents(dir, &go.source).map_err(failed)?;
    RetentionSettings::configured().map_err(|e| (2, format!("go-live refused: {e}")))?;
    let documents = documents::configured_dir().map_err(|e| (2, e))?;
    basecopy::check_layout(
        dir,
        Some(&dir.join("journal.jsonl")),
        Some(&dir.join("read-model.sqlite")),
        crate::base_copy_trigger::configured_layout(),
        documents.as_deref(),
    )
    .map_err(|e| (2, format!("go-live refused: {e}")))?;
    let record = handover::load_settled(dir).map_err(failed)?;
    if let Some(r @ (Record::Fenced { .. } | Record::RolledBack { .. } | Record::Resumed { .. })) =
        &record
    {
        return Err(failed(format!("{} cannot go live: {r}", dir.display())));
    }
    let proven = matches!(
        record,
        Some(Record::FenceProof { .. } | Record::Leading { .. })
    );
    if go.unreachable && !proven {
        return lead_without_source(dir, go);
    }
    let ticket = match record {
        Some(Record::Leading { ticket, .. }) => {
            report_leading(&ticket);
            return Ok(());
        }
        Some(Record::FenceProof { ticket }) => ticket,
        Some(Record::Applied { ticket, .. }) => {
            // Another source knows nothing of this ticket, and its refusal
            // would end a go-live whose own source may be fenced.
            check_takeover(dir, &go.source)?;
            // The digest matched before this record was written, but only the
            // source knows whether it fenced; a fenced one does not compare.
            let request = FenceRequest::new(ticket, None, Vec::new());
            prove_fence(remote, handle, dir, request)?
        }
        _ => {
            let request = apply_through_fence(remote, handle, go)?;
            handover::store(
                dir,
                &Record::Applied {
                    ticket: request.ticket.clone(),
                    new_leader: go.new_leader.clone(),
                },
            )
            .map_err(failed)?;
            crash_point("standby-applied");
            prove_fence(remote, handle, dir, request)?
        }
    };
    decide_takeover(TakeoverTrigger::Planned {
        fence_proof: true,
        applied_through_fence: true,
        num_partitions: 1,
    })
    .map_err(failed)?;
    lead(dir, ticket, false)
}

fn lead(dir: &Path, ticket: Ticket, source_unreachable: bool) -> Result<(), Stop> {
    handover::store(
        dir,
        &Record::Leading {
            ticket: ticket.clone(),
            source_unreachable,
            activated: false,
            documents_changed: false,
        },
    )
    .map_err(failed)?;
    crash_point("standby-leading");
    report_leading(&ticket);
    Ok(())
}

fn report_leading(ticket: &Ticket) {
    println!("STANDBY_LEADING position={}", ticket.position);
    let _ = io::Write::flush(&mut io::stdout());
}

/// The most events the new leader replays after this go-live's checkpoint.
const CHECKPOINT_TAIL_EVENTS: u64 = 10_000;

/// Whether the standby is close enough to the source to drain it: with writes
/// paused, the drain waits for all that `round` still lacks. The read model
/// must cover the whole journal: a checkpoint keeps the segments it has not
/// projected, and the new leader would replay them inside the pause (#4537).
fn caught_up(round: &Round<'_>, max_lag_events: u64) -> bool {
    round.lag_events.saturating_add(round.lag_documents) <= max_lag_events
        && round.store.exported_position() as u64 >= round.position
}

/// Whether to write a checkpoint at `position`, the last one being at `last`.
fn checkpoint_due(last: Option<u64>, position: u64) -> bool {
    last.is_none_or(|at| position.saturating_sub(at) > CHECKPOINT_TAIL_EVENTS)
}

pub(super) fn post(
    remote: &Remote,
    handle: &tokio::runtime::Handle,
    path: &str,
    body: &impl serde::Serialize,
    timeout: Duration,
) -> Result<bytes::Bytes, (Option<StatusCode>, String)> {
    handle.block_on(post_async(remote, path, body, timeout))
}

pub(super) async fn post_async(
    remote: &Remote,
    path: &str,
    body: &impl serde::Serialize,
    timeout: Duration,
) -> Result<bytes::Bytes, (Option<StatusCode>, String)> {
    let req = remote
        .post(path)
        .timeout(timeout)
        .header("content-type", "application/json")
        .body(serde_json::to_vec(body).map_err(|e| (None, e.to_string()))?);
    remote.send_status(req).await
}

/// Test hook: a standby whose replay lost its key allocator's position or a
/// job lock, which no journal position shows (#4339).
fn damaged(engine: &nanobpmn_engine_core::Engine) -> Option<nanobpmn_engine_core::Engine> {
    let allocator = handover::hooked("standby-allocator-behind");
    if !allocator && !handover::hooked("standby-lock-lost") {
        return None;
    }
    let mut snapshot = engine.snapshot();
    if allocator {
        snapshot.next_local = snapshot.next_local.saturating_sub(1);
    }
    let mut damaged = nanobpmn_engine_core::Engine::from_snapshot(snapshot);
    if !allocator {
        damaged.expire_jobs(u64::MAX);
    }
    Some(damaged)
}

/// S0 to S2: follows until ready, drains the source and applies through `F`.
/// Returns the request to fence it, with this standby's state at `F`.
fn apply_through_fence(
    remote: &Remote,
    handle: &tokio::runtime::Handle,
    go: &GoLive,
) -> Result<FenceRequest, Stop> {
    let dir = go.data_dir.as_path();
    // Before the read model opens, which would split the copy for good: the
    // comparison could then never pass, also without the split.
    if nano_server_storage::split_history::enabled() {
        return Err((
            2,
            format!(
                "go-live refused: it cannot compare a read model that is split; unset {} and \
                 NANOBPMN_HISTORY_MAX_AGE on this node, and set them after the switch",
                nano_server_storage::split_history::ENV_SPLIT
            ),
        ));
    }
    let journal = check_takeover(dir, &go.source)?;
    let standby_id = uuid::Uuid::new_v4().simple().to_string();
    let mut ready_since: Option<Instant> = None;
    let mut drained: Option<Drained> = None;
    let mut history = Vec::new();
    let mut comparison = Follower::new(remote, handle, journal.clone());
    let mut at_fence = State::default();
    let retention = RetentionSettings::configured().map_err(|e| (2, e))?;
    // The position of this go-live's latest checkpoint.
    let mut checkpointed: Option<u64> = None;
    let mut stall = handover::hooked("standby-round-stalls");
    let documents_dir = basecopy::documents_dir(dir);
    // While the tail goes on and the source still serves. What is applied
    // meanwhile is checked as it arrives.
    let mut contents = takes_documents(dir, &go.source).map_err(failed)?.map(|_| {
        let dir = documents_dir.clone();
        std::thread::spawn(move || document_tail::suspect_contents(&dir))
    });
    let followed = follow_blocking(remote, handle, dir, &go.source, &mut |round| {
        let other = |e: String| FollowError::Other(e);
        let Some(Drained {
            ticket: t,
            locks_at,
        }) = &drained
        else {
            let close = caught_up(round, go.max_lag_events);
            if !close {
                ready_since = None;
            }
            // While the source still serves: the start as the new leader
            // replays only what comes after this, inside the pause (#4537).
            // The first one moves everything since the base copy, which can
            // take long, and the source's retention waits for the comparison.
            // So it comes before the comparison, which in turn does not begin
            // before the standby is close for the first time.
            if !comparison.begun() {
                if !close {
                    return Ok(Next::Follow);
                }
                if checkpoint_due(checkpointed, round.position) {
                    checkpointed = Some(round.position);
                    return Ok(Next::Checkpoint);
                }
            }
            let compared = comparison.advance(round.store, round.position);
            let Some(compared) = compared.map_err(other)? else {
                return Ok(Next::Follow);
            };
            if !close {
                return Ok(Next::Follow);
            }
            // Test hook: this round's work outlasts the source's lease.
            if std::mem::take(&mut stall) {
                eprintln!("nanobpm: the round stalls");
                std::thread::sleep(Duration::from_secs(12));
            }
            // Refreshed when following (the comparison, a lag reset or a
            // refused drain) let the tail behind it grow past its budget.
            if checkpoint_due(checkpointed, round.position) {
                checkpointed = Some(round.position);
                return Ok(Next::Checkpoint);
            }
            if ready_since.get_or_insert_with(Instant::now).elapsed() < go.ready {
                return Ok(Next::Follow);
            }
            if contents.as_ref().is_some_and(|c| !c.is_finished()) {
                return Ok(Next::Follow);
            }
            if let Some(checked) = contents.take() {
                let suspects = checked
                    .join()
                    .unwrap_or_else(|_| Err(io::Error::other("the document check failed")))
                    .map_err(|e| other(e.to_string()))?;
                // Here, between applied rounds, no change races the reads.
                document_tail::recheck_contents(&documents_dir, &suspects)
                    .map_err(|e| other(e.to_string()))?;
            }
            let answer = post(
                remote,
                handle,
                DRAIN_PATH,
                &DrainRequest {
                    journal: journal.clone(),
                    standby_id: standby_id.clone(),
                    new_leader: go.new_leader.clone(),
                    position: round.position,
                    max_lag_events: go.max_lag_events,
                    comparison: compared,
                    documents: round.documents,
                    retention: retention.clone(),
                },
                drain_timeout().saturating_add(DRAIN_REPLY_MARGIN),
            );
            let raw = match answer {
                Ok(raw) => raw,
                // The source wrote more in the meantime.
                Err((Some(StatusCode::TOO_EARLY), _)) => {
                    ready_since = None;
                    return Ok(Next::Follow);
                }
                Err((_, e)) => return Err(other(e)),
            };
            let answer: Drained = serde_json::from_slice(&raw).map_err(|e| other(e.to_string()))?;
            println!("STANDBY_DRAINED position={}", answer.ticket.position);
            drained = Some(answer);
            crash_point("standby-draining");
            return Ok(Next::Follow);
        };
        if round.position > t.position {
            return Err(other(format!(
                "the source wrote past its fence position {}; this go-live is over",
                t.position
            )));
        }
        if round.position < t.position || (round.store.exported_position() as u64) < t.position {
            return Ok(Next::Follow);
        }
        match (round.documents, t.documents) {
            (None, None) => {}
            (Some(applied), Some(last)) if applied < last => return Ok(Next::Follow),
            (Some(applied), Some(last)) if applied == last => {
                document_tail::sync_dirs(&documents_dir, dir).map_err(|e| other(e.to_string()))?;
                let inventory = document_tail::inventory(&documents_dir);
                at_fence.documents = Some(inventory.map_err(|e| other(e.to_string()))?);
            }
            (applied, last) => {
                return Err(other(format!(
                    "the source's last document change at the fence is {last:?}, this standby's \
                     is {applied:?}; this go-live is over"
                )));
            }
        }
        at_fence.digests = match damaged(round.engine) {
            Some(engine) => handover_digests(&engine, *locks_at),
            None => handover_digests(round.engine, *locks_at),
        }
        .map_err(|e| other(e.to_string()))?;
        history = comparison.totals(t.position).map_err(other)?;
        Ok(Next::Stop)
    });
    match (followed, drained.map(|d| d.ticket)) {
        (Ok(()), Some(ticket)) => Ok(FenceRequest::new(ticket, Some(at_fence), history)),
        (Ok(()), None) => Err(failed("the source was not drained")),
        (Err(e), ticket) => {
            // The source resumes now rather than at its timeout.
            if let Some(ticket) = ticket {
                let _ = post(remote, handle, ABORT_PATH, &ticket, REQUEST_TIMEOUT);
            }
            comparison.end();
            Err(match e {
                FollowError::Recopy(e) => (3, e),
                FollowError::Stopped(e) => (4, e),
                FollowError::Other(e) => failed(e),
            })
        }
    }
}

/// S3: asks for the fence until the source proves it, and records the proof.
/// Without an answer the standby stays `Applied` and does not lead.
fn prove_fence(
    remote: &Remote,
    handle: &tokio::runtime::Handle,
    dir: &Path,
    request: FenceRequest,
) -> Result<Ticket, Stop> {
    let started = Instant::now();
    loop {
        let why = match post(remote, handle, FENCE_PATH, &request, REQUEST_TIMEOUT) {
            Ok(raw) => match serde_json::from_slice(&raw) {
                Ok(FenceAnswer::Proven { ticket }) if ticket == request.ticket => {
                    let proof = Record::FenceProof {
                        ticket: ticket.clone(),
                    };
                    handover::store(dir, &proof).map_err(failed)?;
                    crash_point("standby-fence-proof");
                    return Ok(ticket);
                }
                // Tail again.
                Ok(FenceAnswer::Never { ticket, why }) if ticket == request.ticket => {
                    handover::forget_applied(dir).map_err(failed)?;
                    return Err(failed(why));
                }
                Ok(FenceAnswer::Unknown) => {
                    return Err((
                        EXIT_UNKNOWN,
                        "the node at the source's address does not know whether this go-live \
                         was fenced; this node does not lead. If that node runs on a backup or \
                         another data directory, start the source on its own and run the \
                         command again. If it is the source itself, it restarted before the \
                         fence and serves on: remove this data directory and attach again"
                            .into(),
                    ));
                }
                _ => "the source's answer proves no fence".to_string(),
            },
            Err((_, why)) => why,
        };
        if started.elapsed() > FENCE_WAIT {
            return Err((
                EXIT_UNKNOWN,
                format!(
                    "no proof that the source is fenced ({why}); this node does not lead. Run the \
                     command again once the source answers"
                ),
            ));
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}

/// `--source-unreachable`: the disaster path of the takeover kernel. The
/// operator vouches for the fence; a source that still answers refutes it.
fn lead_without_source(dir: &Path, go: &GoLive) -> Result<(), Stop> {
    check_takeover(dir, &go.source)?;
    let reachable = [answers(&go.source)?];
    decide_takeover(TakeoverTrigger::Disaster {
        is_observer: true,
        witness_ids: &[0],
        witness_reachable: &reachable,
        num_partitions: 1,
    })
    .map_err(|_| {
        failed("the source still accepts connections; stop it, or go live without --source-unreachable")
    })?;
    // A killed follower may have left these unsynced too.
    let last_document = takes_documents(dir, &go.source).map_err(failed)?;
    if last_document.is_some() {
        let documents = basecopy::documents_dir(dir);
        document_tail::check_contents(&documents).map_err(failed)?;
        document_tail::check_complete(&documents).map_err(failed)?;
        document_tail::sync_dirs(&documents, dir).map_err(failed)?;
    }
    let (_, recovery) = seglog::recover(dir).map_err(failed)?;
    let ticket = Ticket {
        attempt: "source-unreachable".into(),
        position: recovery.total_events,
        standby_id: String::new(),
        documents: last_document,
    };
    // A killed follower may have left the end of the journal unsynced.
    standby_tail::open_durable(recovery.shared).map_err(failed)?;
    eprintln!(
        "nanobpm: leading from position {} without the source's fence; the source must never \
         serve its data directory again",
        ticket.position
    );
    lead(dir, ticket, true)
}

/// Whether anything accepts a connection at the source's address.
fn answers(source: &str) -> Result<bool, Stop> {
    use std::net::ToSocketAddrs;
    let url = reqwest::Url::parse(source).map_err(failed)?;
    let host = url.host_str().unwrap_or_default();
    let host = host.trim_start_matches('[').trim_end_matches(']');
    let port = url.port_or_known_default().unwrap_or(80);
    // A name that no longer resolves is as gone as its host.
    let addrs = (host, port).to_socket_addrs().into_iter().flatten();
    Ok(addrs
        .into_iter()
        .any(|a| std::net::TcpStream::connect_timeout(&a, Duration::from_secs(5)).is_ok()))
}

// --------------------------------------------------------------- rollback

/// Rollback, first half, on the new leader: gives the lead up for good while
/// its journal still ends at `F`, and writes the release for the source.
fn release(dir: &Path, proof: &Path) -> Result<(), Stop> {
    handover::check_platform().map_err(failed)?;
    let _lock = basecopy_transfer::lock_data_dir(dir).map_err(failed)?;
    let record = handover::load_settled(dir).map_err(failed)?;
    let ticket = match &record {
        // Released before; only the proof may be missing.
        Some(Record::RolledBack { ticket }) => ticket.clone(),
        Some(Record::Leading {
            ticket,
            source_unreachable: false,
            activated,
            documents_changed,
        }) => {
            let (_, recovery) = seglog::recover(dir).map_err(failed)?;
            let written = recovery.total_events.saturating_sub(ticket.position);
            let no_writes =
                recovery.total_events == ticket.position && !activated && !documents_changed;
            let next = standby_phase(record.as_ref())
                .map(|p| standby_step(p, StandbyAction::Release { no_writes }, 1));
            if next != Some(StandbyPhase::RolledBack) {
                return Err(failed(if written == 0 && *documents_changed {
                    "this node changed documents since it took over; going back would lose that"
                        .to_string()
                } else if written == 0 && *activated {
                    "this node handed out jobs since it took over; after going back the source \
                     would hand them out again"
                        .to_string()
                } else {
                    format!(
                        "this node wrote {written} events since it took over; going back would \
                         lose them"
                    )
                }));
            }
            let released = Record::RolledBack {
                ticket: ticket.clone(),
            };
            handover::store(dir, &released).map_err(failed)?;
            crash_point("rollback-released");
            ticket.clone()
        }
        _ => {
            return Err(failed(
                "only a node that leads after a planned go-live can release the lead",
            ));
        }
    };
    let raw = serde_json::to_vec_pretty(&Record::RolledBack { ticket }).map_err(failed)?;
    std::fs::write(proof, raw).map_err(failed)?;
    println!("STANDBY_RELEASED proof={}", proof.display());
    Ok(())
}

/// Rollback, second half, on the old source: lifts exactly the fence that the
/// release names.
fn resume_source(dir: &Path, proof: &Path) -> Result<(), Stop> {
    handover::check_platform().map_err(failed)?;
    let _lock = basecopy_transfer::lock_data_dir(dir).map_err(failed)?;
    let raw = std::fs::read(proof).map_err(failed)?;
    let Ok(Record::RolledBack { ticket: released }) = serde_json::from_slice(&raw) else {
        return Err(failed(format!("{} is not a release", proof.display())));
    };
    match handover::load_settled(dir).map_err(failed)? {
        Some(Record::Resumed { ticket, .. }) if ticket == released => {}
        Some(Record::Fenced {
            ticket,
            took_over,
            took_documents,
            ..
        }) => {
            let resumed = SourceAction::Resume {
                release_current: ticket == released,
            };
            if source_step(SourcePhase::Fenced, resumed) != SourcePhase::Serving {
                return Err(failed("the release is for another handover"));
            }
            let resumed = Record::Resumed {
                ticket,
                took_over,
                took_documents,
            };
            handover::store(dir, &resumed).map_err(failed)?;
            crash_point("rollback-resumed");
        }
        _ => return Err(failed("this data directory is not fenced")),
    }
    println!("STANDBY_RESUMED position={}", released.position);
    Ok(())
}

#[cfg(test)]
mod interleaving_tests;

#[cfg(test)]
mod tests {
    use tower::ServiceExt;

    use super::*;

    #[test]
    fn a_checkpoint_is_refreshed_once_the_tail_outgrows_its_budget() {
        assert!(checkpoint_due(None, 0));
        assert!(!checkpoint_due(Some(5), 5 + CHECKPOINT_TAIL_EVENTS));
        assert!(checkpoint_due(Some(5), 6 + CHECKPOINT_TAIL_EVENTS));
        // A position behind the checkpoint never triggers one.
        assert!(!checkpoint_due(Some(5), 0));
    }

    /// A checkpoint taken while the read model trails the journal keeps the
    /// segments it has not projected, and a quiet source never makes another
    /// one due, so the new leader would replay them inside the pause (#4537).
    #[test]
    fn a_read_model_behind_the_journal_is_not_caught_up() {
        let engine = nanobpmn_engine_core::Engine::default();
        let store = Arc::new(nanobpmn_read_model::ReadStore::open(None).unwrap());
        let round = |lag_events, lag_documents| Round {
            position: 10,
            lag_events,
            lag_documents,
            documents: None,
            idle: true,
            engine: &engine,
            store: &store,
        };
        store.advance_exported(9).unwrap();
        assert!(!caught_up(&round(0, 0), 5), "one event is not projected");
        store.advance_exported(1).unwrap();
        assert!(caught_up(&round(0, 0), 0));
        assert!(caught_up(&round(2, 3), 5));
        assert!(!caught_up(&round(3, 3), 5), "events and documents add up");
        assert!(!caught_up(&round(u64::MAX, 1), 5));
    }

    fn args(s: &str) -> Vec<String> {
        s.split_whitespace().map(str::to_string).collect()
    }

    #[test]
    fn parses_the_handover_commands() {
        let go = "standby go-live --source http://a.example.com:9/ --data-dir /d \
                  --new-leader https://b.example.com/";
        let Ok(Some(Handover::GoLive(parsed))) = parse_handover(&args(go)) else {
            panic!("a go-live");
        };
        assert_eq!(parsed.source, "http://a.example.com:9");
        assert_eq!(parsed.new_leader, "https://b.example.com");
        assert_eq!((parsed.max_lag_events, parsed.serve), (1000, false));
        assert!(has_standby_peer(&args(go)));
        assert!(matches!(
            parse_handover(&args("standby rollback-release --data-dir d --proof p")),
            Ok(Some(Handover::Release { .. }))
        ));
        assert_eq!(parse_handover(&args("standby follow --source x")), Ok(None));
        assert_eq!(parse_handover(&args("serve")), Ok(None));
        for bad in [
            "standby go-live --source x --data-dir d",
            "standby go-live --source x --data-dir d --new-leader nowhere",
            "standby go-live --source x --data-dir d --new-leader http://b --proof p",
            "standby rollback-resume --data-dir d",
            "standby rollback-release --data-dir d --proof",
        ] {
            assert!(parse_handover(&args(bad)).is_err(), "{bad}");
        }
    }

    /// A drain request at event 90 that accepts a lag of 10.
    fn drain_request(documents: &str) -> DrainRequest {
        let json = format!(
            r#"{{"journal":"j","standby_id":"s","new_leader":"n","position":90,"max_lag_events":10,"comparison":"c","retention":{{"mode":"off"}}{documents}}}"#
        );
        serde_json::from_str(&json).unwrap()
    }

    /// #4548: the pause lasts until the standby applied what it lacks, and that
    /// is documents too.
    #[test]
    fn a_drain_counts_the_documents_the_standby_lacks() {
        let at = drain_request(r#","documents":5"#);
        assert!(at.check_lag(100, Some(5), 100).is_ok());
        assert!(at.check_lag(95, Some(10), 95).is_ok());
        for (events, documents) in [(101, 5), (90, 16), (96, 10)] {
            let (code, why) = at.check_lag(events, Some(documents), events).unwrap_err();
            assert_eq!(code, StatusCode::TOO_EARLY, "{events} {documents}");
            assert!(why.contains("the standby is"), "{why}");
        }
        assert!(at.check_lag(100, None, 100).is_ok());
        assert!(drain_request("").check_lag(100, Some(50), 100).is_ok());
    }

    /// #4537: the pause also lasts until the source's read model is caught up.
    #[test]
    fn a_drain_waits_for_the_read_model() {
        let at = drain_request("");
        assert!(at.check_lag(100, None, 90).is_ok());
        let (code, why) = at.check_lag(100, None, 89).unwrap_err();
        assert_eq!(code, StatusCode::TOO_EARLY);
        assert!(why.contains("read model is 11 events behind"), "{why}");
    }

    /// The handover messages of the release before #4548, frozen: an upgrade
    /// goes live from such a source to this release's standby.
    mod before_documents {
        use super::HandoverDigests;

        #[derive(serde::Serialize, serde::Deserialize)]
        pub struct Ticket {
            pub attempt: String,
            pub position: u64,
            pub standby_id: String,
        }

        #[derive(serde::Serialize)]
        pub struct Drained {
            pub ticket: Ticket,
            pub locks_at: u64,
        }

        #[derive(serde::Serialize, serde::Deserialize)]
        pub struct FenceRequest {
            pub ticket: Ticket,
            pub digests: Option<HandoverDigests>,
        }
    }

    /// #4548: both sides may run the earlier release, without documents.
    #[test]
    fn a_fence_request_crosses_releases() {
        let digests = HandoverDigests {
            engine: "e".into(),
            continuation: "c".into(),
            locks: "l".into(),
        };
        let old_ticket = || before_documents::Ticket {
            attempt: "a".into(),
            position: 7,
            standby_id: "s".into(),
        };
        // An older source's answer, and this standby's request to it.
        let drained = before_documents::Drained {
            ticket: old_ticket(),
            locks_at: 3,
        };
        let drained: Drained = parse(&serde_json::to_vec(&drained).unwrap()).unwrap();
        let at_fence = State {
            digests: digests.clone(),
            documents: None,
        };
        let request = FenceRequest::new(drained.ticket.clone(), Some(at_fence.clone()), Vec::new());
        let read: before_documents::FenceRequest =
            serde_json::from_slice(&serde_json::to_vec(&request).unwrap()).unwrap();
        assert_eq!(read.digests.as_ref(), Some(&digests));
        assert_eq!(read.ticket.attempt, "a");

        // An older standby's request to this source, which refuses it only
        // when there are documents to hand over.
        let request: FenceRequest = parse(&serde_json::to_vec(&read).unwrap()).unwrap();
        let standby = request.standby().unwrap();
        assert_eq!(at_fence.difference(&standby), None);
        let with_documents = State {
            documents: Some("d".into()),
            ..at_fence
        };
        assert!(with_documents.difference(&standby).is_some());

        // This release on both sides.
        let history = vec![CopyTableDigest {
            table: "process_instances".into(),
            rows: 1,
            digest: "ab".into(),
        }];
        let request = FenceRequest::new(
            drained.ticket.clone(),
            Some(with_documents.clone()),
            history,
        );
        let request: FenceRequest = parse(&serde_json::to_vec(&request).unwrap()).unwrap();
        assert_eq!(request.history.len(), 1);
        assert_eq!(with_documents.difference(&request.standby().unwrap()), None);
        let restarted = FenceRequest::new(drained.ticket, None, Vec::new());
        assert!(restarted.standby().is_none());
    }

    /// A `rollback-resume` between the first look at the record and the lock.
    #[test]
    fn a_lifted_fence_is_seen_under_the_lock() {
        let dir = std::env::temp_dir().join(format!("nanobpmn-fence-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let ticket = Ticket {
            attempt: "a".into(),
            position: 7,
            standby_id: "s".into(),
            documents: None,
        };
        let fenced = Record::Fenced {
            ticket: ticket.clone(),
            new_leader: "http://new.example.com".into(),
            took_over: false,
            took_documents: false,
        };
        handover::store(&dir, &fenced).unwrap();
        assert!(lock_fenced(&dir, LOCK_WAIT).unwrap().is_some());
        let resumed = Record::Resumed {
            ticket,
            took_over: false,
            took_documents: false,
        };
        handover::store(&dir, &resumed).unwrap();
        assert!(lock_fenced(&dir, LOCK_WAIT).unwrap().is_none());
        // The lock is free again for the ordinary start.
        assert!(basecopy_transfer::lock_data_dir_for_serving(&dir, || Ok(())).is_ok());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The image that a fenced source replaces may still hold the lock for some
    /// milliseconds after the exec: the new one waits, or the source stays down.
    #[test]
    fn a_fenced_restart_outwaits_the_old_images_lock() {
        let dir = std::env::temp_dir().join(format!("nanobpmn-relock-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let fenced = Record::Fenced {
            ticket: Ticket {
                attempt: "a".into(),
                position: 7,
                standby_id: "s".into(),
                documents: None,
            },
            new_leader: "http://new.example.com".into(),
            took_over: false,
            took_documents: false,
        };
        handover::store(&dir, &fenced).unwrap();
        let old = basecopy_transfer::lock_data_dir(&dir).unwrap();
        let holder = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(200));
            drop(old);
        });
        let locked = lock_fenced(&dir, Duration::from_secs(60)).map(|l| l.is_some());
        holder.join().unwrap();
        assert!(matches!(locked, Ok(true)), "{locked:?}");
        // One that stays in use is still refused.
        let _held = basecopy_transfer::lock_data_dir(&dir).unwrap();
        let refused = lock_fenced(&dir, Duration::from_millis(50)).map(|l| l.is_some());
        assert_eq!(refused.unwrap_err().kind(), io::ErrorKind::WouldBlock);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn a_fenced_node_names_the_new_leader() {
        let app = moved_app("https://new.example.com");
        for path in ["/v2/topology", "/v2/jobs/activation", "/"] {
            let req = axum::http::Request::get(path)
                .body(axum::body::Body::empty())
                .unwrap();
            let res = app.clone().oneshot(req).await.unwrap();
            assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(res.headers()[NEW_LEADER_HEADER], "https://new.example.com");
            assert!(res.headers().contains_key("retry-after"));
        }
    }
}
