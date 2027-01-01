//! Standby attach and base-copy streaming (ADR 0074 sections 1 and 3, issue
//! #4330).
//!
//! **Source.** A single node started with `NANOBPMN_STANDBY_SOURCE=1` opens
//! its internal cluster listener at `NANOBPMN_INTERNAL_ADDR` (a single node
//! has none otherwise) and serves only the standby routes there. It needs no
//! Raft. Every route is refused unless a cluster secret is configured, and
//! unless the standby presents it:
//!
//! - `POST /standby/v1/attach`: the standby's [`AttachInfo`] in, the
//!   source's out, after [`check_attach`] admits the pair (409 otherwise).
//! - `POST /standby/v1/base-copy`: makes sure the outbox
//!   (`NANOBPMN_STANDBY_OUTBOX`, outside the data directory) holds a
//!   verified base copy, taking one if not, and returns its manifest. A
//!   copy already in the outbox is reused while it can still be followed, so
//!   a standby that resumes pulls the same copy. One that would be past the
//!   hold budget is never handed out: the source waits for its exporter, then
//!   refuses (#4777).
//! - `GET /standby/v1/tail?after=&docs_after=`: the journal records and the
//!   `local` document store's changes (#4454) after the standby's position.
//! - `GET /standby/v1/document?seq=&offset=`: up to [`CHUNK_MAX`] bytes of the
//!   document stored by change `seq`.
//! - `GET /standby/v1/file?path=&offset=&len=`: up to `len` bytes (at most
//!   [`CHUNK_MAX`]) of a listed file from `offset`.
//!
//! **Standby.** `nanobpm-gateway-rest-server standby attach --source <url>
//! --data-dir <dir> [--rate-bytes-per-sec <n>]` is a process, not a server:
//! it answers no client writes, ticks no timers and runs no connectors. It
//! checks the handshake, pulls the base copy resumably
//! ([`basecopy_transfer`]), then recovers it once with the normal recovery
//! (snapshot format migration by replay included) and opens its read model
//! (read-model migrations included), while the source keeps serving. Run
//! again after an interruption, it resumes the pull. Before anything migrates
//! the copy, its read model must match the full history digest the source
//! recorded at the copy position (#4397); the readiness status
//! (`STANDBY_READINESS=`) names what a later cross-version history
//! comparison does not compare.

use std::io::{self, Read};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use nano_server_storage::basecopy::history_digest::{self, HistoryCoverage};
use nano_server_storage::basecopy::{self, Manifest};
use nano_server_storage::basecopy_transfer::{self, CopySource, DirSource, PullError, PullOptions};
use nano_server_storage::standby_attach::{
    AttachInfo, PROTOCOL_VERSION, SECRET_REJECTED, SECRET_REQUIRED, check_attach,
};
use nano_server_storage::standby_tail;

use crate::{document_tail, documents};

mod handover;
mod history_check;
mod retention;
mod source_state;
pub(crate) use handover::serve_if_fenced;

pub(crate) const SOURCE_ENV: &str = "NANOBPMN_STANDBY_SOURCE";
pub(crate) const OUTBOX_ENV: &str = "NANOBPMN_STANDBY_OUTBOX";
/// Test hook: the release this source reports (honoured only with
/// `NANOBPMN_DEBUG_BASE_COPY=1`), to exercise the release-window refusal.
const DEBUG_RELEASE_ENV: &str = "NANOBPMN_DEBUG_STANDBY_RELEASE";
/// Test hook, honoured like [`DEBUG_RELEASE_ENV`]: how long an attach waits
/// for the exporter, in milliseconds, instead of [`BUDGET_WAIT`].
const DEBUG_BUDGET_WAIT_ENV: &str = "NANOBPMN_DEBUG_STANDBY_BUDGET_WAIT_MS";
/// How long an attach waits for the exporter to bring a new base copy within
/// the hold budget before it is refused (#4777).
const BUDGET_WAIT: Duration = Duration::from_secs(60);

/// The most bytes one file request returns.
pub(crate) const CHUNK_MAX: u64 = 8 * 1024 * 1024;

pub(crate) const ATTACH_PATH: &str = "/standby/v1/attach";
pub(crate) const BASE_COPY_PATH: &str = "/standby/v1/base-copy";
pub(crate) const FILE_PATH: &str = "/standby/v1/file";
pub(crate) const TAIL_PATH: &str = "/standby/v1/tail";
pub(crate) const DOCUMENT_PATH: &str = "/standby/v1/document";
/// The most records one tail response carries.
pub(crate) const TAIL_MAX: u64 = 4096;

pub(crate) fn source_enabled() -> bool {
    matches!(
        std::env::var(SOURCE_ENV).ok().as_deref().map(str::trim),
        Some("1") | Some("true")
    )
}

/// Whether this process talks to a standby peer over the cluster transport:
/// it serves as a standby source, or it is `standby attach`. Either way the
/// cluster secret and copied durable data cross the link, so the TLS mode
/// decision counts it as having a peer (auto mTLS, never silent plaintext).
pub(crate) fn has_standby_peer(args: &[String]) -> bool {
    source_enabled() || handover::is_go_live(args) || matches!(parse_args(args), Ok(Some(_)))
}

/// This build and configuration, as exchanged at attach.
pub(crate) fn local_info() -> AttachInfo {
    let mut release = env!("CARGO_PKG_VERSION").to_string();
    if crate::base_copy_trigger::enabled()
        && let Ok(r) = std::env::var(DEBUG_RELEASE_ENV)
        && !r.trim().is_empty()
    {
        release = r.trim().to_string();
    }
    AttachInfo {
        protocol: PROTOCOL_VERSION,
        release,
        snapshot_format: nanobpmn_engine_core::SNAPSHOT_FORMAT_VERSION,
        model_capabilities: nanobpmn_engine_core::model_capability::MODEL_CAPABILITIES
            .iter()
            .map(|c| c.to_string())
            .collect(),
        partitions: u32::try_from(crate::partition_count_from_env()).unwrap_or(u32::MAX),
        durability: nano_server_storage::journal::durability_label_from_env().to_string(),
        lean_snapshots: nano_server_storage::varstore::lean_snapshot_enabled(),
        journal_compression: nano_server_storage::seglog::journal_compress_from_env(),
        segmented: crate::seglog::segmented_enabled(),
        secret_resolution: crate::secrets::resolution_enabled(
            std::env::var(crate::secrets::SECRET_RESOLUTION_ENABLED_ENV)
                .ok()
                .as_deref(),
        ),
    }
}

/// Where the source listens and keeps its outbox.
pub(crate) struct SourcePlan {
    pub(crate) addr: SocketAddr,
    pub(crate) outbox: PathBuf,
}

static OUTBOX: OnceLock<PathBuf> = OnceLock::new();

/// Gathers the standby-source inputs from the environment and plans the
/// source listener; a misconfiguration refuses to start (exit 2).
pub(crate) fn source_plan_or_exit(single_node: bool, journal: Option<&Path>) -> Option<SourcePlan> {
    let plan = crate::falcon::internal_addr_from_env()
        .and_then(|addr| plan_source(single_node, addr, journal));
    match plan {
        Ok(plan) => plan,
        Err(e) => refuse_boot(&e),
    }
}

/// Reports why the boot is refused and exits with code 2.
pub(crate) fn refuse_boot(reason: &str) -> ! {
    tracing::error!("{reason}");
    eprintln!("nanobpm: refusing to start: {reason}");
    std::process::exit(2);
}

/// Checks the source configuration at boot: `None` when this node is not a
/// standby source, an error (the boot refuses) when it is misconfigured.
pub(crate) fn plan_source(
    single_node: bool,
    internal_addr: Option<SocketAddr>,
    journal: Option<&Path>,
) -> Result<Option<SourcePlan>, String> {
    if !source_enabled() {
        return Ok(None);
    }
    if !single_node {
        return Err(format!(
            "{SOURCE_ENV}=1 is for a single node; a cluster member is not a standby source"
        ));
    }
    let Some(addr) = internal_addr else {
        return Err(format!(
            "{SOURCE_ENV}=1 needs NANOBPMN_INTERNAL_ADDR: the standby attaches on the internal \
             cluster listener, never on the public port"
        ));
    };
    let outbox = std::env::var_os(OUTBOX_ENV)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .ok_or_else(|| {
            format!("{SOURCE_ENV}=1 needs {OUTBOX_ENV}, a directory outside the data directory")
        })?;
    if let Some(journal) = journal {
        let data = basecopy::parent_dir(journal);
        let data = data.canonicalize().unwrap_or_else(|_| data.to_path_buf());
        let out = outbox.canonicalize().unwrap_or_else(|_| outbox.clone());
        if out.starts_with(&data) || data.starts_with(&out) {
            return Err(format!(
                "{OUTBOX_ENV}={} overlaps the data directory {}",
                outbox.display(),
                data.display()
            ));
        }
    }
    let _ = OUTBOX.set(outbox.clone());
    Ok(Some(SourcePlan { addr, outbox }))
}

/// The standby routes, each behind [`secret_gate`].
pub(crate) fn router() -> axum::Router {
    axum::Router::new()
        .route(ATTACH_PATH, axum::routing::post(attach))
        .route(BASE_COPY_PATH, axum::routing::post(base_copy))
        .route(FILE_PATH, axum::routing::get(file))
        .route(TAIL_PATH, axum::routing::get(tail))
        .route(DOCUMENT_PATH, axum::routing::get(document))
        .merge(handover::source_router())
        .merge(history_check::source_router())
}

/// [`serve_source`] at boot: a listener that cannot start refuses it (exit 2).
pub(crate) async fn serve_source_or_exit(
    plan: SourcePlan,
    tls: Option<Arc<nano_server_net::cluster_tls::rustls::ServerConfig>>,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tracing::info!(outbox = %plan.outbox.display(), "standby source outbox");
    match serve_source(plan.addr, router(), tls, shutdown).await {
        Ok(task) => task,
        Err(e) => refuse_boot(&e),
    }
}

/// Binds the source's internal listener and serves the standby routes, and only
/// them, until `shutdown`. An error refuses the boot.
async fn serve_source(
    addr: SocketAddr,
    routes: axum::Router,
    tls: Option<Arc<nano_server_net::cluster_tls::rustls::ServerConfig>>,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<tokio::task::JoinHandle<()>, String> {
    let cannot_bind =
        |e: io::Error| format!("cannot bind the standby source listener {addr} ({e})");
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(cannot_bind)?;
    let bound = listener.local_addr().unwrap_or(addr);
    handover::note_internal_addr(bound);
    let task = match tls {
        Some(tls) => {
            let listener = nano_server_net::cluster_tls::TlsListener::new(listener, tls)
                .map_err(|e| format!("standby source TLS listener: {e}"))?;
            tokio::spawn(serve(listener, routes, shutdown))
        }
        None => tokio::spawn(serve(crate::NoDelayListener(listener), routes, shutdown)),
    };
    println!("STANDBY_SOURCE_ADDR={bound}");
    let _ = io::Write::flush(&mut io::stdout());
    tracing::info!("standby source on the internal listener {bound}");
    Ok(task)
}

async fn serve<L>(listener: L, routes: axum::Router, shutdown: tokio::sync::watch::Receiver<bool>)
where
    L: axum::serve::Listener,
    L::Addr: std::fmt::Debug,
{
    let routes = routes.layer(axum::middleware::from_fn(crate::shutdown::layer));
    if let Err(e) = axum::serve(listener, routes)
        .with_graceful_shutdown(crate::shutdown::shutdown_wait(shutdown))
        .await
    {
        tracing::error!("standby source listener: {e}");
    }
}

/// Refuses unless a cluster secret is configured and presented.
fn secret_gate(headers: &HeaderMap) -> Result<(), (StatusCode, String)> {
    let Some(secrets) = nano_falcon_protocol::cluster_secrets() else {
        return Err((StatusCode::FORBIDDEN, format!("{SECRET_REQUIRED}\n")));
    };
    let presented = headers
        .get(nano_server_net::secret::CLUSTER_SECRET_HEADER)
        .map(|v| v.as_bytes())
        .unwrap_or_default();
    if presented.is_empty() || !secrets.accept(presented) {
        return Err((StatusCode::UNAUTHORIZED, format!("{SECRET_REJECTED}\n")));
    }
    Ok(())
}

async fn attach(headers: HeaderMap, body: axum::body::Bytes) -> Response {
    if let Err(r) = secret_gate(&headers) {
        return r.into_response();
    }
    let standby: AttachInfo = match serde_json::from_slice(&body) {
        Ok(i) => i,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                format!("standby attach: unreadable handshake: {e}\n"),
            )
                .into_response();
        }
    };
    let source = local_info();
    if let Err(refusal) = check_attach(&source, &standby) {
        tracing::warn!("{refusal}");
        return (StatusCode::CONFLICT, format!("{refusal}\n")).into_response();
    }
    tracing::info!(
        standby_release = %standby.release,
        "standby attached"
    );
    axum::Json(source).into_response()
}

/// The verified manifest of the outbox copy, once per process.
static VERIFIED: tokio::sync::Mutex<Option<Manifest>> = tokio::sync::Mutex::const_new(None);

async fn base_copy(headers: HeaderMap) -> Response {
    if let Err(r) = secret_gate(&headers) {
        return r.into_response();
    }
    match outbox_manifest().await {
        Ok(m) => ([(JOURNAL_ID_HEADER, journal_id())], axum::Json(m)).into_response(),
        Err((status, msg)) => (status, msg).into_response(),
    }
}

async fn outbox_manifest() -> Result<Manifest, (StatusCode, String)> {
    let Some(outbox) = OUTBOX.get().cloned() else {
        return Err((
            StatusCode::SERVICE_UNAVAILABLE,
            "this node is not a standby source\n".into(),
        ));
    };
    let mut verified = VERIFIED.lock().await;
    // A hold past its budget is released here, not only at the next compaction
    // or tail request, so its copy is not handed out again (#4777).
    check_hold();
    if let Some(m) = verified.as_ref() {
        // A copy whose hold was released can no longer be tailed: hand it out
        // again and every attach would end in 410 (#4455 review). Take a new
        // one instead. A copy still held is reused, so a resumed pull keeps
        // its manifest.
        if may_reuse_copy(hold_released_for_reuse()) && copy_followable(m) {
            return Ok(m.clone());
        }
        *verified = None;
    }
    let dir = outbox.clone();
    let reuse_existing = may_reuse_copy(hold_released_for_reuse());
    let existing = tokio::task::spawn_blocking(move || {
        if reuse_existing && dir.join(basecopy::MANIFEST_NAME).exists() {
            basecopy::verify_base_copy(&dir)
                .ok()
                .filter(copy_followable)
        } else {
            None
        }
    })
    .await
    .ok()
    .flatten();
    let manifest = match existing {
        Some(m) => m,
        None => {
            // Before anything is cleared or held: a refusal changes nothing.
            wait_for_exporter().await?;
            // A cut-off or stale outbox copy: take a new one. Only a
            // directory positively identified as a base copy is cleared,
            // and never one that overlaps a storage source of this node.
            // The copy's eligibility and its full source inventory are
            // checked first: a missing inventory or a refused copy never
            // gets as far as a deletion (#4330 review).
            outbox_clear_preflight(&outbox, crate::base_copy_trigger::cleanup_preflight())?;
            if outbox.exists()
                && let Err(e) = basecopy::remove_base_copy(&outbox)
            {
                return Err((
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("cannot clear {}: {e}\n", outbox.display()),
                ));
            }
            // Hold the journal BEFORE the copy pins its positions: the copy
            // releases the checkpoint permit before it streams files, and
            // compaction must not remove events after its base position in
            // that window (#4455 review). The read model's cursor now is at
            // or below every position the copy can pin.
            let previous = install_pre_copy_hold()?;
            match crate::base_copy_trigger::take(outbox).await {
                Ok(m) => m,
                Err(e) => {
                    restore_hold(previous);
                    return Err(e);
                }
            }
        }
    };
    // Hold the journal from the lowest position the standby will ask for:
    // its read model's cursor, or the base position (#4331). If compaction
    // released the pre-copy hold while the copy streamed, the records it
    // needs may be gone: refuse this copy and keep the release, so the next
    // attach takes a new one (#4455 review).
    if !finalize_copy_hold(copy_start(&manifest)) {
        return Err(outgrown_during_copy());
    }
    note_served(manifest.base_position).map_err(served_unrecorded)?;
    // The copy holds these changes: free them. A standby that follows an older
    // copy may have freed later ones meanwhile; this copy cannot be tailed then.
    if let (Some(tail), Some(seq)) = (documents::store().tail(), manifest.documents_seq)
        && !tail.acknowledge(seq)
    {
        return Err((
            StatusCode::SERVICE_UNAVAILABLE,
            "the document changes after the base copy are no longer held; \
             attach again to take a new one\n"
                .into(),
        ));
    }
    // The writes during the copy count too, and no compaction may have looked
    // since: never hand out a copy the first tail request refuses (#4777).
    check_hold();
    if hold_released_for_reuse() == Some(true) {
        return Err(outgrown_during_copy());
    }
    *verified = Some(manifest.clone());
    Ok(manifest)
}

/// The position a standby of the copy `m` asks from first.
fn copy_start(m: &Manifest) -> u64 {
    m.read_model_position.min(m.base_position)
}

/// Waits until the read model allows a base copy, and refuses after
/// [`BUDGET_WAIT`]. A copy starts at the read model's position, so an exporter
/// that is behind can make it too old for the hold budget from the start
/// (#4777), or older than the snapshot it must hold (#5070).
async fn wait_for_exporter() -> Result<(), (StatusCode, String)> {
    let (source, shard) = crate::base_copy_trigger::registered()?;
    let budget = standby_tail::hold_budget_from_env();
    let documents = documents::store().local_dir().is_some();
    wait_until_copyable(&source.shared, &shard, documents, budget, budget_wait()).await
}

/// The position `shard` has projected, without waiting for its connection: a
/// long operation may hold that for longer than any limit of the caller, so
/// this reads the last commit through a connection of its own.
pub(crate) fn read_model_position(
    shard: &nanobpmn_read_model::ReadStore,
) -> Result<u64, (StatusCode, String)> {
    let db = shard.path().ok_or_else(|| {
        (
            StatusCode::CONFLICT,
            "base copy refused: the read model is in memory\n".to_string(),
        )
    })?;
    basecopy::exported_position(db).map_err(|e| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            format!("cannot read the position of the source's read model: {e}\n"),
        )
    })
}

/// `documents`: the copy brings a `local` document store, so it must reach the
/// journal's head and not only the newest snapshot.
async fn wait_until_copyable(
    shared: &Arc<nano_server_storage::seglog::SegShared>,
    shard: &Arc<nanobpmn_read_model::ReadStore>,
    documents: bool,
    budget: u64,
    limit: Duration,
) -> Result<(), (StatusCode, String)> {
    let started = Instant::now();
    let mut reported = false;
    // Fixed at the start, so that later writes cannot keep a healthy exporter
    // short of it. The copy waits for what a snapshot since then adds.
    let mut target = None;
    loop {
        let (log, store) = (Arc::clone(shared), Arc::clone(shard));
        // Off the runtime: it reads files. Documents do not count: a new copy
        // brings them all.
        let (head, exported, covered, decision) = tokio::task::spawn_blocking(move || {
            let covered = match target {
                Some(covered) => covered,
                None => {
                    let head = log.total_events.load(Ordering::Acquire);
                    crate::base_copy_trigger::must_cover(
                        &log.dir,
                        if documents { head } else { 0 },
                    )?
                }
            };
            let exported = read_model_position(&store)?;
            let head = log.total_events.load(Ordering::Acquire);
            let decision = standby_tail::decide_hold_now(&log, exported, 0, budget);
            Ok((head, exported, covered, decision))
        })
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, format!("{e}\n")))??;
        target = Some(covered);
        let behind = head.saturating_sub(exported);
        let (held_bytes, past) = match decision {
            standby_tail::HoldDecision::Release { held_bytes } => (held_bytes, true),
            standby_tail::HoldDecision::Hold { held_bytes, .. } => (held_bytes, false),
        };
        if !past && exported >= covered {
            return Ok(());
        }
        if started.elapsed() >= limit {
            let why = if past {
                past_budget(behind, held_bytes, budget, limit)
            } else {
                crate::base_copy_trigger::uncovered(head, exported, covered, limit)
            };
            tracing::warn!("{why}");
            return Err((StatusCode::SERVICE_UNAVAILABLE, format!("{why}\n")));
        }
        if !reported {
            tracing::info!(
                behind,
                held_bytes,
                budget,
                "standby attach: waiting for the read model before the base copy"
            );
            reported = true;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn budget_wait() -> Duration {
    std::env::var(DEBUG_BUDGET_WAIT_ENV)
        .ok()
        .filter(|_| crate::base_copy_trigger::enabled())
        .and_then(|v| v.trim().parse().ok())
        .map_or(BUDGET_WAIT, Duration::from_millis)
}

/// Why no base copy was taken, and what to do: the read model is `behind`
/// events after `waited`, or it is not and the active segment is too large.
fn past_budget(behind: u64, held_bytes: u64, budget: u64, waited: Duration) -> String {
    let (cause, action) = if behind > 0 {
        (
            format!("the source's read model is still {behind} events behind its journal"),
            crate::base_copy_trigger::CATCH_UP.to_string(),
        )
    } else {
        (
            "the source's current journal segment is too large".to_string(),
            format!(
                "Attach again after the source's next snapshot, or restart the source with a \
                 larger {}",
                standby_tail::HOLD_BUDGET_ENV
            ),
        )
    };
    format!(
        "standby attach refused: after a wait of {} s, {cause}. A base copy taken now would start \
         {held_bytes} bytes behind, past the hold budget of {budget} bytes ({}), so the standby \
         could not follow it. No copy was taken, and the source serves on. {action}",
        waited.as_secs(),
        standby_tail::HOLD_BUDGET_ENV
    )
}

/// The refusal of a copy that fell past the hold budget while it was taken.
fn outgrown_during_copy() -> (StatusCode, String) {
    let env = standby_tail::HOLD_BUDGET_ENV;
    (
        StatusCode::SERVICE_UNAVAILABLE,
        format!(
            "standby attach refused: while the base copy was taken, the journal and documents \
             after it grew past the hold budget of {} bytes ({env}), so the standby could not follow the copy. The \
             source serves on. Attach again at a quieter time to take a new copy. If this happens \
             again, restart the source with a larger {env}\n",
            standby_tail::hold_budget_from_env()
        ),
    )
}

/// Whether everything after the copy `m` is still held. Once a standby followed
/// past its start, compaction may have removed what a new one needs (#4777).
fn copy_followable(m: &Manifest) -> bool {
    let hold = *HOLD.lock().unwrap_or_else(|e| e.into_inner());
    holds_from(hold, copy_start(m)) && documents_followable(m)
}

fn holds_from(hold: Option<Hold>, start: u64) -> bool {
    hold.is_some_and(|h| !h.released && h.acked <= start)
}

/// Whether every document change since the copy `m` can still be sent
/// (#4454): a standby that already followed it had them freed.
fn documents_followable(m: &Manifest) -> bool {
    match (documents::store().tail(), m.documents_seq) {
        (None, None) => true,
        (Some(tail), Some(seq)) => tail.covers(seq),
        _ => false,
    }
}

/// Whether an outbox copy may be handed out again: only under a live hold
/// this process installed (#4455 review). With no hold, or one restored at
/// boot (a restarted source, #4543), the on-disk copy is regenerated: its prefix may since have been
/// reprojected (a WAL rewind after power loss replays with new times).
fn may_reuse_copy(hold_released: Option<bool>) -> bool {
    hold_released == Some(false)
}

/// The response header naming this source process's journal identity
/// ([`journal_id`]): `standby attach` records it, and every tail request
/// must present it (#4455 review).
pub(crate) const JOURNAL_ID_HEADER: &str = "x-nano-standby-journal";

/// The identity of the journal this source serves. It is kept in the data
/// directory ([`source_state`], #4543), so a source restarted on the same
/// directory keeps serving its standby, while one restarted elsewhere at
/// the same URL refuses it. Without a registered journal (no data
/// directory) it is random per process.
fn journal_id() -> &'static str {
    JOURNAL_ID.get_or_init(|| uuid::Uuid::new_v4().simple().to_string())
}

static JOURNAL_ID: OnceLock<String> = OnceLock::new();

/// Where the durable source state lives, once the journal is registered.
static STATE_DIR: OnceLock<PathBuf> = OnceLock::new();

/// The generation of a hold restored at boot: its copy was taken by an
/// earlier process, so it is tailed but never handed out again (the copy's
/// prefix may have been reprojected since, #4455 review).
static RESTORED_GENERATION: std::sync::Mutex<Option<u64>> = std::sync::Mutex::new(None);

/// Loads the journal identity and the hold from `dir` and installs the
/// hold again (#4543). Runs at boot, when the journal is registered and
/// before the first compaction asks for [`compaction_floor`].
pub(crate) fn restore_source_state(dir: &Path) {
    let state = match source_state::load(dir) {
        Ok(Some(state)) => state,
        Ok(None) => source_state::SourceState::fresh(),
        Err(e) => {
            tracing::warn!(
                "unreadable standby source state in {}: {e}; a new journal identity \
                 is used and any standby must take a new base copy",
                dir.display()
            );
            source_state::SourceState::fresh()
        }
    };
    let local = local_info();
    let previous = state.journal.clone();
    let state = state.kept_at_boot(&local);
    if state.journal != previous {
        tracing::warn!(
            "the standby source restarted with another release or configuration; a new \
             journal identity is used and any standby must take a new base copy"
        );
    }
    let source_state::SourceState {
        journal,
        served,
        hold: restored,
        ..
    } = state;
    if JOURNAL_ID.set(journal).is_err() || STATE_DIR.set(dir.to_path_buf()).is_err() {
        tracing::warn!("the standby source state was already loaded");
        return;
    }
    let mut hold = HOLD.lock().unwrap_or_else(|e| e.into_inner());
    SERVED.store(served, Ordering::Release);
    *hold = restored.map(|h| {
        let generation = next_hold_generation();
        *RESTORED_GENERATION
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(generation);
        Hold {
            acked: h.acked,
            released: h.released,
            generation,
        }
    });
    if let Some(h) = *hold {
        tracing::info!(
            acked = h.acked,
            released = h.released,
            "restored the standby segment hold"
        );
    }
    persist(&hold);
}

/// [`source_state::check_continuity`] at boot; the boot is refused when a lost
/// position cannot be recorded (exit 2).
pub(crate) fn check_continuity_or_exit(dir: &Path, journal_head: u64, projected: u64) {
    if let Err(e) = source_state::check_continuity(dir, journal_head, projected) {
        refuse_boot(&format!(
            "the standby source state in {} cannot be replaced: {e}",
            dir.display()
        ));
    }
}

/// The highest position served to any standby of this journal, as recorded
/// on disk. Written only under the [`HOLD`] lock. It belongs to the journal,
/// not to a hold: a standby attached earlier may still tail under a newer
/// attach's hold.
static SERVED: AtomicU64 = AtomicU64::new(0);

/// Durably records that a standby is about to hold everything up to
/// `position`. On an error nothing may be sent: a restart could not tell
/// that the standby is ahead of what survived.
fn note_served(position: u64) -> io::Result<()> {
    let hold = HOLD.lock().unwrap_or_else(|e| e.into_inner());
    if position > SERVED.load(Ordering::Acquire) {
        store_state(&hold, position)?;
        SERVED.store(position, Ordering::Release);
    }
    Ok(())
}

fn served_unrecorded(e: io::Error) -> (StatusCode, String) {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        format!("cannot record the position served to the standby: {e}\n"),
    )
}

/// Writes the hold to the data directory after a change. Called under the
/// [`HOLD`] lock, so writes land in the order of the changes. A failed write
/// leaves an older hold, which is safe (see [`source_state`]).
fn persist(hold: &Option<Hold>) {
    if let Err(e) = store_state(hold, SERVED.load(Ordering::Acquire)) {
        tracing::warn!("cannot persist the standby segment hold: {e}");
    }
}

fn store_state(hold: &Option<Hold>, served: u64) -> io::Result<()> {
    let Some(dir) = STATE_DIR.get() else {
        return Ok(());
    };
    let state = source_state::SourceState {
        journal: journal_id().to_string(),
        served,
        hold: hold.map(|h| source_state::DurableHold {
            acked: h.acked,
            released: h.released,
        }),
        attach: Some(local_info()),
    };
    source_state::store(dir, &state)
}

/// Whether the current hold was released, for deciding whether an outbox
/// copy may be handed out again: a hold restored at boot counts as released.
fn hold_released_for_reuse() -> Option<bool> {
    let hold = *HOLD.lock().unwrap_or_else(|e| e.into_inner());
    let restored = *RESTORED_GENERATION
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    released_for_reuse(hold, restored)
}

fn released_for_reuse(hold: Option<Hold>, restored: Option<u64>) -> Option<bool> {
    hold.map(|h| h.released || restored == Some(h.generation))
}

/// Refuses a tail request from a standby attached to another journal.
fn check_journal(presented: Option<&str>) -> Result<(), String> {
    match presented {
        Some(id) if id == journal_id() => Ok(()),
        Some(_) => Err("the standby was attached to a different source journal".into()),
        None => Err("the standby presented no source journal identity".into()),
    }
}

// ---------------------------------------------------------------- tail (#4331)

/// The source's segment hold for its standby (ADR 0074 section 3): the
/// position the standby last acknowledged, and whether the hold was
/// released past its budget (the standby must then take a new base copy).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Hold {
    acked: u64,
    released: bool,
    /// Which installed hold this is: a tail read started under one hold
    /// releases only that one, never a newer attach's (#4455 review).
    generation: u64,
}

static HOLD: std::sync::Mutex<Option<Hold>> = std::sync::Mutex::new(None);

/// The source of hold generations (see [`Hold::generation`]).
static HOLD_GENERATION: AtomicU64 = AtomicU64::new(0);

fn next_hold_generation() -> u64 {
    HOLD_GENERATION.fetch_add(1, Ordering::Relaxed)
}

/// Sets the hold for a finished base copy, atomically with checking that
/// the hold in place (the pre-copy hold, or a reused copy's) was not released
/// meanwhile. Returns `false`, leaving the release in place, when it was.
fn finalize_copy_hold(acked: u64) -> bool {
    let mut hold = HOLD.lock().unwrap_or_else(|e| e.into_inner());
    let done = finalize_hold(&mut hold, acked, next_hold_generation);
    persist(&hold);
    done
}

/// Keeps the generation of the hold in place (the copy's own pre-copy hold);
/// a copy finalized with no hold in place gets a fresh one from `fresh`.
fn finalize_hold(hold: &mut Option<Hold>, acked: u64, fresh: impl FnOnce() -> u64) -> bool {
    if hold.is_some_and(|h| h.released) {
        return false;
    }
    let generation = hold.map_or_else(fresh, |h| h.generation);
    *hold = Some(Hold {
        acked,
        released: false,
        generation,
    });
    true
}

/// Releases the hold of `generation`: its copy can no longer be tailed, so
/// the next attach takes a new one instead of reusing it (#4455 review). A
/// hold installed since (a newer attach) is left alone.
fn release_hold(generation: u64) {
    let mut hold = HOLD.lock().unwrap_or_else(|e| e.into_inner());
    release_matching(&mut hold, generation);
    persist(&hold);
}

fn release_matching(hold: &mut Option<Hold>, generation: u64) {
    if let Some(h) = hold.as_mut()
        && h.generation == generation
    {
        h.released = true;
        end_documents();
    }
}

/// Frees the document changes held for the standby, with its hold.
fn end_documents() {
    if let Some(tail) = documents::store().tail() {
        tail.end();
    }
}

/// Ends the recording of document changes unless a hold is in place.
pub(crate) fn end_unheld_documents() {
    let hold = HOLD.lock().unwrap_or_else(|e| e.into_inner());
    if hold.is_none_or(|h| h.released) {
        end_documents();
    }
}

/// The document bytes held for the standby; they share the segment budget.
fn document_bytes() -> u64 {
    documents::store().tail().map_or(0, |t| t.held_bytes())
}

/// Applies the hold's budget after a document change (#4454): uploads alone
/// may pass it, long before the next compaction asks.
pub(crate) fn check_hold() {
    if let Ok((source, _)) = crate::base_copy_trigger::registered() {
        compaction_floor(&source.shared);
    }
}

/// Installs a hold at the source read model's cursor ahead of a new base
/// copy, returning the hold it replaced (#4455 review). Without a
/// registered source there is nothing to compact, so nothing is held.
fn install_pre_copy_hold() -> Result<Option<Hold>, (StatusCode, String)> {
    let acked = match crate::base_copy_trigger::registered() {
        Ok((_, shard)) => Some(read_model_position(&shard)?),
        Err(_) => None,
    };
    let mut hold = HOLD.lock().unwrap_or_else(|e| e.into_inner());
    let previous = *hold;
    if let Some(acked) = acked {
        *hold = Some(Hold {
            acked,
            released: false,
            generation: next_hold_generation(),
        });
        persist(&hold);
    }
    Ok(previous)
}

/// Puts back the hold [`install_pre_copy_hold`] replaced, after a failed copy.
fn restore_hold(previous: Option<Hold>) {
    {
        let mut hold = HOLD.lock().unwrap_or_else(|e| e.into_inner());
        *hold = previous;
        persist(&hold);
    }
    end_unheld_documents();
}

/// The highest position compaction may cover for the standby's sake
/// (`u64::MAX` when no standby is held). Past the byte budget the hold is
/// released here, so the source's disk stays bounded and it never waits on
/// a standby.
pub(crate) fn compaction_floor(shared: &nano_server_storage::seglog::SegShared) -> u64 {
    let mut hold = HOLD.lock().unwrap_or_else(|e| e.into_inner());
    match hold.as_mut() {
        Some(h) if !h.released => match standby_tail::decide_hold_now(
            shared,
            h.acked,
            document_bytes(),
            standby_tail::hold_budget_from_env(),
        ) {
            standby_tail::HoldDecision::Hold { floor, .. } => floor,
            standby_tail::HoldDecision::Release { held_bytes } => {
                tracing::warn!(
                    acked = h.acked,
                    held_bytes,
                    "standby fell behind the segment-hold budget; hold released, \
                     it must take a new base copy"
                );
                h.released = true;
                end_documents();
                persist(&hold);
                u64::MAX
            }
        },
        _ => u64::MAX,
    }
}

#[derive(serde::Deserialize)]
pub(crate) struct TailQuery {
    after: u64,
    #[serde(default)]
    max: Option<u64>,
    /// The last document change the standby holds durably (#4454).
    #[serde(default)]
    docs_after: Option<u64>,
    /// The source journal identity recorded at attach ([`JOURNAL_ID_HEADER`]).
    #[serde(default)]
    journal: Option<String>,
}

fn recopy_reply(why: impl std::fmt::Display) -> (StatusCode, String) {
    (
        StatusCode::GONE,
        format!("{}: {why}\n", standby_tail::RECOPY_REQUIRED),
    )
}

fn recopy(why: impl std::fmt::Display) -> Response {
    recopy_reply(why).into_response()
}

/// `GET /standby/v1/tail?after=&max=`: the journal records after `after`
/// (the standby's own durable position, which acknowledges everything up to
/// it), in whole export batches with the source's projection time, up to
/// what the source's read model has projected. 410 when the standby must
/// take a new base copy.
async fn tail(
    headers: HeaderMap,
    axum::extract::Query(q): axum::extract::Query<TailQuery>,
) -> Response {
    if let Err(r) = secret_gate(&headers) {
        return r.into_response();
    }
    // Before anything is read or the hold moves: a standby of another
    // journal must never be handed this one's records (#4455 review).
    if let Err(why) = check_journal(q.journal.as_deref()) {
        return recopy(why);
    }
    let (source, shard) = match crate::base_copy_trigger::registered() {
        Ok(r) => r,
        Err((status, msg)) => return (status, msg).into_response(),
    };
    let shared = Arc::clone(&source.shared);
    let max = q.max.unwrap_or(TAIL_MAX).clamp(1, TAIL_MAX);
    let after = q.after;
    let docs_after = q.docs_after;
    let (decision, generation) = {
        let mut hold = HOLD.lock().unwrap_or_else(|e| e.into_inner());
        match hold.as_mut() {
            None => {
                return recopy("no base copy was taken from this source since it started");
            }
            Some(h) if h.released => return recopy("the segment hold was released"),
            Some(h) => {
                // A standby past everything this journal served followed
                // records it no longer has: they cannot come back the same.
                let served = SERVED.load(Ordering::Acquire);
                if after > served {
                    return recopy(format!(
                        "the standby is at position {after}, past this journal's last served \
                         position {served}"
                    ));
                }
                match (documents::store().tail(), docs_after) {
                    (None, None) => {}
                    (Some(tail), Some(seq)) if tail.acknowledge(seq) => {}
                    _ => {
                        // Not a release: a newer attach's hold may be fine.
                        return recopy("the source no longer has the standby's document position");
                    }
                }
                let moved = h.acked != after;
                h.acked = after;
                let d = standby_tail::decide_hold_now(
                    &shared,
                    after,
                    document_bytes(),
                    standby_tail::hold_budget_from_env(),
                );
                if let standby_tail::HoldDecision::Release { held_bytes } = d {
                    h.released = true;
                    end_documents();
                    persist(&hold);
                    tracing::warn!(after, held_bytes, "standby past the segment-hold budget");
                    return recopy(format!("{held_bytes} bytes behind, past the hold budget"));
                }
                let generation = h.generation;
                if moved {
                    persist(&hold);
                }
                (d, generation)
            }
        }
    };
    let lag_bytes = match decision {
        standby_tail::HoldDecision::Hold { held_bytes, .. }
        | standby_tail::HoldDecision::Release { held_bytes } => held_bytes,
    };
    let read = tokio::task::spawn_blocking(
        move || -> Result<standby_tail::TailBatch, (StatusCode, String)> {
            let head = shared.total_events.load(Ordering::Acquire);
            let internal =
                |e: &dyn std::fmt::Display| (StatusCode::INTERNAL_SERVER_ERROR, format!("{e}\n"));
            // The coverage check, the cursor and the batch clocks come from
            // one snapshot, so a concurrent export cannot prune between them
            // (#4455 review).
            let Some(snap) = shard
                .export_clock_tail(after, usize::try_from(max).unwrap_or(usize::MAX))
                .map_err(|e| internal(&e))?
            else {
                // Pruned clock coverage cannot come back: release the hold so
                // the next attach regenerates the copy instead of handing out
                // this one again (#4455 review).
                release_hold(generation);
                return Err(recopy_reply(format!(
                    "the projection times no longer cover position {after}"
                )));
            };
            // Only what the source has projected (its time is then known), at
            // most `max` records, but always one whole batch even if larger.
            let ready = snap.exported.min(head);
            let upto = ready.min(after.saturating_add(max));
            let mut batches: Vec<(u64, u64)> = Vec::new();
            for (end, now) in snap.batches {
                if end <= upto || (batches.is_empty() && end <= ready) {
                    batches.push((end, now));
                } else {
                    break;
                }
            }
            // The document changes are read after the events were chosen: a
            // document an event may refer to was recorded before the event
            // (#4454).
            let mut documents = None;
            if let (Some(tail), Some(seq)) = (documents::store().tail(), docs_after) {
                let Some((head, mut changes)) =
                    tail.changes_after(seq, standby_tail::DOCUMENTS_MAX + 1)
                else {
                    return Err(recopy_reply(
                        "the source no longer has the standby's document position",
                    ));
                };
                let ends: Vec<u64> = batches.iter().map(|(e, _)| *e).collect();
                let at: Vec<u64> = changes.iter().map(|c| c.at).collect();
                let (keep_batches, keep_changes) =
                    standby_tail::select_documents(after, &ends, &at, standby_tail::DOCUMENTS_MAX);
                batches.truncate(keep_batches);
                changes.truncate(keep_changes);
                documents = Some(standby_tail::DocumentBatch { head, changes });
            }
            let end = batches.last().map_or(after, |(e, _)| *e);
            let records =
                standby_tail::read_tail_records(&shared, after, end, standby_tail::SEAL_WAIT)
                    .map_err(|e| match e.kind() {
                        // Compacted (e.g. after a source restart): it cannot
                        // come back (#4455 review).
                        io::ErrorKind::NotFound => {
                            release_hold(generation);
                            recopy_reply(e)
                        }
                        // A seal outlasted the wait: nothing is lost, so the
                        // hold stays and the standby may ask again (#4489).
                        io::ErrorKind::Interrupted => {
                            (StatusCode::SERVICE_UNAVAILABLE, format!("{e}\n"))
                        }
                        _ => internal(&e),
                    })?;
            // Before the records leave: see [`note_served`].
            note_served(end).map_err(served_unrecorded)?;
            Ok(standby_tail::TailBatch {
                head,
                lag_bytes,
                batches,
                records: standby_tail::encode_tail(&records).map_err(|e| internal(&e))?,
                documents,
            })
        },
    )
    .await;
    match read {
        Ok(Ok(batch)) => axum::Json(batch).into_response(),
        Ok(Err(r)) => r.into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, format!("{e}\n")).into_response(),
    }
}

#[derive(serde::Deserialize)]
pub(crate) struct DocumentQuery {
    seq: u64,
    offset: u64,
    #[serde(default)]
    journal: Option<String>,
}

/// `GET /standby/v1/document?seq=&offset=`: up to [`CHUNK_MAX`] bytes of the
/// document stored by change `seq` (#4454). It does not acknowledge
/// anything. 410 when the change is no longer held.
async fn document(
    headers: HeaderMap,
    axum::extract::Query(q): axum::extract::Query<DocumentQuery>,
) -> Response {
    if let Err(r) = secret_gate(&headers) {
        return r.into_response();
    }
    if let Err(why) = check_journal(q.journal.as_deref()) {
        return recopy(why);
    }
    let read = tokio::task::spawn_blocking(move || -> io::Result<Vec<u8>> {
        let tail = documents::store().tail().ok_or(io::ErrorKind::NotFound)?;
        let mut f = tail.open_content(q.seq)?;
        io::Seek::seek(&mut f, io::SeekFrom::Start(q.offset))?;
        let mut buf = Vec::new();
        f.take(CHUNK_MAX).read_to_end(&mut buf)?;
        Ok(buf)
    })
    .await;
    match read {
        Ok(Ok(bytes)) => bytes.into_response(),
        Ok(Err(e)) if e.kind() == io::ErrorKind::NotFound => {
            recopy(format!("document change {} is no longer held", q.seq))
        }
        Ok(Err(e)) => (StatusCode::INTERNAL_SERVER_ERROR, format!("{e}\n")).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, format!("{e}\n")).into_response(),
    }
}

/// Whether the outbox may be cleared, given the copy's preflight (its
/// eligibility and source inventory): a failed preflight refuses before
/// any deletion, as does an overlap or a foreign directory.
pub(crate) fn outbox_clear_preflight(
    outbox: &Path,
    preflight: Result<Vec<PathBuf>, (StatusCode, String)>,
) -> Result<(), (StatusCode, String)> {
    let sources = preflight?;
    outbox_disjoint(outbox, &sources).map_err(|msg| (StatusCode::CONFLICT, msg))?;
    outbox_clearable(outbox).map_err(|msg| (StatusCode::INTERNAL_SERVER_ERROR, msg))
}

/// Refuses an outbox that overlaps (either way) any storage path the copy
/// reads: clearing it would delete live data such as an external history
/// archive configured inside the outbox (#4330 review).
pub(crate) fn outbox_disjoint(outbox: &Path, sources: &[PathBuf]) -> Result<(), String> {
    // Canonical when the path exists, else absolute: a relative live root
    // (e.g. the default `nanobpm-workspace`) still compares correctly.
    let resolve = |p: &Path| {
        p.canonicalize()
            .or_else(|_| std::path::absolute(p))
            .unwrap_or_else(|_| p.to_path_buf())
    };
    let out = resolve(outbox);
    for source in sources {
        let src = resolve(source);
        if src.starts_with(&out) || out.starts_with(&src) {
            return Err(format!(
                "{OUTBOX_ENV}={} overlaps the storage path {}; refusing to clear it\n",
                outbox.display(),
                source.display()
            ));
        }
    }
    Ok(())
}

/// Whether `outbox` may be deleted to take a new copy: absent, empty, or
/// holding a base copy (its manifest or in-progress marker). Anything else
/// is refused, so a misconfigured outbox never deletes foreign data.
pub(crate) fn outbox_clearable(outbox: &Path) -> Result<(), String> {
    let mut entries = match std::fs::read_dir(outbox) {
        Ok(e) => e,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(format!("cannot read {}: {e}\n", outbox.display())),
    };
    if entries.next().is_none() {
        return Ok(());
    }
    if !outbox.join(basecopy::MANIFEST_NAME).is_file()
        && !outbox.join(basecopy::IN_PROGRESS_NAME).is_file()
    {
        return Err(format!(
            "{} is not empty and holds no base copy; refusing to clear it\n",
            outbox.display()
        ));
    }
    outbox_holds_only_copy_output(outbox)
}

/// Refuses unless every entry in `outbox` is one a base copy writes: a
/// regular file the data-directory inventory ([`basecopy::classify`])
/// knows, or the `external/` tree of real directories and files. A base
/// copy never writes a symlink or any other name, so anything else (a live
/// workspace, extensions, logs, an imported checkout, or a symlink to a
/// live root) is foreign data and the outbox is not cleared. This closes
/// the class by allow-list rather than by naming every live root
/// (#4330 review).
fn outbox_holds_only_copy_output(outbox: &Path) -> Result<(), String> {
    let foreign = |path: &Path, why: &str| {
        format!(
            "{} holds {} ({why}), which no base copy writes; refusing to clear it\n",
            outbox.display(),
            path.display()
        )
    };
    let read = |dir: &Path| {
        std::fs::read_dir(dir).map_err(|e| format!("cannot read {}: {e}\n", dir.display()))
    };
    for entry in read(outbox)? {
        let entry = entry.map_err(|e| format!("cannot read {}: {e}\n", outbox.display()))?;
        let path = entry.path();
        let kind = std::fs::symlink_metadata(&path)
            .map_err(|e| format!("cannot stat {}: {e}\n", path.display()))?
            .file_type();
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if kind.is_symlink() {
            return Err(foreign(&path, "a symlink"));
        }
        if name == "external" && kind.is_dir() {
            // Only the labelled trees a copy writes may sit under
            // `external/`; any other name there (an extensions root, an
            // imported checkout) is live data, not copy output.
            let mut dirs = Vec::new();
            for sub in read(&path)? {
                let sub = sub.map_err(|e| format!("cannot read {}: {e}\n", path.display()))?;
                let p = sub.path();
                let t = std::fs::symlink_metadata(&p)
                    .map_err(|e| format!("cannot stat {}: {e}\n", p.display()))?
                    .file_type();
                if !t.is_dir()
                    || ![basecopy::HISTORY_ARCHIVE_LABEL, basecopy::DOCUMENTS_LABEL]
                        .iter()
                        .any(|l| sub.file_name() == *l)
                {
                    return Err(foreign(&p, "not an external tree a base copy writes"));
                }
                dirs.push(p);
            }
            while let Some(dir) = dirs.pop() {
                for sub in read(&dir)? {
                    let sub = sub.map_err(|e| format!("cannot read {}: {e}\n", dir.display()))?;
                    let p = sub.path();
                    let t = std::fs::symlink_metadata(&p)
                        .map_err(|e| format!("cannot stat {}: {e}\n", p.display()))?
                        .file_type();
                    // A history archive never holds a VCS checkout.
                    if sub.file_name() == ".git" {
                        return Err(foreign(&p, "a checkout"));
                    }
                    if t.is_dir() {
                        dirs.push(p);
                    } else if !t.is_file() {
                        return Err(foreign(&p, "not a regular file"));
                    }
                }
            }
            continue;
        }
        if !kind.is_file() || basecopy::classify(&name).is_none() {
            return Err(foreign(&path, "not a base-copy file"));
        }
    }
    Ok(())
}

#[derive(serde::Deserialize)]
pub(crate) struct FileQuery {
    path: String,
    #[serde(default)]
    offset: u64,
    #[serde(default)]
    len: Option<u64>,
}

async fn file(
    headers: HeaderMap,
    axum::extract::Query(q): axum::extract::Query<FileQuery>,
) -> Response {
    if let Err(r) = secret_gate(&headers) {
        return r.into_response();
    }
    offered_file(q).await
}

/// The answer to an authorized [`file`] request. It waits while a base copy is
/// written or checked for another attach.
async fn offered_file(q: FileQuery) -> Response {
    let (Some(outbox), Some(manifest)) = (OUTBOX.get().cloned(), VERIFIED.lock().await.clone())
    else {
        return (
            StatusCode::CONFLICT,
            format!("no base copy is offered yet: POST {BASE_COPY_PATH} first\n"),
        )
            .into_response();
    };
    let want = q.len.unwrap_or(CHUNK_MAX).min(CHUNK_MAX);
    let read = tokio::task::spawn_blocking(move || -> io::Result<Vec<u8>> {
        let (f, left) = DirSource::new(outbox).open(&manifest, &q.path, q.offset)?;
        let mut buf = Vec::new();
        f.take(left.min(want)).read_to_end(&mut buf)?;
        Ok(buf)
    })
    .await;
    match read {
        Ok(Ok(bytes)) => bytes.into_response(),
        Ok(Err(e)) if e.kind() == io::ErrorKind::NotFound => {
            (StatusCode::NOT_FOUND, format!("{e}\n")).into_response()
        }
        Ok(Err(e)) => (StatusCode::BAD_REQUEST, format!("{e}\n")).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, format!("{e}\n")).into_response(),
    }
}

// ---------------------------------------------------------------- standby

const USAGE: &str = "usage: standby attach --source <source internal listener URL> \
--data-dir <empty directory> [--rate-bytes-per-sec <n>]\n\n\
Attaches this release as a standby of a running single node started with \
NANOBPMN_STANDBY_SOURCE=1 (ADR 0074), pulls its base copy into <data-dir> and recovers it, \
while the source keeps serving. Run it again after an interruption to resume the pull. \
Needs the source's NANOBPMN_CLUSTER_SECRET and the same replication settings \
(NANOBPMN_PARTITIONS, NANOBPMN_DURABILITY, NANOBPMN_LEAN_SNAPSHOT, NANOBPMN_JOURNAL_COMPRESS).\n\n\
usage: standby follow --source <URL> --data-dir <attached directory> [--until-caught-up]\n\n\
Follows the source's event tail after the base copy: journals each record in <data-dir> first, \
applies it and projects it into the read model with the source's projection time, and reports \
its lag (STANDBY_LAG lines). A source with a local document store also sends its document \
changes, kept in <data-dir>/external/documents. It stops on an event variant this release cannot decode, and exits \
3 when the source tells it to take a new base copy. With --until-caught-up it exits once it has \
no lag.\n\n\
usage: standby go-live | rollback-release | rollback-resume ... (each prints its own usage)";

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct AttachArgs {
    pub(crate) source: String,
    pub(crate) data_dir: PathBuf,
    pub(crate) rate_bytes_per_sec: u64,
    /// `standby follow` (#4331) rather than `standby attach`.
    pub(crate) follow: bool,
    /// `follow --until-caught-up`: exit once there is no lag.
    pub(crate) until_caught_up: bool,
}

/// Parses `standby attach …`: `Ok(None)` for another command.
pub(crate) fn parse_args(args: &[String]) -> Result<Option<AttachArgs>, String> {
    if args.first().map(String::as_str) != Some("standby") {
        return Ok(None);
    }
    let follow = match args.get(1).map(String::as_str) {
        Some("attach") => false,
        Some("follow") => true,
        _ => return Err(USAGE.into()),
    };
    let (mut source, mut data_dir, mut rate) = (None, None, 0);
    let mut until_caught_up = false;
    let mut rest = args[2..].iter();
    while let Some(a) = rest.next() {
        if follow && a == "--until-caught-up" {
            until_caught_up = true;
            continue;
        }
        match (a.as_str(), rest.next()) {
            ("--source", Some(v)) => source = Some(v.trim_end_matches('/').to_string()),
            ("--data-dir", Some(v)) => data_dir = Some(PathBuf::from(v)),
            // Read by the config loader (cluster secret and TLS).
            ("--config", Some(_)) => {}
            ("--rate-bytes-per-sec", Some(v)) if !follow => {
                rate = v
                    .parse()
                    .map_err(|_| format!("error: --rate-bytes-per-sec {v:?}\n\n{USAGE}"))?;
            }
            _ => return Err(USAGE.into()),
        }
    }
    match (source, data_dir) {
        (Some(source), Some(data_dir)) => Ok(Some(AttachArgs {
            source,
            data_dir,
            rate_bytes_per_sec: rate,
            follow,
            until_caught_up,
        })),
        _ => Err(USAGE.into()),
    }
}

/// Runs `standby attach`, returning the exit code, or `None` for another
/// command (the server starts).
pub(crate) async fn run_cli(args: &[String]) -> Option<i32> {
    if let Some(code) = handover::run_cli(args).await {
        return Some(code);
    }
    let parsed = match parse_args(args) {
        Ok(None) => return None,
        Ok(Some(a)) => a,
        Err(usage) => {
            eprintln!("{usage}");
            return Some(2);
        }
    };
    // The cluster secret and transport (config file, auto mTLS) the source
    // expects, installed as a server start installs them; no server starts.
    if let Err(e) = crate::config_file::boot(args) {
        eprintln!("nanobpm: standby attach: {e}");
        return Some(2);
    }
    if parsed.follow {
        return Some(match follow(parsed).await {
            Ok(()) => 0,
            Err(FollowError::Recopy(e)) => {
                eprintln!("nanobpm: {e}");
                3
            }
            Err(FollowError::Stopped(e)) => {
                eprintln!("nanobpm: {e}");
                4
            }
            Err(FollowError::Other(e)) => {
                eprintln!("nanobpm: standby follow: {e}");
                1
            }
        });
    }
    match attach_and_pull(parsed).await {
        Ok((b, coverage)) => {
            println!("STANDBY_BASE_POSITION={b}");
            if !coverage.not_compared.is_empty() {
                eprintln!(
                    "nanobpm: the base copy was fully verified at {}; a history comparison \
                     with the source (schema {} -> {}) does not compare: {}",
                    coverage.base_copy_verified_at,
                    coverage.source_schema_version,
                    coverage.standby_schema_version,
                    coverage.not_compared.join(", ")
                );
            }
            println!("{}", readiness_line(b, &coverage));
            Some(0)
        }
        Err(e) => {
            eprintln!("nanobpm: {e}");
            Some(1)
        }
    }
}

/// How long a source may stay silent before a standby gives up on it (#4895).
/// A healthy source answers most requests within seconds.
const SILENCE: Duration = Duration::from_secs(30);
/// [`SILENCE`] for the event tail: it needs the source's read-model
/// connection, which a long scan or history deletion can hold for minutes.
const TAIL_SILENCE: Duration = Duration::from_secs(5 * 60);
/// [`SILENCE`] for a file of the base copy: the source answers only once it no
/// longer writes or checks a copy for another attach (it holds [`VERIFIED`]).
const FILE_SILENCE: Duration = Duration::from_secs(60 * 60);

/// The time `limit` allows, or a short one under the test hook.
fn silence(limit: Duration) -> Duration {
    if nano_server_storage::handover::hooked("standby-short-silence") {
        return Duration::from_secs(2);
    }
    limit
}

/// What a standby reads from its source. Each has its own silence limit.
#[derive(Clone, Copy)]
enum Resource {
    File,
    Tail,
    Document,
}

impl Resource {
    fn path(self) -> &'static str {
        match self {
            Self::File => FILE_PATH,
            Self::Tail => TAIL_PATH,
            Self::Document => DOCUMENT_PATH,
        }
    }

    fn silence_limit(self) -> Duration {
        match self {
            Self::File => FILE_SILENCE,
            Self::Tail => TAIL_SILENCE,
            Self::Document => SILENCE,
        }
    }
}

/// Why no whole answer came from the source.
fn no_answer(e: &reqwest::Error) -> String {
    if e.is_timeout() {
        format!("the source did not answer in time: {e}")
    } else {
        e.to_string()
    }
}

#[derive(Clone)]
struct Remote {
    client: reqwest::Client,
    /// One client per [`Resource`], as reqwest limits silence per client.
    files: reqwest::Client,
    tail: reqwest::Client,
    documents: reqwest::Client,
    base: String,
}

impl Remote {
    fn new(base: String) -> Result<Self, String> {
        let mut base = base;
        let tls = nano_server_net::cluster_tls::ClusterTls::effective();
        let tls = tls.client_config().map_err(|e| e.to_string())?;
        let builder = || match &tls {
            Some(cfg) => nano_tls::reqwest_client_builder().use_preconfigured_tls((**cfg).clone()),
            None => nano_tls::reqwest_client_builder(),
        };
        if tls.is_some()
            && let Some(up) = nano_server_net::cluster_tls::upgrade_plaintext_url(&base)
        {
            base = up;
        }
        let reader = |what: Resource| {
            builder()
                .read_timeout(silence(what.silence_limit()))
                .build()
                .map_err(|e| e.to_string())
        };
        Ok(Self {
            client: builder().build().map_err(|e| e.to_string())?,
            files: reader(Resource::File)?,
            tail: reader(Resource::Tail)?,
            documents: reader(Resource::Document)?,
            base,
        })
    }

    /// A `GET` of `what`, which fails when the source stays silent for longer
    /// than [`Resource::silence_limit`] (#4895).
    fn read(&self, what: Resource) -> reqwest::RequestBuilder {
        let client = match what {
            Resource::File => &self.files,
            Resource::Tail => &self.tail,
            Resource::Document => &self.documents,
        };
        self.authorized(client.get(format!("{}{}", self.base, what.path())))
    }

    /// A `POST`. It has no time limit of its own: a source is silent while it
    /// writes a base copy or drains, for as long as that takes.
    fn post(&self, path: &str) -> reqwest::RequestBuilder {
        self.authorized(self.client.post(format!("{}{path}", self.base)))
    }

    fn authorized(&self, mut req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        // The installed secret set (config file or env), as peer probes send it.
        if let Some((header, value)) = nano_server_net::secret::outbound_peer_credential() {
            req = req.header(header, value);
        }
        req
    }

    /// [`Self::send`], keeping the refusal's status for the caller.
    async fn send_status(
        &self,
        req: reqwest::RequestBuilder,
    ) -> Result<bytes::Bytes, (Option<StatusCode>, String)> {
        let resp = req.send().await.map_err(|e| (None, no_answer(&e)))?;
        let status = resp.status();
        let body = resp.bytes().await.map_err(|e| (None, no_answer(&e)))?;
        if !status.is_success() {
            let code = StatusCode::from_u16(status.as_u16()).ok();
            return Err((
                code,
                format!(
                    "the source answered {status}: {}",
                    String::from_utf8_lossy(&body).trim()
                ),
            ));
        }
        Ok(body)
    }

    /// [`Self::send`] for a base-copy request: also the source's journal
    /// identity ([`JOURNAL_ID_HEADER`]), which every source names.
    async fn send_with_journal(
        &self,
        req: reqwest::RequestBuilder,
    ) -> io::Result<(bytes::Bytes, String)> {
        let resp = req
            .send()
            .await
            .map_err(|e| io::Error::new(io::ErrorKind::ConnectionAborted, no_answer(&e)))?;
        let id = resp
            .headers()
            .get(JOURNAL_ID_HEADER)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let status = resp.status();
        let body = resp
            .bytes()
            .await
            .map_err(|e| io::Error::new(io::ErrorKind::ConnectionAborted, no_answer(&e)))?;
        if !status.is_success() {
            return Err(io::Error::other(format!(
                "the source answered {status}: {}",
                String::from_utf8_lossy(&body).trim()
            )));
        }
        let id = id.filter(|i| !i.is_empty()).ok_or_else(|| {
            io::Error::other("the source named no journal identity for its base copy")
        })?;
        Ok((body, id))
    }

    async fn send(&self, req: reqwest::RequestBuilder) -> io::Result<bytes::Bytes> {
        let resp = req
            .send()
            .await
            .map_err(|e| io::Error::new(io::ErrorKind::ConnectionAborted, no_answer(&e)))?;
        let status = resp.status();
        let body = resp
            .bytes()
            .await
            .map_err(|e| io::Error::new(io::ErrorKind::ConnectionAborted, no_answer(&e)))?;
        if !status.is_success() {
            return Err(io::Error::other(format!(
                "the source answered {status}: {}",
                String::from_utf8_lossy(&body).trim()
            )));
        }
        Ok(body)
    }
}

async fn attach_and_pull(args: AttachArgs) -> Result<(u64, HistoryCoverage), String> {
    let remote = std::sync::Arc::new(Remote::new(args.source.clone())?);
    let local = local_info();
    let body = serde_json::to_vec(&local).map_err(|e| e.to_string())?;
    let raw = remote
        .send(
            remote
                .post(ATTACH_PATH)
                .timeout(silence(SILENCE))
                .header("content-type", "application/json")
                .body(body),
        )
        .await
        .map_err(|e| e.to_string())?;
    let source: AttachInfo = serde_json::from_slice(&raw)
        .map_err(|e| format!("standby attach: unreadable source handshake: {e}"))?;
    // The source checked too; check here as well, with this build's rules.
    check_attach(&source, &local).map_err(|e| e.to_string())?;
    eprintln!(
        "nanobpm: attached to source release {} (snapshot format {})",
        source.release, source.snapshot_format
    );
    let (manifest_raw, journal_id) = remote
        .send_with_journal(remote.post(BASE_COPY_PATH))
        .await
        .map_err(|e| e.to_string())?;
    let _: Manifest = serde_json::from_slice(&manifest_raw)
        .map_err(|e| format!("unreadable base-copy manifest: {e}"))?;
    let handle = tokio::runtime::Handle::current();
    let dest = args.data_dir.clone();
    let rate = args.rate_bytes_per_sec;
    let source_url = args.source.clone();
    let pulled = tokio::task::spawn_blocking(move || {
        // Hold the data-directory lock a serving node takes from before the
        // pull validates `dest` through the attach record, so a node starting
        // on it (or a second attach) is refused (#4455 review).
        std::fs::create_dir_all(&dest).map_err(PullError::Io)?;
        let _lock = basecopy_transfer::lock_data_dir(&dest).map_err(PullError::Io)?;
        let mut source = HttpSource {
            remote,
            handle,
            journal_id: journal_id.clone(),
        };
        let report = basecopy_transfer::pull_base_copy(
            &mut source,
            &dest,
            &PullOptions {
                rate_bytes_per_sec: rate,
            },
        )?;
        eprintln!(
            "nanobpm: base copy at B={} pulled ({} bytes this run, {} files resumed)",
            report.manifest.base_position, report.transferred, report.resumed_files
        );
        // Recover once (format migration included) and open the read model
        // (read-model migrations included), while the source keeps serving.
        let archive =
            crate::base_copy_trigger::archive_binding(crate::archive_target_from_env().as_ref());
        let (engine, recovery, manifest) =
            basecopy_transfer::recover_pulled_copy(&dest, archive.as_ref()).map_err(|e| {
                PullError::Io(io::Error::other(format!("recovering the copy: {e}")))
            })?;
        // The crash points of the recovery (#4424): the real-process tests
        // kill the attach at each one and run it again.
        nano_server_storage::handover::crash_point("copy recovered");
        let store = open_read_model(&dest, &recovery).map_err(|e| {
            PullError::Io(io::Error::other(format!(
                "opening the copied read model: {e}"
            )))
        })?;
        nano_server_storage::handover::crash_point("read model opened");
        // The engine-dependent backfills a read-model upgrade leaves pending
        // (the same ones normal recovery runs; both are idempotent).
        let backfill = |e: nanobpmn_read_model::query::rusqlite::Error| {
            PullError::Io(io::Error::other(format!(
                "backfilling the copied read model: {e}"
            )))
        };
        store
            .backfill_retained_definition_versions(engine.state())
            .map_err(backfill)?;
        nano_server_storage::handover::crash_point("definition versions backfilled");
        // Stamped with the source's projection time at the copy's cursor,
        // never this node's clock (#4331); only a source that has projected
        // nothing yet leaves no such time.
        let source_now = store
            .export_clock_at_or_before(store.exported_position() as u64)
            .map_err(backfill)?;
        match source_now {
            Some(now) => store.backfill_pending_event_waits_at(engine.state(), now),
            None => store.backfill_pending_event_waits(engine.state()),
        }
        .map_err(backfill)?;
        nano_server_storage::handover::crash_point("event waits backfilled");
        // The base copy passed its full digest before the store migrated it
        // (`verify_base_copy`, #4397); name what a cross-version history
        // comparison from here on leaves out.
        let coverage = history_coverage_of(&manifest, &dest.join("read-model.sqlite"))
            .map_err(PullError::Io)?;
        // The copy brings no empty directory. From the record below on, a
        // missing one means its documents are lost (#4548).
        if manifest.documents_seq.is_some() {
            let documents = basecopy::documents_dir(&dest);
            std::fs::create_dir_all(&documents).map_err(PullError::Io)?;
            document_tail::sync_dirs(&documents, &dest).map_err(PullError::Io)?;
        }
        // `standby follow` requires the attach record (#4455 review), and
        // refuses it while the recovery record is there. The attach record
        // comes first: removing the recovery record is the last durable step,
        // so a kill between the two leaves an attach that runs again, never
        // a directory that is neither attached nor resumable (#4424).
        basecopy_transfer::record_attached(&dest, &source_url, &journal_id, manifest.documents_seq)
            .map_err(PullError::Io)?;
        basecopy_transfer::finish_recovery(&dest).map_err(PullError::Io)?;
        Ok::<_, PullError>((recovery.total_events.min(manifest.base_position), coverage))
    })
    .await
    .map_err(|e| e.to_string())?;
    pulled.map_err(|e| e.to_string())
}

// ---------------------------------------------------------------- follow (#4331)

/// Why `standby follow` stopped.
#[derive(Debug)]
enum FollowError {
    /// The source released its hold or no longer has the standby's
    /// position: take a new base copy (exit 3).
    Recopy(String),
    /// The tail stopped on a record this release cannot apply (exit 4). The
    /// standby never skips one, so it cannot go live.
    Stopped(String),
    Other(String),
}

/// How long `follow` waits between empty tail rounds.
const FOLLOW_IDLE: std::time::Duration = std::time::Duration::from_millis(200);

/// Follows the source's tail into an attached data directory (ADR 0074
/// section 3): per round, journal the new records first (durable), then
/// apply them to the engine and project each export batch into the read
/// model with the source's time. A restart recovers the directory and asks
/// from its own position, so nothing repeats and nothing is missed.
async fn follow(args: AttachArgs) -> Result<(), FollowError> {
    let remote = Arc::new(Remote::new(args.source.clone()).map_err(FollowError::Other)?);
    let handle = tokio::runtime::Handle::current();
    let dir = args.data_dir.clone();
    let until = args.until_caught_up;
    let source = args.source.clone();
    tokio::task::spawn_blocking(move || {
        // Held for the whole follow, before recovery: a second follower is
        // refused (#4455 review).
        let _lock = basecopy_transfer::lock_data_dir(&dir)
            .map_err(|e| FollowError::Other(e.to_string()))?;
        follow_blocking(&remote, &handle, &dir, &source, &mut |round| {
            let done = round.idle && round.lag_events == 0 && round.lag_documents == 0;
            Ok(if until && done {
                Next::Stop
            } else {
                Next::Follow
            })
        })
    })
    .await
    .map_err(|e| FollowError::Other(e.to_string()))?
}

/// What to do after a tail round.
enum Next {
    Follow,
    /// Write a snapshot of this position, then follow on.
    Checkpoint,
    Stop,
}

/// What one tail round left behind, for the caller to decide what is next.
struct Round<'a> {
    /// The standby's durable, applied position.
    position: u64,
    lag_events: u64,
    lag_documents: u64,
    /// The source's last document change applied, durably; `None` when the
    /// source keeps no local document store.
    documents: Option<u64>,
    /// This round received neither records nor document changes.
    idle: bool,
    engine: &'a nanobpmn_engine_core::Engine,
    store: &'a Arc<nanobpmn_read_model::ReadStore>,
}

/// The copied read model, with its history files when the split is on. A copy of
/// a split read model is refused when it is off.
fn open_read_model(
    dir: &Path,
    recovery: &nano_server_storage::seglog::SegRecovery,
) -> Result<nanobpmn_read_model::ReadStore, nanobpmn_read_model::history::HistoryError> {
    use crate::split_history;
    let volume = dir.to_path_buf();
    split_history::open_store(
        Some(&dir.join("read-model.sqlite")),
        0,
        Some(split_history::LogRange {
            floor: recovery.first_index,
            end: recovery.total_events,
        }),
        0,
        Box::new(move || Some(crate::disk_space_bytes(&volume)?.0)),
    )
}

/// Refuses a source whose journal ends below the standby's own (`own`). The
/// request names only the read model's cursor, which may trail the journal
/// after an interrupted projection, so the source cannot see this itself.
fn check_source_head(head: u64, own: u64) -> Result<(), FollowError> {
    if head < own {
        return Err(FollowError::Recopy(format!(
            "{}: its journal is at position {own}, past the source's head {head}",
            standby_tail::RECOPY_REQUIRED
        )));
    }
    Ok(())
}

/// Follows until `next` says to stop. The caller holds the data-directory lock.
fn follow_blocking(
    remote: &Remote,
    handle: &tokio::runtime::Handle,
    dir: &Path,
    source: &str,
    next: &mut dyn FnMut(&Round<'_>) -> Result<Next, FollowError>,
) -> Result<(), FollowError> {
    use nano_server_storage::seglog;
    let other = |e: &dyn std::fmt::Display| FollowError::Other(e.to_string());
    // Only a completed attach from this source.
    let (journal, mut docs_seq) =
        basecopy_transfer::check_attached(dir, source).map_err(|e| other(&e))?;
    let (mut engine, recovery) = seglog::recover(dir).map_err(|e| other(&e))?;
    let shared = Arc::clone(&recovery.shared);
    let read_model = open_read_model(dir, &recovery);
    drop(recovery);
    let mut seg = standby_tail::open_durable(Arc::clone(&shared)).map_err(|e| other(&e))?;
    let store = Arc::new(read_model.map_err(|e| other(&e))?);
    // #4495: archives completed instances, so following never waits for it.
    // Declared after the store: it has stopped before the files are handed on.
    let _capture_worker = store
        .start_capture_worker(Box::new(|_| {}))
        .map_err(|e| other(&e))?;
    // Recovery replays terminal instances back into memory. When the read
    // model has projected the whole journal they are all projected, so reap
    // them now (#4455 review); otherwise the first round projects the rest
    // and retires their keys below.
    // `swept` stays false until the projection covers the journal recovered
    // at startup; the first round that does reaps them once (#4455 review),
    // so a live batch never scans the whole state.
    let recovered_to = shared.total_events.load(Ordering::Acquire);
    let mut swept = false;
    if store.exported_position() as u64 >= recovered_to {
        engine.evict_completed();
        swept = true;
    }
    loop {
        let own = shared.total_events.load(Ordering::Acquire);
        // From the read model's cursor when it trails the journal (the
        // base copy's `R`..`B`), so those events are projected too.
        let after = (store.exported_position() as u64).min(own);
        let req = remote
            .read(Resource::Tail)
            .query(&[("after", after), ("max", TAIL_MAX)])
            .query(&[("journal", journal.as_str())])
            .query(&docs_seq.map(|seq| [("docs_after", seq)]));
        let raw = match handle.block_on(remote.send_status(req)) {
            Ok(raw) => raw,
            Err((Some(StatusCode::GONE), msg)) => return Err(FollowError::Recopy(msg)),
            Err((_, msg)) => return Err(FollowError::Other(msg)),
        };
        let batch: standby_tail::TailBatch = serde_json::from_slice(&raw).map_err(|e| other(&e))?;
        check_source_head(batch.head, own)?;
        let records = standby_tail::decode_tail(after, &batch.records).map_err(|e| match e {
            standby_tail::TailError::Inconsistent(_) => FollowError::Other(e.to_string()),
            _ => FollowError::Stopped(e.to_string()),
        })?;
        let ends: Vec<u64> = batch.batches.iter().map(|(end, _)| *end).collect();
        let ranges = standby_tail::split_batches(after, &ends, records.len()).ok_or_else(|| {
            FollowError::Other(format!(
                "the source's batches {ends:?} do not tile {} records after {after}",
                records.len()
            ))
        })?;
        // The documents first: a record may refer to one. Their changes are
        // recorded as applied before the source is asked to free them.
        let mut lag_documents = 0;
        let mut new_documents = false;
        if let Some(docs) = &batch.documents {
            new_documents = !docs.changes.is_empty();
            let seq = apply_documents(remote, handle, dir, &journal, docs_seq, &docs.changes)?;
            if new_documents {
                basecopy_transfer::record_attached(dir, source, &journal, Some(seq))
                    .map_err(|e| other(&e))?;
                docs_seq = Some(seq);
            }
            lag_documents = docs.head.saturating_sub(seq);
        }
        // Journal first, then apply: only the records past our own position.
        let skip = usize::try_from(own - after)
            .unwrap_or(usize::MAX)
            .min(records.len());
        standby_tail::append_records(&mut seg, &records[skip..]).map_err(|e| other(&e))?;
        engine.apply_replayed_events(records[skip..].iter().map(|r| r.event.clone()));
        let events: Vec<&nanobpmn_engine_core::Event> = records.iter().map(|r| &r.event).collect();
        for ((start, end), (_, now_ms)) in ranges.iter().zip(&batch.batches) {
            let base = after + *start as u64;
            let outcome = store
                .export_at_time(Some(base), &events[*start..*end], *now_ms)
                .map_err(|e| other(&e))?;
            // Retire projected terminal instances, as the serving exporter
            // does, so memory tracks live work, not completed traffic
            // (#4455 review).
            engine.evict_instances(&outcome.terminal_keys);
        }
        // A standby serves no Raft snapshot, so nobody needs these (#4957).
        engine.ended_elements_projected();
        if !swept && store.exported_position() as u64 >= recovered_to {
            engine.evict_completed();
            swept = true;
        }
        let position = shared.total_events.load(Ordering::Acquire);
        let lag_events = batch.head.saturating_sub(position);
        println!(
            "STANDBY_LAG position={position} head={} events={lag_events} bytes={} documents={lag_documents}",
            batch.head, batch.lag_bytes
        );
        let _ = io::Write::flush(&mut io::stdout());
        tracing::info!(
            position,
            source_head = batch.head,
            lag_events,
            lag_bytes = batch.lag_bytes,
            lag_documents,
            "standby tail"
        );
        match next(&Round {
            position,
            lag_events,
            lag_documents,
            documents: docs_seq,
            idle: records.is_empty() && !new_documents,
            engine: &engine,
            store: &store,
        })? {
            Next::Stop => return Ok(()),
            Next::Checkpoint => {
                // Durable first: compaction drops the events that would
                // rebuild it after a power loss.
                let projected = store.sync_exported_position().map_err(|e| other(&e))? as u64;
                // The snapshot lacks the completed instances that the engine
                // dropped, so the archive must have them first (#4520). Without
                // a time limit: no one waits for a permit here, and this thread
                // is the one that projects, so the queue does not grow.
                store
                    .archive_pending_captures(None)
                    .map_err(|e| other(&e))?;
                standby_tail::checkpoint(&mut seg, &engine, projected).map_err(|e| other(&e))?;
                continue;
            }
            Next::Follow => {}
        }
        if records.is_empty() && !new_documents {
            std::thread::sleep(FOLLOW_IDLE);
        }
    }
}

/// Applies the source's document changes after `seq` to the standby's
/// documents, durably, and returns the last one's number (#4454). A follower
/// killed in between applies the same changes again, to the same end.
fn apply_documents(
    remote: &Remote,
    handle: &tokio::runtime::Handle,
    dir: &Path,
    journal: &str,
    seq: Option<u64>,
    changes: &[standby_tail::DocumentChange],
) -> Result<u64, FollowError> {
    let other = |e: &dyn std::fmt::Display| FollowError::Other(e.to_string());
    let mut last =
        seq.ok_or_else(|| other(&"the source sent documents but the base copy had none"))?;
    let to = basecopy::existing_documents_dir(dir).map_err(|e| other(&e))?;
    for change in changes {
        if last.checked_add(1) != Some(change.seq) {
            return Err(other(&format!(
                "the source sent document change {} after {last}",
                change.seq
            )));
        }
        last = change.seq;
    }
    let fetch = |change: &standby_tail::DocumentChange| {
        let mut content = Vec::new();
        let size = change.put.as_ref().map_or(0, |p| p.bytes);
        while (content.len() as u64) < size {
            let req = remote
                .read(Resource::Document)
                .query(&[("seq", change.seq), ("offset", content.len() as u64)])
                .query(&[("journal", journal)]);
            let chunk = match handle.block_on(remote.send_status(req)) {
                Ok(chunk) => chunk,
                Err((Some(StatusCode::GONE), msg)) => return Err(FollowError::Recopy(msg)),
                Err((_, msg)) => return Err(FollowError::Other(msg)),
            };
            if chunk.is_empty() {
                return Err(other(&format!("document {} was cut short", change.id)));
            }
            content.extend_from_slice(&chunk);
        }
        Ok(content)
    };
    document_tail::apply_all(&to, changes, fetch, |e| other(&e))?;
    if !changes.is_empty() {
        document_tail::sync_dirs(&to, dir).map_err(|e| other(&e))?;
    }
    Ok(last)
}

/// The standby's readiness status for history (#4397): the position its
/// base copy was fully verified at, and what a comparison between the
/// source's schema and the migrated read model at `db` does not compare.
fn history_coverage_of(manifest: &Manifest, db: &Path) -> io::Result<HistoryCoverage> {
    let digest = manifest
        .read_model_digest
        .as_ref()
        .ok_or_else(|| io::Error::other("the base-copy manifest records no read-model digest"))?;
    let conn = nanobpmn_read_model::digest::open_for_digest(db)
        .map_err(|e| io::Error::other(format!("reading the migrated read model: {e}")))?;
    let schema = nanobpmn_read_model::digest::schema_info(&conn)
        .map_err(|e| io::Error::other(format!("reading the migrated read model: {e}")))?;
    Ok(history_digest::history_coverage(digest, &schema))
}

/// The `STANDBY_READINESS=` status line: the readiness facts this standby
/// establishes, as JSON, so an operator or a script can read what was not
/// compared.
fn readiness_line(base: u64, coverage: &HistoryCoverage) -> String {
    let status = serde_json::json!({
        "base_position": base,
        "history": coverage,
    });
    format!("STANDBY_READINESS={status}")
}

/// The source's outbox over HTTP, fetched in [`CHUNK_MAX`] ranges.
struct HttpSource {
    remote: std::sync::Arc<Remote>,
    handle: tokio::runtime::Handle,
    /// The journal the attach is recorded against: a manifest from any
    /// other (a source restarted mid-pull) is refused.
    journal_id: String,
}

impl HttpSource {
    fn chunk(&self, path: &str, offset: u64) -> io::Result<bytes::Bytes> {
        let req = self
            .remote
            .read(Resource::File)
            .query(&[("path", path)])
            .query(&[("offset", offset), ("len", CHUNK_MAX)]);
        self.handle.block_on(self.remote.send(req))
    }
}

impl CopySource for HttpSource {
    fn manifest(&mut self) -> io::Result<Manifest> {
        let (raw, id) = self.handle.block_on(
            self.remote
                .send_with_journal(self.remote.post(BASE_COPY_PATH)),
        )?;
        if id != self.journal_id {
            return Err(io::Error::other(
                "the source's journal changed during the attach; attach again",
            ));
        }
        serde_json::from_slice(&raw).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    }

    fn read_from(&mut self, path: &str, offset: u64) -> io::Result<Box<dyn Read + Send>> {
        Ok(Box::new(ChunkReader {
            source: HttpSource {
                remote: std::sync::Arc::clone(&self.remote),
                handle: self.handle.clone(),
                journal_id: self.journal_id.clone(),
            },
            path: path.to_string(),
            offset,
            buf: bytes::Bytes::new(),
            done: false,
        }))
    }
}

struct ChunkReader {
    source: HttpSource,
    path: String,
    offset: u64,
    buf: bytes::Bytes,
    done: bool,
}

impl Read for ChunkReader {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if self.buf.is_empty() && !self.done {
            self.buf = self.source.chunk(&self.path, self.offset)?;
            if self.buf.is_empty() {
                self.done = true;
            }
            self.offset += self.buf.len() as u64;
        }
        let n = out.len().min(self.buf.len());
        out[..n].copy_from_slice(&self.buf[..n]);
        self.buf = self.buf.slice(n..);
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    /// #4455 review: an outbox copy is reused only under a live hold this
    /// process installed; a restarted source (no hold) regenerates it.
    /// A healthy source may be silent for long on these two only: see
    /// [`TAIL_SILENCE`] and [`FILE_SILENCE`] (#4895).
    #[test]
    fn only_the_tail_and_files_may_wait_for_a_busy_source() {
        assert_eq!(Resource::Document.silence_limit(), SILENCE);
        assert!(Resource::Tail.silence_limit() >= Duration::from_secs(5 * 60));
        assert!(Resource::File.silence_limit() >= Duration::from_secs(60 * 60));
    }

    /// The file route waits while the source writes a base copy for another
    /// attach, so a pull may not give up on it as on a document (#4895).
    #[tokio::test(start_paused = true)]
    async fn a_file_request_waits_out_another_base_copy() {
        let copying = VERIFIED.lock().await;
        let answer = offered_file(FileQuery {
            path: "x".into(),
            offset: 0,
            len: None,
        });
        tokio::pin!(answer);
        let given_up = tokio::time::timeout(SILENCE * 2, &mut answer).await;
        assert!(given_up.is_err(), "it answered during the copy");
        drop(copying);
        let limit = Resource::File.silence_limit();
        assert!(tokio::time::timeout(limit, answer).await.is_ok());
    }

    #[test]
    fn an_outbox_copy_is_reused_only_under_a_live_hold() {
        assert!(!may_reuse_copy(None));
        assert!(!may_reuse_copy(Some(true)));
        assert!(may_reuse_copy(Some(false)));
    }

    /// #4777: a copy is handed out again only while the hold still starts at
    /// or below it.
    #[test]
    fn a_copy_the_hold_moved_past_is_not_reused() {
        let hold = |acked, released| {
            Some(Hold {
                acked,
                released,
                generation: 1,
            })
        };
        assert!(holds_from(hold(5, false), 5));
        assert!(!holds_from(hold(6, false), 5));
        assert!(!holds_from(hold(5, true), 5));
        assert!(!holds_from(None, 5));
    }

    /// #4777: the wait ends at its limit, also while a long operation holds
    /// the read model's connection.
    #[tokio::test]
    async fn the_budget_wait_ends_while_the_read_model_is_busy() {
        use nanobpmn_engine_core::dmn::{DecisionType, EvaluatedDecision};
        use nanobpmn_engine_core::{Event, Value};

        let tmp = tempfile::tempdir().unwrap();
        let journal = tmp.path().join("journal.jsonl");
        std::fs::write(&journal, [b'x'; 200]).unwrap();
        let shared = nano_server_storage::seglog::SegShared::legacy(journal);
        shared.total_events.store(7, Ordering::Release);
        let db = tmp.path().join("read-model.sqlite");
        let store = Arc::new(nanobpmn_read_model::ReadStore::open(Some(&db)).unwrap());
        store
            .export(&[&Event::DecisionEvaluated {
                instance_key: 5,
                element_instance_key: 6,
                element_id: "brt".into(),
                decision_key: 8,
                decision_id: "d".into(),
                decision_output: Value::Int(0),
                evaluated_decisions: vec![EvaluatedDecision {
                    decision_id: "d".into(),
                    decision_name: "d".into(),
                    decision_type: DecisionType::DecisionTable,
                    decision_output: Value::Int(0),
                    evaluated_inputs: Vec::new(),
                    matched_rules: Vec::new(),
                    decision_key: 8,
                    decision_version: 1,
                }],
                evaluated_at: 1,
                decision_evaluation_key: 9,
                failure: None,
                decision_requirements_key: 7,
                decision_requirements_id: "drg".into(),
            }])
            .unwrap();

        // The visit runs with the connection held, until `release` is dropped.
        let (release, released) = std::sync::mpsc::channel::<()>();
        let (entered, holding) = std::sync::mpsc::channel();
        let busy = Arc::clone(&store);
        let holder = std::thread::spawn(move || {
            busy.try_visit_decision_instances_with_archive(&mut |_| {
                entered.send(()).unwrap();
                let _ = released.recv();
            })
        });
        holding.recv().unwrap();
        assert_eq!(store.try_exported_position(), None, "connection held");

        let waited = tokio::time::timeout(
            Duration::from_secs(30),
            wait_until_copyable(&shared, &store, false, 100, Duration::from_millis(200)),
        )
        .await;
        drop(release);
        holder.join().unwrap().unwrap();
        let (status, why) = waited.expect("the wait is bounded").unwrap_err();
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(why.contains("still 6 events behind"), "{why}");
    }

    /// #4777: a caught-up read model is not blamed for a large segment.
    #[test]
    fn the_budget_refusal_names_its_cause_and_what_to_do() {
        let wait = Duration::from_secs(60);
        let lagging = past_budget(7, 200, 100, wait);
        assert!(lagging.contains("still 7 events behind"), "{lagging}");
        assert!(lagging.contains("once the read model"), "{lagging}");
        let large = past_budget(0, 200, 100, wait);
        assert!(large.contains("segment is too large"), "{large}");
        assert!(large.contains("next snapshot"), "{large}");
        for why in [lagging, large] {
            assert!(why.contains("200 bytes behind"), "{why}");
            assert!(why.contains("100 bytes (NANOBPMN_STANDBY_HOLD_BYTES)"));
        }
    }

    /// #4543: a hold restored at boot is tailed, but its outbox copy is
    /// never handed out again; a hold this process installed since is.
    #[test]
    fn a_restored_hold_never_reuses_the_outbox_copy() {
        let held = |generation| {
            Some(Hold {
                acked: 3,
                released: false,
                generation,
            })
        };
        assert_eq!(released_for_reuse(held(4), Some(4)), Some(true));
        assert_eq!(released_for_reuse(held(5), Some(4)), Some(false));
        assert_eq!(released_for_reuse(held(5), None), Some(false));
        assert_eq!(released_for_reuse(None, Some(4)), None);
        assert!(!may_reuse_copy(released_for_reuse(held(4), Some(4))));
    }

    /// A source that ends below the standby's journal is refused, also when
    /// the standby's read model (the position it asks from) trails.
    #[test]
    fn a_source_behind_the_standby_journal_needs_a_recopy() {
        assert!(check_source_head(100, 100).is_ok());
        assert!(check_source_head(101, 100).is_ok());
        assert!(matches!(
            check_source_head(90, 100),
            Err(FollowError::Recopy(_))
        ));
    }

    /// #4455 review: a tail request must present this process's journal
    /// identity; another journal's, or none, is refused.
    #[test]
    fn a_tail_of_another_journal_is_refused() {
        assert!(check_journal(Some(journal_id())).is_ok());
        assert!(check_journal(Some("other")).is_err());
        assert!(check_journal(None).is_err());
    }

    /// A failed preflight (no registered source, or a refused copy such as
    /// a `local` document store) refuses before anything is deleted, even
    /// when the outbox holds an in-progress marker over live data.
    /// #4455 review: a release observed while the copy was taken survives
    /// finalization, so the copy is refused and the next attach recopies.
    #[test]
    fn finalizing_a_copy_keeps_a_release_seen_during_the_copy() {
        let mut hold = Some(Hold {
            acked: 5,
            released: true,
            generation: 1,
        });
        assert!(!finalize_hold(&mut hold, 7, || 9));
        assert_eq!(
            hold,
            Some(Hold {
                acked: 5,
                released: true,
                generation: 1,
            })
        );
        let mut none = None;
        assert!(finalize_hold(&mut none, 7, || 9));
        assert_eq!(
            none,
            Some(Hold {
                acked: 7,
                released: false,
                generation: 9,
            })
        );
        // The copy's own pre-copy hold keeps its generation.
        let mut pre = Some(Hold {
            acked: 3,
            released: false,
            generation: 4,
        });
        assert!(finalize_hold(&mut pre, 7, || 9));
        assert_eq!(pre.map(|h| h.generation), Some(4));
    }

    /// #4455 review: a slow tail read started under an older hold releases
    /// only that hold, never the one a newer attach installed meanwhile.
    #[test]
    fn a_stale_tail_read_releases_only_its_own_hold() {
        let mut hold = Some(Hold {
            acked: 7,
            released: false,
            generation: 2,
        });
        release_matching(&mut hold, 1);
        assert_eq!(hold.map(|h| h.released), Some(false));
        release_matching(&mut hold, 2);
        assert_eq!(hold.map(|h| h.released), Some(true));
    }

    #[test]
    fn failed_preflight_refuses_before_clearing() {
        let tmp = tempfile::tempdir().unwrap();
        let outbox = tmp.path().join("copy");
        let live = outbox.join("documents");
        std::fs::create_dir_all(&live).unwrap();
        std::fs::write(outbox.join(super::basecopy::IN_PROGRESS_NAME), b"").unwrap();
        for refusal in [
            super::StatusCode::SERVICE_UNAVAILABLE,
            super::StatusCode::CONFLICT,
        ] {
            let r = super::outbox_clear_preflight(&outbox, Err((refusal, "refused".into())));
            assert_eq!(r.unwrap_err().0, refusal);
            assert!(live.exists());
        }
        // An inventory naming the live path refuses too; so does an empty
        // one, because `documents/` is not base-copy output.
        assert!(super::outbox_clear_preflight(&outbox, Ok(vec![live.clone()])).is_err());
        assert!(super::outbox_clear_preflight(&outbox, Ok(vec![])).is_err());
        std::fs::remove_dir(&live).unwrap();
        assert!(super::outbox_clear_preflight(&outbox, Ok(vec![])).is_ok());
    }

    /// Live data the inventory does not name (extensions, logs, an imported
    /// checkout) under a stale outbox is refused, whatever its name; a
    /// genuine cut-off copy is still clearable (#4330 review).
    #[test]
    fn foreign_entries_in_a_stale_outbox_are_refused() {
        for foreign in ["extensions", "logs", "checkout", "workspace"] {
            let tmp = tempfile::tempdir().unwrap();
            let outbox = tmp.path().join("copy");
            std::fs::create_dir_all(outbox.join(foreign)).unwrap();
            std::fs::write(outbox.join(super::basecopy::IN_PROGRESS_NAME), b"").unwrap();
            assert!(super::outbox_clearable(&outbox).is_err(), "{foreign}");
            // Also as a file (an unknown name).
            std::fs::remove_dir(outbox.join(foreign)).unwrap();
            std::fs::write(outbox.join(foreign), b"x").unwrap();
            assert!(super::outbox_clearable(&outbox).is_err(), "{foreign}");
        }
        let tmp = tempfile::tempdir().unwrap();
        let outbox = tmp.path().join("copy");
        std::fs::create_dir_all(outbox.join("external/history-archive/a")).unwrap();
        std::fs::create_dir_all(outbox.join("external/documents")).unwrap();
        std::fs::write(outbox.join("external/documents/d.bin"), b"x").unwrap();
        std::fs::write(outbox.join("external/history-archive/a/f"), b"x").unwrap();
        std::fs::write(outbox.join("read-model.sqlite"), b"x").unwrap();
        std::fs::write(outbox.join(super::basecopy::IN_PROGRESS_NAME), b"").unwrap();
        assert!(super::outbox_clearable(&outbox).is_ok());
    }

    /// Under `external/` only the labels a copy writes are accepted: live
    /// data nested there (an extensions root, an imported checkout) is
    /// refused rather than deleted (#4330 review).
    #[test]
    fn foreign_trees_under_external_are_refused() {
        for nested in [
            "external/extensions/pack/nano.ext.json",
            "external/checkout/nano.app.json",
            "external/history-archive/checkout/.git/HEAD",
            "external/stray-file",
        ] {
            let tmp = tempfile::tempdir().unwrap();
            let outbox = tmp.path().join("copy");
            let at = outbox.join(nested);
            std::fs::create_dir_all(at.parent().unwrap()).unwrap();
            std::fs::write(&at, b"x").unwrap();
            std::fs::write(outbox.join(super::basecopy::IN_PROGRESS_NAME), b"").unwrap();
            assert!(super::outbox_clearable(&outbox).is_err(), "{nested}");
        }
    }

    /// A symlink in a stale outbox (e.g. a workspace link to a live root
    /// elsewhere) is refused, at the top level and under `external/`, so
    /// canonicalization can never hide a live path (#4330 review).
    #[cfg(unix)]
    #[test]
    fn symlinks_in_a_stale_outbox_are_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let live = tmp.path().join("live-workspace");
        std::fs::create_dir_all(&live).unwrap();
        for link in ["workspace", "external/history-archive/ws"] {
            let outbox = tmp.path().join(format!("copy-{}", link.len()));
            let at = outbox.join(link);
            std::fs::create_dir_all(at.parent().unwrap()).unwrap();
            std::os::unix::fs::symlink(&live, &at).unwrap();
            std::fs::write(outbox.join(super::basecopy::IN_PROGRESS_NAME), b"").unwrap();
            assert!(super::outbox_disjoint(&outbox, std::slice::from_ref(&live)).is_ok());
            assert!(
                super::outbox_clear_preflight(&outbox, Ok(vec![live.clone()])).is_err(),
                "{link}"
            );
        }
        assert!(live.exists());
    }

    #[test]
    fn outbox_overlapping_an_external_archive_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let outbox = tmp.path().join("copy");
        let archive = outbox.join("archive");
        std::fs::create_dir_all(&archive).unwrap();
        std::fs::write(outbox.join(super::basecopy::IN_PROGRESS_NAME), b"").unwrap();
        // Outbox contains the source, and the source contains the outbox.
        assert!(super::outbox_disjoint(&outbox, std::slice::from_ref(&archive)).is_err());
        assert!(super::outbox_disjoint(&archive, std::slice::from_ref(&outbox)).is_err());
        let other = tmp.path().join("other");
        assert!(super::outbox_disjoint(&outbox, &[other]).is_ok());
        assert!(archive.exists());
    }

    /// The live console workspace and projects root are protected even
    /// though the copy does not read them (#4330 review).
    #[cfg(feature = "console")]
    #[test]
    fn live_console_roots_are_protected() {
        let roots = crate::base_copy_trigger::live_roots();
        assert!(roots.contains(&nano_server_console::workspace::workspace_dir()));
        assert!(roots.contains(&nano_server_console::projects::projects_root()));
    }

    /// A workspace inside the outbox is refused, even given as a relative
    /// path that does not exist yet.
    #[test]
    fn outbox_containing_a_relative_workspace_is_refused() {
        let cwd = std::env::current_dir().unwrap();
        let outbox = cwd.join("no-such-outbox-4330");
        let workspace = PathBuf::from("no-such-outbox-4330/workspace");
        assert!(super::outbox_disjoint(&outbox, &[workspace]).is_err());
    }

    use super::*;

    fn args(s: &str) -> Vec<String> {
        s.split_whitespace().map(str::to_string).collect()
    }

    #[test]
    fn parses_the_attach_command() {
        assert_eq!(parse_args(&args("serve")), Ok(None));
        assert_eq!(
            parse_args(&args(
                "standby attach --source http://example.com:9/ --data-dir /d --rate-bytes-per-sec 5"
            )),
            Ok(Some(AttachArgs {
                source: "http://example.com:9".into(),
                data_dir: "/d".into(),
                rate_bytes_per_sec: 5,
                follow: false,
                until_caught_up: false,
            }))
        );
        assert_eq!(
            parse_args(&args(
                "standby follow --source http://example.com:9 --data-dir /d --until-caught-up"
            )),
            Ok(Some(AttachArgs {
                source: "http://example.com:9".into(),
                data_dir: "/d".into(),
                rate_bytes_per_sec: 0,
                follow: true,
                until_caught_up: true,
            }))
        );
        for bad in [
            "standby",
            "standby attach --source x",
            "standby attach --data-dir d",
            "standby attach --source x --data-dir d --rate-bytes-per-sec fast",
            "standby promote",
            "standby follow --source x",
            "standby follow --source x --data-dir d --rate-bytes-per-sec 5",
            "standby attach --source x --data-dir d --until-caught-up",
        ] {
            assert!(parse_args(&args(bad)).is_err(), "{bad}");
        }
    }

    #[test]
    fn attach_counts_as_a_cluster_peer_and_takes_a_config_file() {
        let attach =
            args("standby attach --source http://example.com --data-dir /d --config c.toml");
        assert!(matches!(parse_args(&attach), Ok(Some(_))));
        // Auto mTLS, never plaintext by default, on the attach link.
        assert!(has_standby_peer(&attach));
    }

    #[test]
    fn this_build_attaches_to_itself() {
        let me = local_info();
        assert_eq!(check_attach(&me, &me), Ok(()));
    }
}
