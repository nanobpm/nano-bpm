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
//!   copy already in the outbox is reused, so a standby that resumes after
//!   either side restarted pulls the same copy.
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
use std::sync::{Arc, OnceLock};

use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use nano_server_storage::basecopy::history_digest::{self, HistoryCoverage};
use nano_server_storage::basecopy::{self, Manifest};
use nano_server_storage::basecopy_transfer::{self, CopySource, DirSource, PullError, PullOptions};
use nano_server_storage::standby_attach::{
    AttachInfo, PROTOCOL_VERSION, SECRET_REJECTED, SECRET_REQUIRED, check_attach,
};

pub(crate) const SOURCE_ENV: &str = "NANOBPMN_STANDBY_SOURCE";
pub(crate) const OUTBOX_ENV: &str = "NANOBPMN_STANDBY_OUTBOX";
/// Test hook: the release this source reports (honoured only with
/// `NANOBPMN_DEBUG_BASE_COPY=1`), to exercise the release-window refusal.
const DEBUG_RELEASE_ENV: &str = "NANOBPMN_DEBUG_STANDBY_RELEASE";

/// The most bytes one file request returns.
pub(crate) const CHUNK_MAX: u64 = 8 * 1024 * 1024;

pub(crate) const ATTACH_PATH: &str = "/standby/v1/attach";
pub(crate) const BASE_COPY_PATH: &str = "/standby/v1/base-copy";
pub(crate) const FILE_PATH: &str = "/standby/v1/file";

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
    source_enabled() || matches!(parse_args(args), Ok(Some(_)))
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
pub(crate) fn source_plan_or_exit(partitions: usize, journal: Option<&Path>) -> Option<SourcePlan> {
    let single_node =
        crate::cluster::Topology::try_from_env(partitions as u64).is_ok_and(|t| t.is_single_node());
    let plan = crate::falcon::internal_addr_from_env()
        .and_then(|addr| plan_source(single_node, addr, journal));
    match plan {
        Ok(plan) => plan,
        Err(e) => refuse_boot(&e),
    }
}

/// Reports why the boot is refused and exits with code 2.
fn refuse_boot(reason: &str) -> ! {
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
}

/// [`serve_source`] at boot: a listener that cannot start refuses it (exit 2).
pub(crate) async fn serve_source_or_exit(
    plan: SourcePlan,
    tls: Option<Arc<nano_server_net::cluster_tls::rustls::ServerConfig>>,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    match serve_source(plan, tls, shutdown).await {
        Ok(task) => task,
        Err(e) => refuse_boot(&e),
    }
}

/// Binds the source's internal listener and serves the standby routes, and only
/// them, until `shutdown`. An error refuses the boot.
async fn serve_source(
    plan: SourcePlan,
    tls: Option<Arc<nano_server_net::cluster_tls::rustls::ServerConfig>>,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> Result<tokio::task::JoinHandle<()>, String> {
    let cannot_bind = |e: io::Error| {
        format!(
            "cannot bind the standby source listener {} ({e})",
            plan.addr
        )
    };
    let listener = tokio::net::TcpListener::bind(plan.addr)
        .await
        .map_err(cannot_bind)?;
    let bound = listener.local_addr().unwrap_or(plan.addr);
    let task = match tls {
        Some(tls) => {
            let listener = nano_server_net::cluster_tls::TlsListener::new(listener, tls)
                .map_err(|e| format!("standby source TLS listener: {e}"))?;
            tokio::spawn(serve(listener, shutdown))
        }
        None => tokio::spawn(serve(crate::NoDelayListener(listener), shutdown)),
    };
    println!("STANDBY_SOURCE_ADDR={bound}");
    let _ = io::Write::flush(&mut io::stdout());
    tracing::info!(
        outbox = %plan.outbox.display(),
        "standby source on the internal listener {bound}"
    );
    Ok(task)
}

async fn serve<L>(listener: L, shutdown: tokio::sync::watch::Receiver<bool>)
where
    L: axum::serve::Listener,
    L::Addr: std::fmt::Debug,
{
    if let Err(e) = axum::serve(listener, router())
        .with_graceful_shutdown(crate::shutdown_wait(shutdown))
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
        Ok(m) => axum::Json(m).into_response(),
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
    if let Some(m) = verified.as_ref() {
        return Ok(m.clone());
    }
    let dir = outbox.clone();
    let existing = tokio::task::spawn_blocking(move || {
        if dir.join(basecopy::MANIFEST_NAME).exists() {
            basecopy::verify_base_copy(&dir).ok()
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
            // A cut-off or stale outbox copy: take a new one. Only a
            // directory positively identified as a base copy is cleared,
            // and never one that overlaps a storage source of this node.
            // The copy's eligibility and its full source inventory are
            // checked first: a missing inventory or a refused copy never
            // gets as far as a deletion (#4330 review).
            outbox_clear_preflight(&outbox, crate::base_copy_trigger::cleanup_preflight())?;
            if outbox.exists()
                && let Err(e) = std::fs::remove_dir_all(&outbox)
            {
                return Err((
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("cannot clear {}: {e}\n", outbox.display()),
                ));
            }
            crate::base_copy_trigger::take(outbox).await?
        }
    };
    *verified = Some(manifest.clone());
    Ok(manifest)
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
                if !t.is_dir() || sub.file_name() != basecopy::HISTORY_ARCHIVE_LABEL {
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
(NANOBPMN_PARTITIONS, NANOBPMN_DURABILITY, NANOBPMN_LEAN_SNAPSHOT, NANOBPMN_JOURNAL_COMPRESS).";

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct AttachArgs {
    pub(crate) source: String,
    pub(crate) data_dir: PathBuf,
    pub(crate) rate_bytes_per_sec: u64,
}

/// Parses `standby attach …`: `Ok(None)` for another command.
pub(crate) fn parse_args(args: &[String]) -> Result<Option<AttachArgs>, String> {
    if args.first().map(String::as_str) != Some("standby") {
        return Ok(None);
    }
    if args.get(1).map(String::as_str) != Some("attach") {
        return Err(USAGE.into());
    }
    let (mut source, mut data_dir, mut rate) = (None, None, 0);
    let mut rest = args[2..].iter();
    while let Some(a) = rest.next() {
        match (a.as_str(), rest.next()) {
            ("--source", Some(v)) => source = Some(v.trim_end_matches('/').to_string()),
            ("--data-dir", Some(v)) => data_dir = Some(PathBuf::from(v)),
            // Read by the config loader (cluster secret and TLS).
            ("--config", Some(_)) => {}
            ("--rate-bytes-per-sec", Some(v)) => {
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
        })),
        _ => Err(USAGE.into()),
    }
}

/// Runs `standby attach`, returning the exit code, or `None` for another
/// command (the server starts).
pub(crate) async fn run_cli(args: &[String]) -> Option<i32> {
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

struct Remote {
    client: reqwest::Client,
    base: String,
}

impl Remote {
    fn new(base: String) -> Result<Self, String> {
        let mut builder = nano_tls::reqwest_client_builder();
        let mut base = base;
        let tls = nano_server_net::cluster_tls::ClusterTls::effective();
        if let Some(cfg) = tls.client_config().map_err(|e| e.to_string())? {
            builder = builder.use_preconfigured_tls((*cfg).clone());
            if let Some(up) = nano_server_net::cluster_tls::upgrade_plaintext_url(&base) {
                base = up;
            }
        }
        Ok(Self {
            client: builder.build().map_err(|e| e.to_string())?,
            base,
        })
    }

    fn request(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        let mut req = self.client.request(method, format!("{}{path}", self.base));
        // The installed secret set (config file or env), as peer probes send it.
        if let Some((header, value)) = nano_server_net::secret::outbound_peer_credential() {
            req = req.header(header, value);
        }
        req
    }

    async fn send(&self, req: reqwest::RequestBuilder) -> io::Result<bytes::Bytes> {
        let resp = req
            .send()
            .await
            .map_err(|e| io::Error::new(io::ErrorKind::ConnectionAborted, e.to_string()))?;
        let status = resp.status();
        let body = resp
            .bytes()
            .await
            .map_err(|e| io::Error::new(io::ErrorKind::ConnectionAborted, e.to_string()))?;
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
                .request(reqwest::Method::POST, ATTACH_PATH)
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
    let manifest_raw = remote
        .send(remote.request(reqwest::Method::POST, BASE_COPY_PATH))
        .await
        .map_err(|e| e.to_string())?;
    let _: Manifest = serde_json::from_slice(&manifest_raw)
        .map_err(|e| format!("unreadable base-copy manifest: {e}"))?;
    let handle = tokio::runtime::Handle::current();
    let dest = args.data_dir.clone();
    let rate = args.rate_bytes_per_sec;
    let pulled = tokio::task::spawn_blocking(move || {
        let mut source = HttpSource { remote, handle };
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
        let store = nanobpmn_read_model::ReadStore::open(Some(&dest.join("read-model.sqlite")))
            .map_err(|e| {
                PullError::Io(io::Error::other(format!(
                    "opening the copied read model: {e}"
                )))
            })?;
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
        store
            .backfill_pending_event_waits(engine.state())
            .map_err(backfill)?;
        // The base copy passed its full digest before the store migrated it
        // (`verify_base_copy`, #4397); name what a cross-version history
        // comparison from here on leaves out.
        let coverage = history_coverage_of(&manifest, &dest.join("read-model.sqlite"))
            .map_err(PullError::Io)?;
        basecopy_transfer::finish_recovery(&dest).map_err(PullError::Io)?;
        Ok::<_, PullError>((recovery.total_events.min(manifest.base_position), coverage))
    })
    .await
    .map_err(|e| e.to_string())?;
    pulled.map_err(|e| e.to_string())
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
}

impl HttpSource {
    fn chunk(&self, path: &str, offset: u64) -> io::Result<bytes::Bytes> {
        let req = self
            .remote
            .request(reqwest::Method::GET, FILE_PATH)
            .query(&[("path", path)])
            .query(&[("offset", offset), ("len", CHUNK_MAX)]);
        self.handle.block_on(self.remote.send(req))
    }
}

impl CopySource for HttpSource {
    fn manifest(&mut self) -> io::Result<Manifest> {
        let raw = self.handle.block_on(
            self.remote
                .send(self.remote.request(reqwest::Method::POST, BASE_COPY_PATH)),
        )?;
        serde_json::from_slice(&raw).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    }

    fn read_from(&mut self, path: &str, offset: u64) -> io::Result<Box<dyn Read + Send>> {
        Ok(Box::new(ChunkReader {
            source: HttpSource {
                remote: std::sync::Arc::clone(&self.remote),
                handle: self.handle.clone(),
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
    /// A failed preflight (no registered source, or a refused copy such as
    /// a `local` document store) refuses before anything is deleted, even
    /// when the outbox holds an in-progress marker over live data.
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
            }))
        );
        for bad in [
            "standby",
            "standby attach --source x",
            "standby attach --data-dir d",
            "standby attach --source x --data-dir d --rate-bytes-per-sec fast",
            "standby promote",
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
