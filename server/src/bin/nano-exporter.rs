//! `nano-exporter` — central read-model exporter service (pluggable-exporter
//! epic, issue #133, M2).
//!
//! One (or, later, a small pool of) VM(s) that receive projected read-model
//! event batches from nanobpmn nodes running in `remote`/`tee` exporter mode and
//! write them to a downstream data-lake target (Elasticsearch first, abstracted
//! for Postgres/others next). Centralising projection here removes the per-node
//! read-model disk IOPS from the cluster's hot path — that is the experiment
//! this service exists to enable.
//!
//! Wire protocol (mirrors `remote_sink::HttpBatchTransport`): the node sends
//! `POST {endpoint}` with header `x-nano-partition: <id>` and a body that is a
//! JSON array of engine events (opaque here — we treat each as a raw JSON
//! document, so the service is decoupled from the engine's event schema and
//! keeps working across schema evolution). A 2xx acks the batch; any other
//! status makes the node retry (so a target outage backpressures rather than
//! loses data).
//!
//! Security (issue #2302): the service listens on loopback by default
//! (`NANO_EXPORTER_BIND`, default `127.0.0.1:9700`), refuses to start without a
//! shared secret (`NANO_EXPORTER_SECRET`), rejects any `/ingest` request that
//! does not present it in the `x-nano-exporter-secret` header (401), and caps
//! concurrent ingests (`NANO_EXPORTER_MAX_CONCURRENCY`, default 64; excess
//! requests get 503 so the node retries). The secret travels in clear text on a
//! plain-http listener: terminate TLS in front of a non-loopback bind.
//!
//! History archive (issue #2271): `POST /archive` (same secret, admission and
//! partition header) receives a node's read-model eviction batch as NDJSON,
//! one versioned archive record per line. It answers 2xx only once the target
//! has durably accepted every record, and the node deletes the batch only on
//! that ack (any other status rolls the eviction back and it is retried), so
//! nano-exporter can be the node's archive-then-prune target
//! (`NANOBPMN_HISTORY_ARCHIVE_ENDPOINT`). Each record becomes an ES document
//! with `_id` `p<partition>-<instanceKey>-<fnv64(record)>`: a redelivered
//! identical record dedupes onto itself (a retried batch may arrive twice),
//! while differing snapshots of one instance become separate documents, so
//! readers must pick the latest per `instanceKey`.
//!
//! Readable archive (issue #2678): with `NANO_EXPORTER_ARCHIVE_DIR` set, every
//! archive batch is also written to that directory in the node's own archive
//! format (per-partition manifests and gzip NDJSON segments), and acknowledged
//! only once it is `fsync`ed there (and, when a durable target is configured,
//! accepted by it too). The directory is served read-only, behind the same
//! secret and admission, so nodes can serve cold reads from it:
//! `GET /archive/files` lists the manifest and segment files (`[{"name",
//! "bytes"}]`) and `GET /archive/files/{name}` returns one. Without the
//! directory both answer 501: Elasticsearch documents are not a readable
//! archive.
//!
//! Each archive batch carries the node's archive time in
//! `x-nano-archived-at-ms`; the directory stores that time, not this host's
//! clock, because the node compares it with its own deletion coverage. Only a
//! batch from an older node without the header is stamped with this host's
//! clock (and logged). The time is data, never an order: each batch also
//! carries a durable, strictly increasing per-partition generation in
//! `x-nano-archive-generation`, and a batch not newer than the newest one the
//! directory accepted is rejected with 409 (nothing written, not acknowledged)
//! unless it is an exact retry of that newest batch. A node reserves its
//! writer epoch with `POST /archive/epoch` first, which fences every batch of
//! an older epoch (an earlier owner's request still in flight, #3507), and a
//! retry at a fresh generation of content still current in the directory is
//! not written again (bounded growth during a target outage, #3507). The
//! reservation answer also carries the partition's manifest entry count,
//! measured under the same partition lock after the fence (and fencing batches
//! without a generation too): the node's deletion-coverage boundary, which no
//! earlier writer's delayed append can land past (#3621). When the directory is created empty next to a durable
//! target (Elasticsearch), earlier history may exist only in that target: the
//! directory then records its coverage start (`coverage-start.json`) and the
//! listing reports it in `x-nano-archive-coverage-start-ms`, so a node treats a
//! lookup miss as unavailable (503), not a definitive 404. Deleting the marker
//! (for example after backfilling the directory from Elasticsearch) declares
//! the directory complete.
//!
//! History sink (issue #4595, ADR 0075): with `NANO_EXPORTER_HISTORY_DIR` set,
//! `POST /history/{state,reserve,records,backfill}` take the versioned history
//! stream of each partition into one SQLite database there. Records are applied
//! in order and once, and only the partition's newest leader may send. Without
//! the directory they answer 501. `/ingest` is another stream and is unchanged.
//!
//! Targets are pluggable behind [`RemoteTarget`]:
//! * [`ElasticsearchTarget`] — bulk-appends to an ES index via `_bulk`.
//! * [`StdoutTarget`] — logs batch summaries (and rejects `/archive`: it is not
//!   durable); the default when no ES URL is set,
//!   so the service runs standalone for smoke tests.

use std::sync::Arc;

use axum::Router;
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use nano_server_storage::history_archive::{
    ARCHIVE_GENERATION_HEADER, ARCHIVE_MANIFEST_ENTRIES_HEADER, ARCHIVE_RESERVED_EPOCH_HEADER,
    ARCHIVED_AT_HEADER, ArchiveGeneration, PARTITION_HEADER,
};
use nano_server_storage::remote_sink::{
    EXPORTER_SECRET_HEADER, exporter_secret_ok, validate_exporter_secret,
};
use serde_json::Value;

#[path = "nano-exporter/history.rs"]
mod history;

/// Default concurrent `/ingest` requests admitted before shedding with 503.
const DEFAULT_MAX_CONCURRENCY: usize = 64;

/// Wall-clock deadline for one admitted `/ingest` request (body read plus the
/// target write). A stalled downstream (e.g. a hung Elasticsearch) would
/// otherwise hold its concurrency permit forever and, once every permit is
/// held, shed all later ingests with 503. On expiry the request is answered
/// 503 (the node retries) and the permit is released.
const DEFAULT_REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

/// Shared handler state: the downstream target, the required secret, and the
/// concurrency gate.
#[derive(Clone)]
struct AppState {
    target: Arc<dyn RemoteTarget>,
    /// The readable archive directory (`NANO_EXPORTER_ARCHIVE_DIR`, #2678).
    archive_dir: Option<Arc<ArchiveDir>>,
    /// Where the history stream goes (`NANO_EXPORTER_HISTORY_DIR`, #4595).
    history: Option<Arc<nanobpmn_read_model::sink::SqliteTarget>>,
    secret: Arc<[u8]>,
    gate: Arc<tokio::sync::Semaphore>,
    request_timeout: std::time::Duration,
}

/// Builds the service router. Split from `main` so tests drive it directly.
fn app(state: AppState, max_body: usize) -> Router {
    Router::new()
        .route(
            "/ingest",
            post(ingest).route_layer(middleware::from_fn_with_state(state.clone(), admit)),
        )
        .route(
            "/archive",
            post(archive).route_layer(middleware::from_fn_with_state(state.clone(), admit)),
        )
        .route(
            "/archive/epoch",
            post(archive_epoch).route_layer(middleware::from_fn_with_state(state.clone(), admit)),
        )
        .route(
            "/archive/files",
            get(archive_files).route_layer(middleware::from_fn_with_state(state.clone(), admit)),
        )
        .route(
            "/archive/files/{name}",
            get(archive_file).route_layer(middleware::from_fn_with_state(state.clone(), admit)),
        )
        .merge(
            history::routes().route_layer(middleware::from_fn_with_state(state.clone(), admit)),
        )
        .route("/health", get(|| async { "ok" }))
        .layer(DefaultBodyLimit::max(max_body))
        .with_state(state)
}

/// Default listen address: loopback, so an un-configured service is never
/// reachable off-host (issue #2302).
const DEFAULT_BIND: &str = "127.0.0.1:9700";

/// Startup configuration, parsed from the environment by [`Config::from_lookup`].
/// Split from `main` so the security-critical defaults (loopback bind, required
/// secret) are pinned by tests rather than only by the router tests.
#[derive(Debug)]
struct Config {
    bind: String,
    secret: String,
    max_concurrency: usize,
    max_body: usize,
    archive_dir: Option<std::path::PathBuf>,
    history_dir: Option<std::path::PathBuf>,
}

impl Config {
    /// Parses the config through `lookup` (an env-var reader). Fails closed: a
    /// missing or header-invalid `NANO_EXPORTER_SECRET` is an error.
    fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let bind = lookup("NANO_EXPORTER_BIND").unwrap_or_else(|| DEFAULT_BIND.to_string());
        let secret = lookup("NANO_EXPORTER_SECRET").ok_or_else(|| {
            "nano-exporter: NANO_EXPORTER_SECRET is required (shared with the nodes' NANOBPMN_EXPORTER_SECRET)".to_string()
        })?;
        validate_exporter_secret(&secret)
            .map_err(|e| format!("nano-exporter: NANO_EXPORTER_SECRET invalid: {e}"))?;
        let positive = |k: &str| {
            lookup(k)
                .and_then(|s| s.parse::<usize>().ok())
                .filter(|&n| n > 0)
        };
        let directory = |k: &str| {
            lookup(k)
                .filter(|s| !s.trim().is_empty())
                .map(std::path::PathBuf::from)
        };
        // axum defaults request bodies to 2 MiB; a drained export batch blows
        // past that and returns 413. Raise the limit generously.
        Ok(Self {
            bind,
            secret,
            max_concurrency: positive("NANO_EXPORTER_MAX_CONCURRENCY")
                .unwrap_or(DEFAULT_MAX_CONCURRENCY),
            max_body: positive("NANO_EXPORTER_MAX_BODY_BYTES").unwrap_or(64 * 1024 * 1024),
            archive_dir: directory("NANO_EXPORTER_ARCHIVE_DIR"),
            history_dir: directory("NANO_EXPORTER_HISTORY_DIR"),
        })
    }
}

/// Reported binary name for `--version`.
const EXPORTER_NAME: &str = "nano-exporter";

/// The `--version` line: the same release version the server reports
/// (`NANOBPM_VERSION`, stamped from the tag by `server/build.rs`).
fn version_line() -> String {
    format!("{EXPORTER_NAME} {}", env!("NANOBPM_VERSION"))
}

/// What the command line asks for. The service is configured by environment
/// variables, so any other argument is ignored, as the server does.
#[derive(Debug, PartialEq, Eq)]
enum CliAction {
    Version,
    Help,
    Run,
}

fn cli_action<I: IntoIterator<Item = String>>(args: I) -> CliAction {
    for arg in args {
        match arg.as_str() {
            "-V" | "--version" => return CliAction::Version,
            "-h" | "--help" => return CliAction::Help,
            _ => {}
        }
    }
    CliAction::Run
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    match cli_action(std::env::args().skip(1)) {
        CliAction::Version => {
            println!("{}", version_line());
            return Ok(());
        }
        CliAction::Help => {
            println!(
                "{}\n\nCentral exporter for export-only targets (Elasticsearch).\n\
                 Configured by environment variables (NANO_EXPORTER_SECRET,\n\
                 NANO_EXPORTER_BIND, ...); see docs/nano-exporter.md.\n\n\
                 Options:\n  -V, --version    Print version\n  -h, --help       Print help",
                version_line()
            );
            return Ok(());
        }
        CliAction::Run => {}
    }
    // Post-quantum TLS policy (#2451): an invalid NANOBPMN_TLS_PQ refuses to start.
    if let Err(e) = nano_tls::init_from_env() {
        eprintln!("nano-exporter: {e}");
        std::process::exit(2);
    }
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let Config {
        bind,
        secret,
        max_concurrency,
        max_body,
        archive_dir,
        history_dir,
    } = Config::from_lookup(|k| std::env::var(k).ok())?;
    let target = build_target();
    tracing::info!("nano-exporter: target = {}", target.name());
    let archive_dir = match archive_dir {
        Some(dir) => {
            // Durable creation (parent fsyncs): the directory may be the only
            // copy of batches the node pruned after our 204.
            nano_server_storage::history_archive::create_dir_all_synced(&dir).map_err(|e| {
                format!(
                    "nano-exporter: NANO_EXPORTER_ARCHIVE_DIR {} unusable: {e}",
                    dir.display()
                )
            })?;
            if target.keeps_archive() {
                // The durable target may already hold history this new
                // directory never received: record where its coverage starts.
                let marked = nano_server_storage::history_cold_remote::ensure_coverage_marker(
                    &dir,
                    unix_now_ms(),
                )
                .map_err(|e| {
                    format!(
                        "nano-exporter: NANO_EXPORTER_ARCHIVE_DIR {} coverage marker: {e}",
                        dir.display()
                    )
                })?;
                if let Some(at) = marked {
                    tracing::info!(
                        "nano-exporter: readable archive covers batches archived from {at} (unix ms)"
                    );
                }
            }
            tracing::info!("nano-exporter: readable archive in {}", dir.display());
            Some(Arc::new(ArchiveDir::new(dir)))
        }
        None => None,
    };

    let history = match history_dir {
        Some(dir) => {
            let target = history::open(&dir).map_err(|e| {
                format!(
                    "nano-exporter: NANO_EXPORTER_HISTORY_DIR {} unusable: {e}",
                    dir.display()
                )
            })?;
            tracing::info!("nano-exporter: history in {}", dir.display());
            Some(Arc::new(target))
        }
        None => None,
    };

    let app = app(
        AppState {
            target,
            archive_dir,
            history,
            secret: Arc::from(secret.into_bytes()),
            gate: Arc::new(tokio::sync::Semaphore::new(max_concurrency)),
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
        },
        max_body,
    );

    let listener = tokio::net::TcpListener::bind(&bind)
        .await
        .map_err(|e| format!("nano-exporter: bind {bind} failed: {e}"))?;
    tracing::info!("nano-exporter: listening on {bind}");
    axum::serve(listener, app)
        .await
        .map_err(|e| format!("nano-exporter: server error: {e}"))?;
    Ok(())
}

/// Selects the downstream target from the environment: Elasticsearch when
/// `NANO_EXPORTER_ES_URL` is set, otherwise the stdout logger.
fn build_target() -> Arc<dyn RemoteTarget> {
    match std::env::var("NANO_EXPORTER_ES_URL")
        .ok()
        .filter(|s| !s.is_empty())
    {
        Some(url) => {
            let index = std::env::var("NANO_EXPORTER_ES_INDEX")
                .unwrap_or_else(|_| "nano-events".to_string());
            let archive_index = std::env::var("NANO_EXPORTER_ES_ARCHIVE_INDEX")
                .ok()
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| format!("{index}-history"));
            Arc::new(ElasticsearchTarget::new(url, index, archive_index))
        }
        None => Arc::new(StdoutTarget),
    }
}

/// Admission for `/ingest` and `/archive`, run BEFORE the body is read: rejects a missing or
/// wrong secret (401) and sheds over the concurrency cap (503), holding the
/// permit for the whole request. Running ahead of body extraction means an
/// unauthenticated or over-cap client can never make the service buffer a body,
/// so neither check is bypassed by memory pressure.
async fn admit(State(state): State<AppState>, req: Request, next: Next) -> Response {
    let presented = req
        .headers()
        .get(EXPORTER_SECRET_HEADER)
        .map(|v| v.as_bytes());
    if !exporter_secret_ok(presented, &state.secret) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    // Shed, don't queue: a 503 makes the node retry with backoff.
    let Ok(permit) = state.gate.clone().try_acquire_owned() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    // The permit is shared: blocking tasks (`Work`) and the streamed response
    // body each hold a clone, so it is released only once ALL work for the
    // request has stopped — not when the handler future returns or times out.
    let permit = Work(Arc::new(permit));
    let mut req = req;
    req.extensions_mut().insert(permit.clone());
    // Bound the permit's lifetime: a stalled target must not pin it forever.
    let deadline = tokio::time::Instant::now() + state.request_timeout;
    let path = req.uri().path().to_owned();
    match tokio::time::timeout_at(deadline, next.run(req)).await {
        Ok(resp) => bounded_body(resp, permit, deadline),
        Err(_) => {
            tracing::warn!(
                "nano-exporter: {} exceeded {:?}; shedding with 503",
                path,
                state.request_timeout
            );
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
    }
}

/// A clone of a request's admission permit (see [`admit`]); the permit is
/// returned to the gate when the last clone drops.
#[derive(Clone)]
struct Work(
    #[allow(dead_code, reason = "held for its Drop")] Arc<tokio::sync::OwnedSemaphorePermit>,
);

/// Keeps `permit` and `deadline` attached to `resp`'s body: the body is
/// streamed after the handler returns, so the permit drops only when the body
/// finishes or is dropped, and a body still streaming at `deadline` is cut.
///
/// The deadline is enforced by a supervised producer task, independently of
/// whether the client polls the response: the producer owns the source body
/// and the permit, forwards chunks through a bounded channel, and at
/// `deadline` drops both even if the receiver has stopped reading
/// (backpressure). Outstanding blocking I/O keeps its own `Work` clone, so
/// the permit returns only once that I/O has stopped too.
fn bounded_body(resp: Response, permit: Work, deadline: tokio::time::Instant) -> Response {
    use futures_util::StreamExt;
    let (parts, body) = resp.into_parts();
    let mut data = body.into_data_stream();
    // `Ok(None)` is the explicit clean end. The receiver treats a channel that
    // closes without it (or an error) as a cut body, so no early return of the
    // producer can ever reach the client as a silent, truncated-but-complete EOF.
    let (tx, rx) =
        tokio::sync::mpsc::channel::<Result<Option<axum::body::Bytes>, std::io::Error>>(1);
    tokio::spawn(async move {
        let permit = permit;
        let timed_out = || {
            Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "nano-exporter request deadline",
            ))
        };
        loop {
            let next = tokio::select! {
                n = tokio::time::timeout_at(deadline, data.next()) => n,
                // The client dropped the response: stop now, release the permit.
                () = tx.closed() => return,
            };
            let item = match next {
                Ok(Some(Ok(chunk))) => Ok(Some(chunk)),
                Ok(Some(Err(e))) => Err(std::io::Error::other(e)),
                Ok(None) => Ok(None),
                Err(_) => {
                    // Release before signalling, so a reader seeing the error
                    // observes the permit already returned.
                    drop(data);
                    drop(permit);
                    // Best effort: tell a reading client; never wait for it.
                    let _ = tx.try_send(timed_out());
                    return;
                }
            };
            let last = !matches!(item, Ok(Some(_)));
            match tokio::time::timeout_at(deadline, tx.send(item)).await {
                Ok(Ok(())) if !last => {}
                _ => return,
            }
        }
    });
    let stream = futures_util::stream::unfold(Some(rx), |rx| async move {
        let mut rx = rx?;
        match rx.recv().await {
            Some(Ok(Some(chunk))) => Some((Ok(chunk), Some(rx))),
            Some(Ok(None)) => None,
            Some(Err(e)) => Some((Err(e), None)),
            // Closed without the end marker: the producer was cut (deadline).
            None => Some((
                Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "nano-exporter request deadline",
                )),
                None,
            )),
        }
    });
    Response::from_parts(parts, axum::body::Body::from_stream(stream))
}

/// `POST /ingest` handler (behind [`admit`]): parse the batch and hand it to
/// the target. A target error maps to 503 so the sending node retries
/// (never-drop-a-batch).
async fn ingest(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> StatusCode {
    let target = &state.target;
    let partition = partition_of(&headers);

    let events: Vec<Value> = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(e) => {
            tracing::warn!("nano-exporter: partition {partition} malformed batch: {e}");
            // Malformed body is a permanent error — 400 so the node does not spin
            // retrying an unparseable batch forever.
            return StatusCode::BAD_REQUEST;
        }
    };

    match target.write_batch(partition, &events).await {
        Ok(()) => StatusCode::NO_CONTENT,
        Err(e) => {
            tracing::warn!(
                "nano-exporter: partition {partition} target write failed ({} events): {e}",
                events.len()
            );
            StatusCode::SERVICE_UNAVAILABLE
        }
    }
}

/// The `x-nano-partition` header (`u64::MAX` when absent or malformed).
fn partition_of(headers: &HeaderMap) -> u64 {
    headers
        .get(PARTITION_HEADER)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(u64::MAX)
}

/// `POST /archive` handler (behind [`admit`]): a node's history eviction batch
/// as NDJSON archive records. 204 is the archive acknowledgement — the node
/// deletes the batch only then — so it is returned only once the target has
/// accepted every record. A malformed body is 400 (no retry can fix it; the
/// node keeps the history and keeps reporting the failure), a target failure
/// is 503 (the node rolls back and retries).
async fn archive(
    State(state): State<AppState>,
    work: Option<axum::Extension<Work>>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let partition = partition_of(&headers);
    let archived_at = match archived_at_of(&headers) {
        Ok(at) => at,
        Err(()) => {
            tracing::warn!(
                "nano-exporter: partition {partition} archive batch with a malformed {ARCHIVED_AT_HEADER}"
            );
            return StatusCode::BAD_REQUEST.into_response();
        }
    };
    let Ok(generation) = generation_of(&headers) else {
        tracing::warn!(
            "nano-exporter: partition {partition} archive batch with a malformed {ARCHIVE_GENERATION_HEADER}"
        );
        return StatusCode::BAD_REQUEST.into_response();
    };
    let Ok(proof) = reserved_epoch_of(&headers) else {
        tracing::warn!(
            "nano-exporter: partition {partition} archive batch with a malformed {ARCHIVE_RESERVED_EPOCH_HEADER}"
        );
        return StatusCode::BAD_REQUEST.into_response();
    };
    let records = match parse_archive_records(&body) {
        Ok(r) => r,
        Err(e) => {
            tracing::warn!("nano-exporter: partition {partition} malformed archive batch: {e}");
            return StatusCode::BAD_REQUEST.into_response();
        }
    };
    if let Some(dir) = &state.archive_dir {
        if partition == u64::MAX {
            tracing::warn!("nano-exporter: archive batch without a valid {PARTITION_HEADER}");
            return StatusCode::BAD_REQUEST.into_response();
        }
        let lines: Vec<String> = records.iter().map(Value::to_string).collect();
        let dir = dir.clone();
        let written = tokio::task::spawn_blocking(move || {
            let _work = work; // holds the admission permit until the write ends
            dir.append_proved(partition, &lines, archived_at, generation, proof)
        })
        .await;
        match written {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                tracing::warn!(
                    "nano-exporter: partition {partition} archive directory write failed: {e}"
                );
                return append_error_response(&e);
            }
            Err(e) => {
                tracing::warn!("nano-exporter: partition {partition} archive write task: {e}");
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
        }
        // The directory is the durable copy; a non-durable target adds nothing.
        if !state.target.keeps_archive() {
            return StatusCode::NO_CONTENT.into_response();
        }
    }
    match state.target.write_archive(partition, &records).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(e) => {
            tracing::warn!(
                "nano-exporter: partition {partition} archive write failed ({} records): {e}",
                records.len()
            );
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
    }
}

/// `POST /archive/epoch` handler (behind [`admit`], #3507): reserves a new
/// writer epoch for the partition named in [`PARTITION_HEADER`]. The node
/// calls it before its first archive request as a partition owner, and again
/// after every 409; it then issues its generations in the reserved epoch.
/// Reserving fences every earlier reservation: a request still in flight from
/// an earlier owner of the partition (or an earlier run of this one) carries
/// an older epoch and is rejected with 409, even when its generation is newer
/// than the watermark. The optional [`ARCHIVE_GENERATION_HEADER`] is the
/// node's newest local generation: the reserved epoch is newer than it too,
/// so the node never reuses a generation it issued before. The answer is the
/// epoch as decimal text (200). Without a readable archive directory there is
/// no ordering to fence (501), and the node keeps its local epochs.
///
/// Deletion-coverage handshake (#3621): the answer also carries the
/// partition's manifest entry count in [`ARCHIVE_MANIFEST_ENTRIES_HEADER`],
/// measured under the partition lock that reserved the epoch. An append
/// still running holds that lock (the reservation is then a retryable 503),
/// and every later one of an older epoch, or without a generation, is fenced,
/// so no earlier writer's manifest line can land past the count.
async fn archive_epoch(
    State(state): State<AppState>,
    work: Option<axum::Extension<Work>>,
    headers: HeaderMap,
) -> Response {
    let Some(dir) = &state.archive_dir else {
        return no_readable_archive();
    };
    let partition = partition_of(&headers);
    if partition == u64::MAX {
        tracing::warn!("nano-exporter: epoch reservation without a valid {PARTITION_HEADER}");
        return StatusCode::BAD_REQUEST.into_response();
    }
    let Ok(floor) = generation_of(&headers) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    let proving = headers.contains_key(ARCHIVE_RESERVED_EPOCH_HEADER);
    let dir = dir.clone();
    let reserved = tokio::task::spawn_blocking(move || {
        let _work = work;
        dir.reserve_epoch_proving(partition, floor, proving)
    })
    .await;
    match reserved {
        Ok(Ok((epoch, entries))) => (
            StatusCode::OK,
            [(ARCHIVE_MANIFEST_ENTRIES_HEADER, entries.to_string())],
            epoch.to_string(),
        )
            .into_response(),
        Ok(Err(e)) => {
            tracing::warn!("nano-exporter: partition {partition} epoch reservation failed: {e}");
            append_error_response(&e)
        }
        Err(e) => {
            tracing::warn!("nano-exporter: partition {partition} epoch reservation task: {e}");
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
    }
}

/// The answer for a failed directory append. A supersession is a definite
/// rejection of the batch's generation (409, still not an acknowledgement),
/// carrying the partition's watermark in [`ARCHIVE_GENERATION_HEADER`] so the
/// node moves past it before its retry; every other failure is a retryable 503.
fn append_error_response(e: &AppendError) -> Response {
    match e {
        AppendError::Superseded { seen, .. } => (
            StatusCode::CONFLICT,
            [(ARCHIVE_GENERATION_HEADER, seen.to_string())],
        )
            .into_response(),
        AppendError::Busy | AppendError::Io(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

/// The readable archive directory (#2678): one [`DirArchive`] writer per
/// partition, opened on its first batch and kept (it holds the partition's
/// writer lock, so two exporters cannot share a directory).
///
/// Each partition has its own lock, taken with `try_lock`: the shared map
/// lock is held only to look the partition's slot up, never across I/O, so a
/// stalled partition cannot block another, and an append overlapping one
/// still running on the same partition is rejected ([`AppendError::Busy`],
/// a retryable 503) instead of queuing while it holds an admission permit.
///
/// Batches are ordered by the node's [`ArchiveGeneration`] alone, never by a
/// clock. Each partition keeps a durable watermark: the newest generation it
/// accepted. A batch whose generation is not newer than the watermark
/// ([`AppendError::Superseded`]) is not written, so a delayed older snapshot
/// can never land after and shadow a newer one; nor is it acknowledged (a
/// 409, see [`append_error_response`]), so the node keeps its records and
/// retries at a fresh, newer generation. The one exception is an exact retry
/// of the newest batch (same generation and content digest) this process made
/// durable: it is acknowledged without another write.
///
/// Cross-owner fencing (#3507): each partition also keeps a durable, reserved
/// writer epoch ([`ArchiveDir::reserve_epoch`]). A batch from an older epoch
/// is superseded even when its generation is newer than the watermark, so a
/// request still in flight from an earlier owner cannot land after the new
/// owner reserved its epoch.
///
/// Bounded growth during a downstream outage (#3507): every node retry
/// carries a fresh generation, so the exact-retry rule alone would append the
/// same content again on every retry while Elasticsearch is down. A batch
/// whose content is already durable here and still current (no later write
/// touched any of its instances, see [`Remembered`]) moves the watermark
/// without writing its content again.
///
/// [`DirArchive`]: nano_server_storage::history_archive::DirArchive
struct ArchiveDir {
    dir: std::path::PathBuf,
    writers:
        std::sync::Mutex<std::collections::BTreeMap<u64, Arc<std::sync::Mutex<PartitionSlot>>>>,
    /// Fault injection: simulate a crash at one step of an append.
    #[cfg(test)]
    crash: std::sync::Mutex<Option<CrashPoint>>,
}

/// A step of [`ArchiveDir::append`] a test can crash at.
#[cfg_attr(not(test), allow(dead_code, reason = "constructed only by tests"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CrashPoint {
    /// The watermark is durable, the content is not written.
    Watermark,
    /// Watermark and content are durable, the ack is not sent.
    Content,
    /// A reservation's proof marker is durable, its fence is not (#3621).
    Proof,
}

/// One partition's writer (opened lazily), durable generation watermark and
/// the newest batch made durable by this process.
#[derive(Default)]
struct PartitionSlot {
    /// The durable reserved writer epoch (#3507; 0: none reserved). Batches
    /// from an older epoch are superseded.
    fence: u64,
    /// Whether the writer that reserved `fence` proves it on every append
    /// (#3621, [`ARCHIVE_RESERVED_EPOCH_HEADER`]).
    proof: bool,
    /// Batches this process made durable whose content is still the newest
    /// copy of each of their instances, oldest first, at most
    /// [`MAX_REMEMBERED`] (#3507).
    remembered: std::collections::VecDeque<Remembered>,
    /// Total [`Remembered::weight`] of `remembered`, at most
    /// [`MAX_REMEMBERED`]: the cache bounds retained keys, not batches.
    remembered_weight: usize,
    writer: Option<nano_server_storage::history_archive::DirArchive>,
    /// The durable watermark: the newest generation accepted (persisted
    /// before its content is written).
    newest: Option<ArchiveGeneration>,
    /// `(generation, digest)` of the batch at `newest`, once its content is
    /// durable in this process (`None` after a restart or a failed write): the
    /// only batch an exact retry may be acknowledged against.
    committed: Option<(ArchiveGeneration, [u8; 32])>,
}

/// One durable batch whose content a retry at a fresh generation may reuse
/// instead of writing it again (#3507).
///
/// It is dropped **before** any later write that may touch one of its
/// instances (even one that then fails), so a remembered copy is always the
/// newest physical copy of each of its instances: reusing it can never let a
/// cold read return an older snapshot. A batch with a record without an
/// `instanceKey` (`keys` is `None`) overlaps every batch.
struct Remembered {
    digest: [u8; 32],
    keys: Option<Vec<u64>>,
    /// Whether the stored copy carries the node's archive time (not this
    /// host's clock). A node-stamped batch reuses only a node-stamped copy.
    node_stamped: bool,
}

impl Remembered {
    /// Cache slots this entry is charged: its key count, at least one.
    fn weight(&self) -> usize {
        self.keys.as_ref().map_or(1, |k| k.len().max(1))
    }

    fn overlaps(&self, keys: Option<&std::collections::BTreeSet<u64>>) -> bool {
        match (&self.keys, keys) {
            (Some(mine), Some(theirs)) => mine.iter().any(|k| theirs.contains(k)),
            _ => true,
        }
    }
}

/// Most instance keys (a keyless batch counts as one) a partition remembers
/// for reuse: one node eviction archives at most this many records, so every
/// chunk of a split eviction stays remembered across its retries while the
/// retained keys stay bounded to one eviction's budget.
const MAX_REMEMBERED: usize = nano_server_storage::history_archive::MAX_EVICTION_RECORDS;

/// The instance keys of a batch, or `None` when a line has none.
fn batch_keys(lines: &[String]) -> Option<std::collections::BTreeSet<u64>> {
    lines
        .iter()
        .map(|l| {
            serde_json::from_str::<Value>(l)
                .ok()
                .and_then(|v| v.get("instanceKey").and_then(Value::as_u64))
        })
        .collect()
}

/// Content digest of one batch's lines (length-prefixed, so line boundaries
/// are part of the digest).
fn batch_digest(lines: &[String]) -> [u8; 32] {
    use sha2::Digest;
    let mut h = sha2::Sha256::new();
    for l in lines {
        h.update((l.len() as u64).to_le_bytes());
        h.update(l.as_bytes());
    }
    h.finalize().into()
}

/// What [`ArchiveDir::append`] does with a generation-stamped batch, given
/// the partition's watermark and the newest batch it made durable.
#[derive(Debug, PartialEq, Eq)]
enum Admission {
    /// Newer than the watermark: persist it as the watermark, then write.
    Write,
    /// An exact retry of the newest durable batch: acknowledge, no write.
    Retry,
    /// Not newer than the watermark: reject (409), nothing written.
    Superseded,
}

/// The pure ordering decision for one generation-stamped batch.
/// A batch from an epoch older than the reserved `fence` is superseded
/// whatever its generation (#3507). Once an epoch is reserved, a batch of a
/// newer, unreserved epoch (an older node that issues epochs locally) is
/// superseded too (#3621): only the reserved epoch proves the writer holds
/// the current reservation, so nothing lands past the measured boundary.
fn admit_generation(
    generation: ArchiveGeneration,
    digest: &[u8; 32],
    newest: Option<ArchiveGeneration>,
    committed: Option<&(ArchiveGeneration, [u8; 32])>,
    fence: u64,
) -> Admission {
    if generation.epoch < fence || (fence > 0 && generation.epoch != fence) {
        return Admission::Superseded;
    }
    match newest {
        Some(seen) if generation <= seen => {
            if committed.is_some_and(|(g, d)| *g == generation && d == digest) {
                Admission::Retry
            } else {
                Admission::Superseded
            }
        }
        _ => Admission::Write,
    }
}

/// Why [`ArchiveDir::append`] wrote nothing. Every variant is answered as a
/// retryable failure, never as an acknowledgement.
#[derive(Debug)]
enum AppendError {
    /// Another append on this partition is still running.
    Busy,
    /// The batch's generation is not newer than the watermark (`at <= seen`),
    /// or its epoch is older than the reserved writer epoch (`seen` is then
    /// `<fence>.0` when that is newer than the watermark).
    Superseded {
        at: ArchiveGeneration,
        seen: ArchiveGeneration,
    },
    Io(std::io::Error),
}

impl std::fmt::Display for AppendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Busy => write!(f, "another archive append on this partition is in progress"),
            Self::Superseded { at, seen } => write!(
                f,
                "batch generation {at} is superseded by {seen} \
                 (a delayed request or an older partition owner); not written"
            ),
            Self::Io(e) => write!(f, "{e}"),
        }
    }
}

impl From<std::io::Error> for AppendError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}

impl ArchiveDir {
    fn new(dir: std::path::PathBuf) -> Self {
        Self {
            dir,
            writers: std::sync::Mutex::new(std::collections::BTreeMap::new()),
            #[cfg(test)]
            crash: std::sync::Mutex::new(None),
        }
    }

    #[cfg(test)]
    fn crash_at(&self, point: Option<CrashPoint>) {
        *self.crash.lock().unwrap_or_else(|e| e.into_inner()) = point;
    }

    /// Fault injection: fail as if the process crashed at `point`.
    #[allow(clippy::unused_self, reason = "no-op outside tests")]
    fn maybe_crash(&self, point: CrashPoint) -> Result<(), AppendError> {
        #[cfg(test)]
        if *self.crash.lock().unwrap_or_else(|e| e.into_inner()) == Some(point) {
            return Err(AppendError::Io(std::io::Error::other(format!(
                "injected crash {point:?}"
            ))));
        }
        let _ = point;
        Ok(())
    }

    /// The partition's slot; the map lock is released on return.
    fn slot(&self, partition: u64) -> Arc<std::sync::Mutex<PartitionSlot>> {
        let mut writers = self.writers.lock().unwrap_or_else(|e| e.into_inner());
        Arc::clone(writers.entry(partition).or_default())
    }

    /// Appends one batch to `partition`'s archive, stamped with the node's
    /// archive time `archived_at` (this host's clock only for an older node
    /// that sends none) and ordered by its `generation`; `Ok` once it is
    /// `fsync`ed, and only then. A batch without a generation (an older
    /// node) is written unordered, as before generations existed.
    #[cfg(test)]
    fn append(
        &self,
        partition: u64,
        lines: &[String],
        archived_at: Option<u64>,
        generation: Option<ArchiveGeneration>,
    ) -> Result<(), AppendError> {
        self.append_proved(partition, lines, archived_at, generation, None)
    }

    /// [`Self::append`] carrying the writer's proof of reservation
    /// (`proof`: the reserved epoch it claims, #3621). When the reserved
    /// epoch was reserved by a proving writer, only an append proving that
    /// exact epoch is admitted.
    fn append_proved(
        &self,
        partition: u64,
        lines: &[String],
        archived_at: Option<u64>,
        generation: Option<ArchiveGeneration>,
        proof: Option<u64>,
    ) -> Result<(), AppendError> {
        let slot = self.slot(partition);
        let mut slot = match slot.try_lock() {
            Ok(g) => g,
            Err(std::sync::TryLockError::Poisoned(e)) => e.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => return Err(AppendError::Busy),
        };
        let at = archived_at.unwrap_or_else(|| {
            tracing::warn!(
                "nano-exporter: partition {partition} archive batch without {ARCHIVED_AT_HEADER} \
                 (an older node): stamping it with this host's clock"
            );
            unix_now_ms()
        });
        let slot = &mut *slot;
        self.open_slot(slot, partition)?;
        let keys = batch_keys(lines);
        let digest = batch_digest(lines);
        let node_stamped = archived_at.is_some();
        let Some(generation) = generation else {
            // #3621: once a writer reserved an epoch, a batch without a
            // generation (an older node's request still in flight) is an
            // earlier writer's: fenced like an older epoch, so it cannot land
            // past the deletion-coverage boundary the reservation measured.
            if slot.fence > 0 {
                let fenced = ArchiveGeneration {
                    epoch: slot.fence,
                    seq: 0,
                };
                return Err(AppendError::Superseded {
                    at: fenced,
                    seen: slot.newest.map_or(fenced, |n| n.max(fenced)),
                });
            }
            Self::forget_overlapping(slot, keys.as_ref());
            Self::writer(slot)?.append(lines, at)?;
            return Ok(());
        };
        let unproved = slot.proof && proof != Some(slot.fence);
        match if unproved {
            Admission::Superseded
        } else {
            admit_generation(
                generation,
                &digest,
                slot.newest,
                slot.committed.as_ref(),
                slot.fence,
            )
        } {
            Admission::Retry => return Ok(()),
            Admission::Superseded => {
                let fenced = ArchiveGeneration {
                    epoch: slot.fence,
                    seq: 0,
                };
                return Err(AppendError::Superseded {
                    at: generation,
                    seen: slot.newest.map_or(fenced, |n| n.max(fenced)),
                });
            }
            Admission::Write => {}
        }
        // A retry at a fresh generation of content that is durable here and
        // still current (#3507): move the watermark, reuse the stored copy.
        // Reuse is by digest within the current writer epoch only: a new
        // reservation forgets every remembered copy (`forget_all`), so a new
        // owner always writes under its own coverage. Accepted exception:
        // within one epoch a retry may carry a later archive time than the
        // stored copy (e.g. after the host clock stepped backwards and was
        // corrected) and still reuses it, so the stored copy keeps its
        // earlier time. The batch content is identical and durable, so no
        // data is lost; only its recorded time is not advanced.
        let reusable = slot
            .remembered
            .iter()
            .any(|r| r.digest == digest && r.node_stamped == node_stamped);
        if reusable {
            persist_newest(&self.dir, partition, generation)?;
            slot.newest = Some(generation);
            slot.committed = Some((generation, digest));
            return Ok(());
        }
        // Before the (fallible) write: whatever it leaves behind, no
        // remembered copy of one of these instances is the newest any more.
        Self::forget_overlapping(slot, keys.as_ref());
        // Write-ahead: the watermark is durable before the content, so
        // content is never durable at a generation newer than the durable
        // watermark, and a crash in between cannot let a delayed older
        // batch land after a durable newer one. Fail closed: if it cannot be
        // made durable, nothing is written or acknowledged.
        persist_newest(&self.dir, partition, generation)?;
        slot.newest = Some(generation);
        slot.committed = None;
        self.maybe_crash(CrashPoint::Watermark)?;
        Self::writer(slot)?.append(lines, at)?;
        // A crashed process forgets what it committed.
        self.maybe_crash(CrashPoint::Content)?;
        slot.committed = Some((generation, digest));
        Self::remember(
            slot,
            Remembered {
                digest,
                keys: keys.map(|k| k.into_iter().collect()),
                node_stamped,
            },
        );
        Ok(())
    }

    /// Reserves a new writer epoch for `partition` (#3507): newer than the
    /// reserved epoch, the watermark's epoch and the node's `floor`, and
    /// durable before it is returned. Every batch of an older epoch (or
    /// without a generation) is then superseded. Also returns the manifest's
    /// entry count, measured under the same partition lock once the fence is
    /// durable (#3621): no earlier writer's append can land past it.
    #[cfg(test)]
    fn reserve_epoch(
        &self,
        partition: u64,
        floor: Option<ArchiveGeneration>,
    ) -> Result<(u64, u64), AppendError> {
        self.reserve_epoch_proving(partition, floor, false)
    }

    /// [`Self::reserve_epoch`] by a writer that declares (`proving`) it
    /// proves the reservation on every append (#3621).
    fn reserve_epoch_proving(
        &self,
        partition: u64,
        floor: Option<ArchiveGeneration>,
        proving: bool,
    ) -> Result<(u64, u64), AppendError> {
        let slot = self.slot(partition);
        let mut slot = match slot.try_lock() {
            Ok(g) => g,
            Err(std::sync::TryLockError::Poisoned(e)) => e.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => return Err(AppendError::Busy),
        };
        let slot = &mut *slot;
        self.open_slot(slot, partition)?;
        // The proof requirement is sticky: once a proving writer reserved
        // the current epoch, a later non-proving reservation (an older node)
        // must not lift it, or a delayed legacy request of the new epoch
        // could land past a recorded coverage boundary (#3621). The older
        // node's unproved appends are then fenced until a proving writer
        // takes over again.
        let proving = proving || slot.proof;
        let epoch = next_reserved_epoch(
            slot.fence,
            slot.newest.map(|g| g.epoch),
            floor.map(|g| g.epoch),
        )
        .ok_or_else(|| std::io::Error::other("archive writer epoch exhausted"))?;
        // The proof marker names the epochs it applies to. Before the fence
        // is durable it keeps the current epoch's proof alongside the new
        // one, so a crash in between leaves the old fence still proved (a
        // delayed unproved batch stays fenced) and only an extra entry for
        // an epoch never reserved, which is ignored. Once the fence is
        // durable the marker is narrowed to the new epoch alone. Older
        // exporters ignore the file.
        let proof_path = proof_path(&self.dir, partition);
        let mut proved = Vec::with_capacity(2);
        if slot.proof && slot.fence > 0 {
            proved.push(slot.fence);
        }
        if proving {
            proved.push(epoch);
        }
        persist_text(&self.dir, &proof_path, &proof_text(&proved))?;
        self.maybe_crash(CrashPoint::Proof)?;
        persist_text(
            &self.dir,
            &fence_path(&self.dir, partition),
            &epoch.to_string(),
        )?;
        slot.fence = epoch;
        slot.proof = proving;
        let narrowed: &[u64] = if proving { &[epoch] } else { &[] };
        if narrowed != proved.as_slice() {
            persist_text(&self.dir, &proof_path, &proof_text(narrowed))?;
        }
        // A new writer may run under a different deletion-coverage floor:
        // never let it reuse a copy the previous owner wrote.
        Self::forget_all(slot);
        let entries =
            nano_server_storage::history_cold::manifest_entry_count(&self.dir, partition)?;
        Ok((epoch, entries))
    }

    /// Opens the partition's writer and loads its durable watermark and
    /// reserved epoch, once per process.
    fn open_slot(&self, slot: &mut PartitionSlot, partition: u64) -> Result<(), AppendError> {
        use nano_server_storage::history_archive::{DEFAULT_SEGMENT_BYTES, DirArchive};
        if slot.writer.is_none() {
            let w = DirArchive::open(&self.dir, partition, DEFAULT_SEGMENT_BYTES)?;
            // A restarted exporter still rejects a generation it accepted in
            // an earlier run. A watermark whose content never became durable
            // (a crash in between) only rejects older generations, which are
            // stale anyway: the node retries at a newer one.
            slot.newest = durable_newest(&self.dir, partition)?;
            slot.fence = durable_fence(&self.dir, partition)?;
            slot.proof =
                slot.fence > 0 && durable_proof(&self.dir, partition)?.contains(&slot.fence);
            slot.committed = None;
            Self::forget_all(slot);
            slot.writer = Some(w);
        }
        Ok(())
    }

    fn writer(
        slot: &mut PartitionSlot,
    ) -> Result<&mut nano_server_storage::history_archive::DirArchive, AppendError> {
        slot.writer
            .as_mut()
            .ok_or_else(|| AppendError::Io(std::io::Error::other("archive writer not open")))
    }

    fn forget_overlapping(
        slot: &mut PartitionSlot,
        keys: Option<&std::collections::BTreeSet<u64>>,
    ) {
        slot.remembered.retain(|r| !r.overlaps(keys));
        slot.remembered_weight = slot.remembered.iter().map(Remembered::weight).sum();
    }

    fn forget_all(slot: &mut PartitionSlot) {
        slot.remembered.clear();
        slot.remembered_weight = 0;
    }

    /// Remembers `entry`, evicting the oldest entries until the retained
    /// keys fit [`MAX_REMEMBERED`]; an entry larger than that is not kept.
    fn remember(slot: &mut PartitionSlot, entry: Remembered) {
        let w = entry.weight();
        if w > MAX_REMEMBERED {
            return;
        }
        while slot.remembered_weight.saturating_add(w) > MAX_REMEMBERED {
            match slot.remembered.pop_front() {
                Some(old) => {
                    slot.remembered_weight = slot.remembered_weight.saturating_sub(old.weight())
                }
                None => {
                    slot.remembered_weight = 0;
                    break;
                }
            }
        }
        slot.remembered_weight = slot.remembered_weight.saturating_add(w);
        slot.remembered.push_back(entry);
    }
}

/// The pure epoch reservation (#3507): one past the largest of the reserved
/// epoch, the watermark's epoch and the node's floor; `None` on exhaustion.
fn next_reserved_epoch(fence: u64, newest: Option<u64>, floor: Option<u64>) -> Option<u64> {
    fence
        .max(newest.unwrap_or(0))
        .max(floor.unwrap_or(0))
        .checked_add(1)
}

/// The partition's reserved writer epoch file (#3507), a dotfile like the
/// watermark, so it is never listed or served.
fn fence_path(dir: &std::path::Path, partition: u64) -> std::path::PathBuf {
    dir.join(format!(".archive-epoch-p{partition}"))
}

/// The durable reserved writer epoch (0 when none was ever reserved); an
/// unreadable value fails closed.
fn durable_fence(dir: &std::path::Path, partition: u64) -> std::io::Result<u64> {
    let path = fence_path(dir, partition);
    match std::fs::read_to_string(&path) {
        Ok(t) => t.trim().parse::<u64>().map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("{}: malformed archive writer epoch", path.display()),
            )
        }),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(0),
        Err(e) => Err(e),
    }
}

/// The partition's reservation-proof marker (#3621): the epoch whose
/// reserving writer proves it on every append (0: none). A dotfile, never
/// listed or served.
fn proof_path(dir: &std::path::Path, partition: u64) -> std::path::PathBuf {
    dir.join(format!(".archive-epoch-proof-p{partition}"))
}

/// The durable reservation-proof marker; absent is 0, an unreadable value
/// fails closed.
fn durable_proof(dir: &std::path::Path, partition: u64) -> std::io::Result<Vec<u64>> {
    let path = proof_path(dir, partition);
    match std::fs::read_to_string(&path) {
        Ok(t) => t
            .split_whitespace()
            .map(|e| {
                e.parse::<u64>().map_err(|_| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("{}: malformed archive reservation proof", path.display()),
                    )
                })
            })
            .filter(|e| !matches!(e, Ok(0)))
            .collect(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(e) => Err(e),
    }
}

/// The proof marker's text: the proved epochs, space-separated (`0`: none).
fn proof_text(epochs: &[u64]) -> String {
    if epochs.is_empty() {
        return "0".to_string();
    }
    epochs
        .iter()
        .map(u64::to_string)
        .collect::<Vec<_>>()
        .join(" ")
}

/// A batch's [`ARCHIVE_RESERVED_EPOCH_HEADER`] (#3621); `Err` when present
/// but not a decimal epoch.
fn reserved_epoch_of(headers: &HeaderMap) -> Result<Option<u64>, ()> {
    match headers.get(ARCHIVE_RESERVED_EPOCH_HEADER) {
        None => Ok(None),
        Some(v) => v
            .to_str()
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .map(Some)
            .ok_or(()),
    }
}

/// The partition's generation watermark file. It is a dotfile, so it is never
/// listed or served as an archive file. (An earlier build kept a node-time
/// watermark in `.node-watermark-p<N>`; it is no longer read.)
fn watermark_path(dir: &std::path::Path, partition: u64) -> std::path::PathBuf {
    dir.join(format!(".archive-generation-p{partition}"))
}

/// The durable generation watermark (`None` when none was ever recorded). A
/// small fixed-size read, independent of archive size; an unreadable value
/// fails closed (an error, never an acknowledgement).
fn durable_newest(
    dir: &std::path::Path,
    partition: u64,
) -> std::io::Result<Option<ArchiveGeneration>> {
    let path = watermark_path(dir, partition);
    let text = match std::fs::read_to_string(&path) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    text.trim()
        .parse::<ArchiveGeneration>()
        .map(Some)
        .map_err(|()| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("{}: malformed archive generation watermark", path.display()),
            )
        })
}

/// Durably records `generation` as the watermark (temp file, `fsync`,
/// rename, directory `fsync` on unix) before the batch's content is written.
fn persist_newest(
    dir: &std::path::Path,
    partition: u64,
    generation: ArchiveGeneration,
) -> std::io::Result<()> {
    persist_text(
        dir,
        &watermark_path(dir, partition),
        &generation.to_string(),
    )
}

/// Durably replaces `path` (in `dir`) with `text`: temp file, `fsync`,
/// rename, directory `fsync` on unix.
fn persist_text(dir: &std::path::Path, path: &std::path::Path, text: &str) -> std::io::Result<()> {
    use std::io::Write;
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(".tmp");
    let tmp = std::path::PathBuf::from(tmp);
    {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(text.as_bytes())?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, path)?;
    #[cfg(unix)]
    std::fs::File::open(dir)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

/// This host's clock, unix ms.
fn unix_now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// The node's archive time ([`ARCHIVED_AT_HEADER`]): `Ok(None)` when absent
/// (an older node), `Err` when malformed.
fn archived_at_of(headers: &HeaderMap) -> Result<Option<u64>, ()> {
    match headers.get(ARCHIVED_AT_HEADER) {
        None => Ok(None),
        Some(v) => v
            .to_str()
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .map(Some)
            .ok_or(()),
    }
}

/// The batch's [`ARCHIVE_GENERATION_HEADER`]: `Ok(None)` when absent (an
/// older node), `Err` when malformed.
fn generation_of(headers: &HeaderMap) -> Result<Option<ArchiveGeneration>, ()> {
    match headers.get(ARCHIVE_GENERATION_HEADER) {
        None => Ok(None),
        Some(v) => v.to_str().map_err(|_| ())?.parse().map(Some),
    }
}

/// Answer for a read when no readable archive is kept.
fn no_readable_archive() -> Response {
    (
        StatusCode::NOT_IMPLEMENTED,
        "this nano-exporter keeps no readable archive (set NANO_EXPORTER_ARCHIVE_DIR)",
    )
        .into_response()
}

/// `GET /archive/files` (behind [`admit`]): the readable archive's manifest
/// and segment files with their sizes (#2678).
async fn archive_files(
    State(state): State<AppState>,
    work: Option<axum::Extension<Work>>,
) -> Response {
    let Some(dir) = state.archive_dir.clone() else {
        return no_readable_archive();
    };
    let listed = tokio::task::spawn_blocking(move || {
        let _work = work; // holds the admission permit until the listing ends
        use nano_server_storage::history_cold_remote as remote;
        let files = remote::list_archive_dir(&dir.dir)?;
        Ok::<_, std::io::Error>((files, remote::read_coverage_marker(&dir.dir)?))
    })
    .await;
    match listed {
        Ok(Ok((files, coverage_start))) => {
            let mut resp = axum::Json(files).into_response();
            if let Some(at) = coverage_start {
                resp.headers_mut().insert(
                    nano_server_storage::history_cold_remote::COVERAGE_START_HEADER,
                    axum::http::HeaderValue::from(at),
                );
            }
            resp
        }
        Ok(Err(e)) => {
            tracing::warn!("nano-exporter: archive listing failed: {e}");
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
        Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

/// Open an archive file for serving without following symlinks, and only if
/// it is a regular file (#2678): a name passing the allow-list must not let a
/// symlink (or a FIFO/device) inside the archive directory expose anything
/// else. A refused entry reports `NotFound`, like an absent one.
fn open_archive_file(path: &std::path::Path) -> std::io::Result<std::fs::File> {
    let refused =
        || std::io::Error::new(std::io::ErrorKind::NotFound, "not a regular archive file");
    let mut opts = std::fs::OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    #[cfg(not(unix))]
    if std::fs::symlink_metadata(path)?.file_type().is_symlink() {
        return Err(refused());
    }
    let file = match opts.open(path) {
        Ok(f) => f,
        #[cfg(unix)]
        Err(e) if e.raw_os_error() == Some(libc::ELOOP) => return Err(refused()),
        Err(e) => return Err(e),
    };
    if !file.metadata()?.file_type().is_file() {
        return Err(refused());
    }
    Ok(file)
}

/// `GET /archive/files/{name}` (behind [`admit`]): one manifest or segment
/// file, streamed. Only bare archive file names are served (#2678).
async fn archive_file(
    State(state): State<AppState>,
    work: Option<axum::Extension<Work>>,
    axum::extract::Path(name): axum::extract::Path<String>,
) -> Response {
    let Some(dir) = state.archive_dir.clone() else {
        return no_readable_archive();
    };
    if !nano_server_storage::history_cold_remote::servable_name(&name) {
        return StatusCode::NOT_FOUND.into_response();
    }
    // Every filesystem call runs in a blocking task that owns a `Work` clone,
    // so the admission permit is held until the I/O itself ends, even when
    // the request or body is dropped first.
    let path = dir.dir.join(&name);
    let open_work = work.clone();
    let opened = tokio::task::spawn_blocking(move || {
        let _work = open_work;
        open_archive_file(&path)
    })
    .await;
    let file = match opened {
        Ok(Ok(f)) => f,
        Ok(Err(e)) if e.kind() == std::io::ErrorKind::NotFound => {
            return StatusCode::NOT_FOUND.into_response();
        }
        Ok(Err(e)) => {
            tracing::warn!("nano-exporter: archive file {name} unreadable: {e}");
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
        Err(_) => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
    };
    let chunks = futures_util::stream::unfold(Some(file), move |file| {
        let work = work.clone();
        async move {
            let mut file = file?;
            let read = tokio::task::spawn_blocking(move || {
                use std::io::Read;
                let _work = work;
                let mut buf = vec![0u8; 64 * 1024];
                let n = file.read(&mut buf)?;
                buf.truncate(n);
                Ok::<_, std::io::Error>((buf, file))
            })
            .await;
            match read {
                Ok(Ok((buf, _))) if buf.is_empty() => None,
                Ok(Ok((buf, file))) => Some((Ok(axum::body::Bytes::from(buf)), Some(file))),
                Ok(Err(e)) => Some((Err(e), None)),
                Err(e) => Some((Err(std::io::Error::other(e)), None)),
            }
        }
    });
    Response::new(axum::body::Body::from_stream(chunks))
}

/// Parses an NDJSON archive body: every non-blank line must be a JSON object
/// carrying a numeric `instanceKey` (the required instance identifier;
/// dedup is by full record content, see [`archive_bulk_body`]). One bad line rejects the
/// whole batch, so an ack always covers every record the node sent.
fn parse_archive_records(body: &[u8]) -> Result<Vec<Value>, String> {
    let text = std::str::from_utf8(body).map_err(|e| format!("not UTF-8: {e}"))?;
    let mut records = Vec::new();
    for (i, line) in text.lines().enumerate() {
        if line.trim().is_empty() {
            continue;
        }
        let v: Value = serde_json::from_str(line).map_err(|e| format!("line {}: {e}", i + 1))?;
        if v.get("instanceKey").and_then(Value::as_u64).is_none() {
            return Err(format!("line {}: no numeric instanceKey", i + 1));
        }
        records.push(v);
    }
    Ok(records)
}

/// A downstream sink for projected read-model event batches. Implementations
/// MUST be idempotent-friendly (batches may be re-delivered under the node's
/// at-least-once retry) and MUST return `Err` on a transient failure so the node
/// retries instead of the service silently dropping data.
#[async_trait::async_trait]
trait RemoteTarget: Send + Sync {
    async fn write_batch(&self, partition: u64, events: &[Value]) -> anyhow::Result<()>;
    /// Durably stores a history archive batch (#2271). `Ok` is the archive
    /// acknowledgement the node deletes on, so it MUST mean every record was
    /// accepted. Records may be redelivered and should be stored idempotently.
    async fn write_archive(&self, partition: u64, records: &[Value]) -> anyhow::Result<()>;
    /// Whether [`Self::write_archive`] can durably keep an archive at all.
    fn keeps_archive(&self) -> bool {
        true
    }
    fn name(&self) -> &'static str;
}

/// Bulk-appends events to an Elasticsearch index via the `_bulk` API. Each event
/// becomes one `index` action; the index's own mapping handles the JSON. This is
/// the reference target (mirrors Zeebe/Camunda 8's ES exporter shape).
struct ElasticsearchTarget {
    url: String,
    index: String,
    /// Index for archived history (`NANO_EXPORTER_ES_ARCHIVE_INDEX`, default
    /// `<index>-history`).
    archive_index: String,
    /// Set once the archive index exists with its explicit mapping.
    archive_mapped: std::sync::atomic::AtomicBool,
    client: reqwest::Client,
}

/// Explicit archive-index mapping. `instanceKey` is a full `u64` (partition ids
/// of 4096 and up put it above `i64::MAX`), so it must be `unsigned_long`: ES's dynamic
/// mapping would pick signed `long` and reject those records forever.
fn archive_index_mapping() -> Value {
    serde_json::json!({
        "mappings": {
            // Business ids and variable values are free text: a date-looking first
            // value must not pin a `date` mapping that rejects later ordinary ones.
            "date_detection": false,
            "properties": { "instanceKey": { "type": "unsigned_long" } }
        }
    })
}

impl ElasticsearchTarget {
    fn new(url: String, index: String, archive_index: String) -> Self {
        Self {
            url: url.trim_end_matches('/').to_string(),
            index,
            archive_index,
            archive_mapped: std::sync::atomic::AtomicBool::new(false),
            client: nano_tls::reqwest_client(),
        }
    }

    /// Creates the archive index with [`archive_index_mapping`] before the first
    /// archive write. An index that already exists is accepted as-is (an
    /// operator-managed template or index owns its mapping then).
    async fn ensure_archive_index(&self) -> anyhow::Result<()> {
        use std::sync::atomic::Ordering;
        if self.archive_mapped.load(Ordering::Acquire) {
            return Ok(());
        }
        let resp = self
            .client
            .put(format!("{}/{}", self.url, self.archive_index))
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(archive_index_mapping().to_string())
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;
        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            if !(status == reqwest::StatusCode::BAD_REQUEST
                && text.contains("resource_already_exists_exception"))
            {
                anyhow::bail!("elasticsearch archive index create returned {status}");
            }
        }
        self.archive_mapped.store(true, Ordering::Release);
        Ok(())
    }

    /// POSTs an NDJSON `_bulk` body to `index`, failing on a non-2xx or on any
    /// item-level error so nothing is acknowledged that ES did not accept.
    async fn bulk(&self, index: &str, body: String) -> anyhow::Result<()> {
        let bulk_url = format!("{}/{}/_bulk", self.url, index);
        let resp = self
            .client
            .post(&bulk_url)
            .header(reqwest::header::CONTENT_TYPE, "application/x-ndjson")
            .body(body)
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;
        if !resp.status().is_success() {
            let status = resp.status();
            anyhow::bail!("elasticsearch _bulk returned {status}");
        }
        // ES returns 200 even when individual items error; surface the aggregate
        // `errors` flag so a mapping problem is retried rather than lost.
        check_bulk_response(&resp.text().await.map_err(reqwest::Error::without_url)?)
    }
}

/// Classifies a 2xx `_bulk` response body. Fails closed: only an explicit
/// `"errors": false` is an acknowledgement. `errors: true`, a missing or
/// non-boolean flag, or an unparseable body are all errors, so the archive
/// POST is not acked and the engine never deletes history ES did not store.
fn check_bulk_response(body: &str) -> anyhow::Result<()> {
    let parsed: Value = serde_json::from_str(body)?;
    match parsed.get("errors").and_then(Value::as_bool) {
        Some(false) => Ok(()),
        Some(true) => anyhow::bail!("elasticsearch _bulk reported item-level errors"),
        None => anyhow::bail!("elasticsearch _bulk response lacks a boolean `errors` flag"),
    }
}

/// The ES `_bulk` body for an archive batch: one `index` action per record with
/// a content-qualified `_id` (`p<partition>-<instanceKey>-<fnv64(record)>`).
/// A redelivered identical record overwrites itself (idempotent), while a
/// differing snapshot of the same instance (a terminal instance can still take
/// variable updates between retries) gets its own immutable document, so a
/// stale write completing late can never overwrite an acknowledged one.
/// The digest is key-order independent: records are parsed into
/// `serde_json::Value`, whose maps are sorted (`BTreeMap`; this crate does not
/// enable serde_json's `preserve_order`), so re-serialization is canonical.
fn archive_bulk_body(partition: u64, records: &[Value]) -> anyhow::Result<String> {
    let mut body = String::with_capacity(records.len() * 256);
    for record in records {
        let key = record
            .get("instanceKey")
            .and_then(Value::as_u64)
            .ok_or_else(|| anyhow::anyhow!("archive record without instanceKey"))?;
        let source = serde_json::to_string(record)?;
        let digest = fnv1a64(source.as_bytes());
        let action =
            serde_json::json!({ "index": { "_id": format!("p{partition}-{key}-{digest:016x}") } });
        body.push_str(&action.to_string());
        body.push('\n');
        body.push_str(&source);
        body.push('\n');
    }
    Ok(body)
}

/// FNV-1a 64-bit: a stable (toolchain-independent) content digest for ids.
fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in bytes {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

#[async_trait::async_trait]
impl RemoteTarget for ElasticsearchTarget {
    async fn write_batch(&self, _partition: u64, events: &[Value]) -> anyhow::Result<()> {
        if events.is_empty() {
            return Ok(());
        }
        // Build the NDJSON _bulk body: an action line + a source line per event.
        let mut body = String::with_capacity(events.len() * 128);
        for event in events {
            body.push_str("{\"index\":{}}\n");
            body.push_str(&serde_json::to_string(event)?);
            body.push('\n');
        }
        self.bulk(&self.index, body).await
    }

    async fn write_archive(&self, partition: u64, records: &[Value]) -> anyhow::Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        self.ensure_archive_index().await?;
        self.bulk(&self.archive_index, archive_bulk_body(partition, records)?)
            .await
    }

    fn name(&self) -> &'static str {
        "elasticsearch"
    }
}

/// Logs a one-line summary per batch. Default target for standalone runs / smoke
/// tests when no Elasticsearch URL is configured.
struct StdoutTarget;

#[async_trait::async_trait]
impl RemoteTarget for StdoutTarget {
    async fn write_batch(&self, partition: u64, events: &[Value]) -> anyhow::Result<()> {
        tracing::info!(
            "nano-exporter[stdout]: partition {partition} received {} event(s)",
            events.len()
        );
        Ok(())
    }

    /// The stdout target stores nothing, so it must never acknowledge an
    /// archive batch: a 204 would let the node permanently evict history that
    /// exists nowhere. Rejecting keeps eviction fail-closed.
    async fn write_archive(&self, partition: u64, records: &[Value]) -> anyhow::Result<()> {
        anyhow::bail!(
            "nano-exporter[stdout]: partition {partition}: refusing to archive {} history \
             record(s) — the stdout target is not durable; set NANO_EXPORTER_ES_URL",
            records.len()
        )
    }

    fn keeps_archive(&self) -> bool {
        false
    }
    fn name(&self) -> &'static str {
        "stdout"
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn version_flag_reports_the_release_version() {
        let args = |a: &[&str]| a.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert_eq!(cli_action(args(&["--version"])), CliAction::Version);
        assert_eq!(cli_action(args(&["-V"])), CliAction::Version);
        assert_eq!(cli_action(args(&["-h"])), CliAction::Help);
        assert_eq!(cli_action(args(&[])), CliAction::Run);
        assert_eq!(
            super::version_line(),
            format!("nano-exporter {}", env!("NANOBPM_VERSION"))
        );
    }

    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    use super::*;

    pub(super) fn state(permits: usize) -> AppState {
        AppState {
            target: Arc::new(StdoutTarget),
            archive_dir: None,
            history: None,
            secret: Arc::from(b"s3cret".to_vec()),
            gate: Arc::new(tokio::sync::Semaphore::new(permits)),
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
        }
    }

    fn cfg(vars: &[(&str, &str)]) -> Result<Config, String> {
        let vars: Vec<(String, String)> = vars
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        Config::from_lookup(|k| vars.iter().find(|(n, _)| n == k).map(|(_, v)| v.clone()))
    }

    /// An allowed archive name that is a symlink to a file outside the
    /// archive directory is refused, not followed (#2678).
    #[cfg(unix)]
    #[test]
    fn archive_file_open_refuses_symlinks_and_non_regular_files() {
        let outside = tempfile::tempdir().unwrap();
        let secret = outside.path().join("private");
        std::fs::write(&secret, b"secret").unwrap();
        let dir = tempfile::tempdir().unwrap();
        let link = dir.path().join("manifest-p3.ndjson");
        std::os::unix::fs::symlink(&secret, &link).unwrap();
        let err = open_archive_file(&link).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
        let sub = dir.path().join("manifest-p4.ndjson");
        std::fs::create_dir(&sub).unwrap();
        assert_eq!(
            open_archive_file(&sub).unwrap_err().kind(),
            std::io::ErrorKind::NotFound
        );
        let real = dir.path().join("manifest-p5.ndjson");
        std::fs::write(&real, b"ok").unwrap();
        assert!(open_archive_file(&real).is_ok());
    }

    /// Without NANO_EXPORTER_BIND the service binds loopback only.
    #[test]
    fn default_bind_is_loopback() {
        let c = cfg(&[("NANO_EXPORTER_SECRET", "s3cret")]).unwrap();
        let addr: std::net::SocketAddr = c.bind.parse().unwrap();
        assert!(
            addr.ip().is_loopback(),
            "default bind {addr} must be loopback"
        );
        assert_eq!(c.max_concurrency, DEFAULT_MAX_CONCURRENCY);
    }

    /// Startup fails closed without a secret.
    #[test]
    fn missing_secret_refuses_to_start() {
        let e = cfg(&[("NANO_EXPORTER_BIND", "0.0.0.0:9700")]).unwrap_err();
        assert!(e.contains("NANO_EXPORTER_SECRET is required"), "{e}");
    }

    /// An empty or header-invalid secret is rejected, not accepted as "set".
    #[test]
    fn invalid_secret_refuses_to_start() {
        for bad in ["", "a\nb"] {
            assert!(cfg(&[("NANO_EXPORTER_SECRET", bad)]).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn explicit_bind_and_limits_are_honoured() {
        let c = cfg(&[
            ("NANO_EXPORTER_SECRET", "s3cret"),
            ("NANO_EXPORTER_BIND", "10.0.0.1:1"),
            ("NANO_EXPORTER_MAX_CONCURRENCY", "0"),
            ("NANO_EXPORTER_MAX_BODY_BYTES", "7"),
        ])
        .unwrap();
        assert_eq!(c.bind, "10.0.0.1:1");
        assert_eq!(c.max_concurrency, DEFAULT_MAX_CONCURRENCY);
        assert_eq!(c.max_body, 7);
        assert_eq!(c.archive_dir, None);
        let c = cfg(&[
            ("NANO_EXPORTER_SECRET", "s3cret"),
            ("NANO_EXPORTER_ARCHIVE_DIR", "/var/lib/nano-archive"),
        ])
        .unwrap();
        assert_eq!(
            c.archive_dir.as_deref(),
            Some(std::path::Path::new("/var/lib/nano-archive"))
        );
    }

    /// A target that never completes, standing in for a hung Elasticsearch.
    struct StallTarget;

    #[async_trait::async_trait]
    impl RemoteTarget for StallTarget {
        async fn write_batch(&self, _partition: u64, _events: &[Value]) -> anyhow::Result<()> {
            std::future::pending::<()>().await;
            Ok(())
        }

        async fn write_archive(&self, _partition: u64, _records: &[Value]) -> anyhow::Result<()> {
            std::future::pending::<()>().await;
            Ok(())
        }

        fn name(&self) -> &'static str {
            "stall"
        }
    }

    /// A stalled target must not hold the permit forever: the request times
    /// out with 503 and the permit is released for the next ingest.
    #[tokio::test]
    async fn stalled_target_times_out_and_releases_permit() {
        let gate = Arc::new(tokio::sync::Semaphore::new(1));
        let st = AppState {
            target: Arc::new(StallTarget),
            archive_dir: None,
            history: None,
            secret: Arc::from(b"s3cret".to_vec()),
            gate: gate.clone(),
            request_timeout: std::time::Duration::from_millis(50),
        };
        for _ in 0..2 {
            let req = Request::post("/ingest")
                .header(EXPORTER_SECRET_HEADER, "s3cret")
                .header("x-nano-partition", "1")
                .body(Body::from("[]"))
                .unwrap();
            let status = app(st.clone(), 1024).oneshot(req).await.unwrap().status();
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        }
        assert_eq!(gate.available_permits(), 1);
    }

    async fn post_ingest(state: AppState, secret: Option<&str>) -> StatusCode {
        let mut req = Request::post("/ingest").header("x-nano-partition", "1");
        if let Some(s) = secret {
            req = req.header(EXPORTER_SECRET_HEADER, s);
        }
        app(state, 1024)
            .oneshot(req.body(Body::from("[]")).unwrap())
            .await
            .unwrap()
            .status()
    }

    #[tokio::test]
    async fn ingest_without_secret_is_unauthorized() {
        assert_eq!(post_ingest(state(4), None).await, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn ingest_with_wrong_secret_is_unauthorized() {
        assert_eq!(
            post_ingest(state(4), Some("s3cre")).await,
            StatusCode::UNAUTHORIZED
        );
    }

    #[tokio::test]
    async fn ingest_with_secret_is_accepted() {
        assert_eq!(
            post_ingest(state(4), Some("s3cret")).await,
            StatusCode::NO_CONTENT
        );
    }

    #[tokio::test]
    async fn ingest_over_concurrency_cap_is_shed_with_503() {
        assert_eq!(
            post_ingest(state(0), Some("s3cret")).await,
            StatusCode::SERVICE_UNAVAILABLE
        );
    }

    /// Auth runs before the body is buffered: an unauthenticated oversized
    /// body is rejected 401, never 413 (which would mean it was read).
    #[tokio::test]
    async fn oversized_unauthenticated_body_is_401_not_413() {
        let req = Request::post("/ingest")
            .header("x-nano-partition", "1")
            .body(Body::from(vec![b' '; 4096]))
            .unwrap();
        let status = app(state(4), 1024).oneshot(req).await.unwrap().status();
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }

    /// The concurrency gate also runs before the body is buffered.
    #[tokio::test]
    async fn oversized_over_cap_body_is_503_not_413() {
        let req = Request::post("/ingest")
            .header(EXPORTER_SECRET_HEADER, "s3cret")
            .body(Body::from(vec![b' '; 4096]))
            .unwrap();
        let status = app(state(0), 1024).oneshot(req).await.unwrap().status();
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    }

    /// Sanity: an authenticated oversized body still hits the size limit.
    #[tokio::test]
    async fn oversized_authenticated_body_is_413() {
        let req = Request::post("/ingest")
            .header(EXPORTER_SECRET_HEADER, "s3cret")
            .body(Body::from(vec![b' '; 4096]))
            .unwrap();
        let status = app(state(4), 1024).oneshot(req).await.unwrap().status();
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    }

    /// Records archive writes; fails them while `fail` is set.
    #[derive(Default)]
    struct RecordingTarget {
        fail: std::sync::atomic::AtomicBool,
        archived: std::sync::Mutex<Vec<(u64, Vec<Value>)>>,
    }

    #[async_trait::async_trait]
    impl RemoteTarget for RecordingTarget {
        async fn write_batch(&self, _partition: u64, _events: &[Value]) -> anyhow::Result<()> {
            Ok(())
        }

        async fn write_archive(&self, partition: u64, records: &[Value]) -> anyhow::Result<()> {
            if self.fail.load(std::sync::atomic::Ordering::SeqCst) {
                anyhow::bail!("injected target failure");
            }
            self.archived
                .lock()
                .unwrap()
                .push((partition, records.to_vec()));
            Ok(())
        }

        fn name(&self) -> &'static str {
            "recording"
        }
    }

    async fn post_archive(
        target: Arc<RecordingTarget>,
        secret: Option<&str>,
        body: &str,
    ) -> StatusCode {
        let st = AppState { target, ..state(4) };
        let mut req = Request::post("/archive").header("x-nano-partition", "3");
        if let Some(s) = secret {
            req = req.header(EXPORTER_SECRET_HEADER, s);
        }
        app(st, 1 << 20)
            .oneshot(req.body(Body::from(body.to_string())).unwrap())
            .await
            .unwrap()
            .status()
    }

    const ARCHIVE_BODY: &str =
        "{\"format\":1,\"instanceKey\":11}\n{\"format\":1,\"instanceKey\":12}\n";

    #[tokio::test]
    async fn archive_acks_only_after_the_target_accepted_every_record() {
        let target = Arc::new(RecordingTarget::default());
        assert_eq!(
            post_archive(target.clone(), Some("s3cret"), ARCHIVE_BODY).await,
            StatusCode::NO_CONTENT
        );
        let archived = target.archived.lock().unwrap();
        assert_eq!(archived.len(), 1);
        assert_eq!(archived[0].0, 3);
        assert_eq!(archived[0].1.len(), 2);
    }

    #[tokio::test]
    async fn archive_target_failure_is_not_an_ack() {
        let target = Arc::new(RecordingTarget::default());
        target.fail.store(true, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(
            post_archive(target, Some("s3cret"), ARCHIVE_BODY).await,
            StatusCode::SERVICE_UNAVAILABLE
        );
    }

    #[tokio::test]
    async fn archive_requires_the_secret() {
        let target = Arc::new(RecordingTarget::default());
        assert_eq!(
            post_archive(target.clone(), None, ARCHIVE_BODY).await,
            StatusCode::UNAUTHORIZED
        );
        assert!(target.archived.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn malformed_archive_batch_is_rejected_whole() {
        let target = Arc::new(RecordingTarget::default());
        for body in ["{\"instanceKey\":1}\nnot json\n", "{\"noKey\":1}\n"] {
            assert_eq!(
                post_archive(target.clone(), Some("s3cret"), body).await,
                StatusCode::BAD_REQUEST,
                "{body:?}"
            );
        }
        assert!(target.archived.lock().unwrap().is_empty());
    }

    #[test]
    fn bulk_response_acks_only_an_explicit_errors_false() {
        assert!(check_bulk_response(r#"{"took":3,"errors":false,"items":[]}"#).is_ok());
        let item_error = r#"{"took":3,"errors":true,"items":[{"index":{"status":400,"error":{"type":"mapper_parsing_exception"}}}]}"#;
        for bad in [
            item_error,
            r#"{"took":3}"#,
            r#"{"errors":"false"}"#,
            "not json",
            "",
        ] {
            assert!(check_bulk_response(bad).is_err(), "must not ack: {bad:?}");
        }
    }

    #[test]
    fn archive_index_maps_instance_key_as_unsigned_long() {
        let m = archive_index_mapping();
        assert_eq!(
            m["mappings"]["properties"]["instanceKey"]["type"],
            "unsigned_long"
        );
        assert_eq!(m["mappings"]["date_detection"], false);
        // A high-partition key (> i64::MAX) parses and gets an id.
        let big = (4096u64 << 51) | 7;
        assert!(big > i64::MAX as u64);
        let recs =
            parse_archive_records(format!("{{\"instanceKey\":{big}}}\n").as_bytes()).unwrap();
        let body = archive_bulk_body(4096, &recs).unwrap();
        assert!(body.contains(&format!("p4096-{big}-")));
    }

    #[test]
    fn archive_bulk_body_uses_deterministic_ids_for_idempotent_redelivery() {
        let records = parse_archive_records(ARCHIVE_BODY.as_bytes()).unwrap();
        let body = archive_bulk_body(3, &records).unwrap();
        let lines: Vec<Value> = body
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 4);
        let id0 = lines[0]["index"]["_id"].as_str().unwrap().to_string();
        assert!(id0.starts_with("p3-11-"), "{id0}");
        assert_eq!(lines[1]["instanceKey"], 11);
        assert!(
            lines[2]["index"]["_id"]
                .as_str()
                .unwrap()
                .starts_with("p3-12-")
        );
        // Same batch again yields the same ids: a retry overwrites, never duplicates.
        assert_eq!(archive_bulk_body(3, &records).unwrap(), body);
    }

    #[test]
    fn differing_snapshots_of_one_instance_never_share_an_archive_id() {
        // An older snapshot completing after a newer one must not overwrite it.
        let old = parse_archive_records(b"{\"format\":1,\"instanceKey\":11,\"v\":1}\n").unwrap();
        let new = parse_archive_records(b"{\"format\":1,\"instanceKey\":11,\"v\":2}\n").unwrap();
        let id = |r: &[Value]| {
            let b = archive_bulk_body(3, r).unwrap();
            let first: Value = serde_json::from_str(b.lines().next().unwrap()).unwrap();
            first["index"]["_id"].as_str().unwrap().to_string()
        };
        assert_ne!(id(&old), id(&new));
    }

    #[tokio::test]
    async fn stdout_target_never_acknowledges_an_archive() {
        let records = parse_archive_records(ARCHIVE_BODY.as_bytes()).unwrap();
        assert!(StdoutTarget.write_archive(3, &records).await.is_err());
    }

    const READABLE_BODY: &str = concat!(
        "{\"format\":1,\"instanceKey\":11,\"tables\":{\"process_instances\":[{\"key\":11,\"state\":1}]}}\n",
        "{\"format\":1,\"instanceKey\":12,\"tables\":{\"process_instances\":[{\"key\":12,\"state\":1}]}}\n",
    );

    fn readable_state(dir: &std::path::Path) -> AppState {
        AppState {
            archive_dir: Some(Arc::new(ArchiveDir::new(dir.to_path_buf()))),
            ..state(4)
        }
    }

    async fn send(st: AppState, req: Request<Body>) -> (StatusCode, Vec<u8>) {
        let resp = app(st, 1 << 20).oneshot(req).await.unwrap();
        let status = resp.status();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap()
            .to_vec();
        (status, body)
    }

    fn get(path: &str, secret: Option<&str>) -> Request<Body> {
        let mut req = Request::get(path);
        if let Some(s) = secret {
            req = req.header(EXPORTER_SECRET_HEADER, s);
        }
        req.body(Body::empty()).unwrap()
    }

    /// #2678: with a readable archive directory, an archive batch is kept
    /// in the node's archive format and served back read-only (even with the
    /// non-durable stdout target, the directory being the durable copy).
    #[tokio::test]
    async fn a_readable_archive_is_written_and_served() {
        let dir = tempfile::tempdir().unwrap();
        let st = readable_state(dir.path());
        let post = Request::post("/archive")
            .header("x-nano-partition", "3")
            .header(EXPORTER_SECRET_HEADER, "s3cret")
            .body(Body::from(READABLE_BODY))
            .unwrap();
        assert_eq!(send(st.clone(), post).await.0, StatusCode::NO_CONTENT);
        let (status, body) = send(st.clone(), get("/archive/files", Some("s3cret"))).await;
        assert_eq!(status, StatusCode::OK);
        let files: Vec<nano_server_storage::history_cold_remote::ListedFile> =
            serde_json::from_slice(&body).unwrap();
        assert!(
            files.iter().any(|f| f.name == "manifest-p3.ndjson"),
            "{files:?}"
        );
        let seg = files
            .iter()
            .find(|f| f.name.starts_with("history-p3-"))
            .unwrap();
        let (status, bytes) = send(
            st.clone(),
            get(&format!("/archive/files/{}", seg.name), Some("s3cret")),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(bytes, std::fs::read(dir.path().join(&seg.name)).unwrap());
        // Reads need the secret, and only archive files are ever served.
        assert_eq!(
            send(st.clone(), get("/archive/files", None)).await.0,
            StatusCode::UNAUTHORIZED
        );
        std::fs::write(dir.path().join("other.txt"), b"x").unwrap();
        for name in ["other.txt", "..%2Fother.txt", ".lock-p3"] {
            assert_eq!(
                send(
                    st.clone(),
                    get(&format!("/archive/files/{name}"), Some("s3cret"))
                )
                .await
                .0,
                StatusCode::NOT_FOUND,
                "{name}"
            );
        }
        // A batch for no partition cannot be filed.
        let post = Request::post("/archive")
            .header(EXPORTER_SECRET_HEADER, "s3cret")
            .body(Body::from(READABLE_BODY))
            .unwrap();
        assert_eq!(send(st, post).await.0, StatusCode::BAD_REQUEST);
    }

    /// A streamed file download keeps its admission permit until the body is
    /// finished or dropped (not merely until the handler returns), and a
    /// body still streaming at the request deadline is cut.
    #[tokio::test]
    async fn a_streamed_download_holds_its_permit_until_the_body_ends() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("manifest-p3.ndjson"), b"{}\n").unwrap();
        let gate = Arc::new(tokio::sync::Semaphore::new(1));
        let st = AppState {
            gate: gate.clone(),
            ..readable_state(dir.path())
        };
        let resp = app(st.clone(), 1 << 20)
            .oneshot(get("/archive/files/manifest-p3.ndjson", Some("s3cret")))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            gate.available_permits(),
            0,
            "permit released before the body"
        );
        assert_eq!(
            send(st.clone(), get("/archive/files", Some("s3cret")))
                .await
                .0,
            StatusCode::SERVICE_UNAVAILABLE
        );
        drop(resp);
        // The producer task notices the dropped receiver and releases the permit.
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(5), gate.acquire())
                .await
                .is_ok(),
            "permit not released after the body was dropped"
        );

        // Deadline: a body that never ends is cut at the request timeout.
        let gate = Arc::new(tokio::sync::Semaphore::new(1));
        let pending = axum::body::Body::from_stream(futures_util::stream::pending::<
            Result<axum::body::Bytes, std::io::Error>,
        >());
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(50);
        let permit = Work(Arc::new(gate.clone().try_acquire_owned().unwrap()));
        let resp = bounded_body(Response::new(pending), permit, deadline);
        assert!(
            axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .is_err()
        );
        assert_eq!(gate.available_permits(), 1);

        // Deadline without polling: an endless body the client never reads
        // (backpressure) must still release the permit at the deadline.
        let gate = Arc::new(tokio::sync::Semaphore::new(1));
        let endless = axum::body::Body::from_stream(futures_util::stream::repeat_with(|| {
            Ok::<_, std::io::Error>(axum::body::Bytes::from_static(b"x"))
        }));
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(50);
        let permit = Work(Arc::new(gate.clone().try_acquire_owned().unwrap()));
        let resp = bounded_body(Response::new(endless), permit, deadline);
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert_eq!(
            gate.available_permits(),
            1,
            "an unconsumed response outlived its deadline"
        );
        drop(resp);

        // Deadline while blocked on a slow reader: the body must end in an
        // error, never a clean (truncated-but-complete-looking) EOF.
        let gate = Arc::new(tokio::sync::Semaphore::new(1));
        let endless = axum::body::Body::from_stream(futures_util::stream::repeat_with(|| {
            Ok::<_, std::io::Error>(axum::body::Bytes::from_static(b"x"))
        }));
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(50);
        let permit = Work(Arc::new(gate.clone().try_acquire_owned().unwrap()));
        let resp = bounded_body(Response::new(endless), permit, deadline);
        use futures_util::StreamExt;
        let mut body = resp.into_body().into_data_stream();
        let mut saw_err = false;
        while let Some(frame) = body.next().await {
            if frame.is_err() {
                saw_err = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(saw_err, "a body cut at the deadline ended as a clean EOF");
        // A body that ends normally still ends cleanly.
        let gate = Arc::new(tokio::sync::Semaphore::new(1));
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        let permit = Work(Arc::new(gate.clone().try_acquire_owned().unwrap()));
        let resp = bounded_body(
            Response::new(axum::body::Body::from("ok")),
            permit,
            deadline,
        );
        assert_eq!(
            &axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap()[..],
            b"ok"
        );
    }

    /// Without a readable archive directory the read endpoints say so (501),
    /// which a node reports as an unavailable archive.
    #[tokio::test]
    async fn without_a_readable_archive_reads_are_not_implemented() {
        assert_eq!(
            send(state(4), get("/archive/files", Some("s3cret")))
                .await
                .0,
            StatusCode::NOT_IMPLEMENTED
        );
        assert_eq!(
            send(
                state(4),
                get("/archive/files/manifest-p3.ndjson", Some("s3cret"))
            )
            .await
            .0,
            StatusCode::NOT_IMPLEMENTED
        );
    }

    /// End to end (#2678): a node's bounded cold read finds an instance
    /// archived through this service, over HTTP.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_node_cold_read_finds_an_instance_archived_through_the_exporter() {
        use nano_server_storage::history_cold::{
            ColdArchive, ColdBudget, ExporterSource, find_instance_in,
        };
        let dir = tempfile::tempdir().unwrap();
        let st = readable_state(dir.path());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(axum::serve(listener, app(st, 1 << 20)).into_future());
        let mut archive = nano_server_storage::history_archive::ExporterArchive::new(
            format!("http://{addr}/archive"),
            Some("s3cret".to_string()),
            3,
            std::time::Duration::from_secs(10),
            nano_server_storage::history_archive::GenerationSource::open(
                &dir.path().join(".node-epoch"),
            )
            .unwrap(),
        )
        .unwrap();
        let source = ColdArchive::Exporter(ExporterSource {
            endpoint: format!("http://{addr}/archive"),
            secret: Some("s3cret".to_string()),
        });
        let (found, coverage) = tokio::task::spawn_blocking(move || {
            let lines: Vec<String> = READABLE_BODY.lines().map(str::to_string).collect();
            // A node clock far behind this host's (clock skew, #2678).
            archive.append(&lines, NODE_MS).unwrap();
            find_instance_in(&source, &|_| true, 12, &ColdBudget::default())
        })
        .await
        .unwrap();
        assert!(coverage.complete(), "{coverage:?}");
        assert!(coverage.definitive_miss(), "{coverage:?}");
        let (rec, at) = found.unwrap();
        assert_eq!(rec.instance_key, 12);
        assert!(at.segment.starts_with("history-p3-"));
        // The node's archive time is stored, not this host's clock.
        assert_eq!(at.archived_at_ms, NODE_MS);
    }

    const NODE_MS: u64 = 1_600_000_000_123;

    fn archive_post(at: Option<&str>) -> Request<Body> {
        let mut req = Request::post("/archive")
            .header("x-nano-partition", "3")
            .header(EXPORTER_SECRET_HEADER, "s3cret");
        if let Some(at) = at {
            req = req.header(ARCHIVED_AT_HEADER, at);
        }
        req.body(Body::from(READABLE_BODY)).unwrap()
    }

    fn manifest_times(dir: &std::path::Path) -> Vec<u64> {
        std::fs::read_to_string(dir.join("manifest-p3.ndjson"))
            .unwrap()
            .lines()
            .map(|l| {
                serde_json::from_str::<Value>(l).unwrap()["archivedAtMs"]
                    .as_u64()
                    .unwrap()
            })
            .collect()
    }

    /// #2678: the node's archive time is the source of truth; only an older
    /// node without the header gets this host's clock, and a malformed one
    /// is rejected rather than guessed.
    #[tokio::test]
    async fn the_archive_dir_stores_the_node_archive_time() {
        let dir = tempfile::tempdir().unwrap();
        let st = readable_state(dir.path());
        let sent = NODE_MS.to_string();
        assert_eq!(
            send(st.clone(), archive_post(Some(&sent))).await.0,
            StatusCode::NO_CONTENT
        );
        assert_eq!(manifest_times(dir.path()), vec![NODE_MS]);
        let before = unix_now_ms();
        let mut legacy = archive_post(None);
        *legacy.body_mut() = Body::from("{\"format\":1,\"instanceKey\":13}\n");
        assert_eq!(send(st.clone(), legacy).await.0, StatusCode::NO_CONTENT);
        let times = manifest_times(dir.path());
        assert_eq!(times.len(), 2);
        assert!(times[1] >= before, "{times:?}");
        for bad in ["soon", "-1", ""] {
            assert_eq!(
                send(st.clone(), archive_post(Some(bad))).await.0,
                StatusCode::BAD_REQUEST,
                "{bad:?}"
            );
        }
        assert_eq!(manifest_times(dir.path()).len(), 2);
    }

    fn g(epoch: u64, seq: u64) -> Option<ArchiveGeneration> {
        Some(ArchiveGeneration { epoch, seq })
    }

    fn post_gen(at: &str, generation: Option<&str>) -> Request<Body> {
        let mut req = archive_post(Some(at));
        if let Some(gen_) = generation {
            req.headers_mut()
                .insert(ARCHIVE_GENERATION_HEADER, gen_.parse().unwrap());
        }
        req
    }

    /// #2678: a superseded generation is a definite 409 carrying the
    /// watermark (so the node moves past it), never a retryable 503 and
    /// never an acknowledgement.
    #[test]
    fn a_superseded_append_is_a_conflict_carrying_the_watermark() {
        let sup = AppendError::Superseded {
            at: ArchiveGeneration { epoch: 1, seq: 1 },
            seen: ArchiveGeneration { epoch: 2, seq: 7 },
        };
        let r = append_error_response(&sup);
        assert_eq!(r.status(), StatusCode::CONFLICT);
        assert_eq!(r.headers()[ARCHIVE_GENERATION_HEADER], "2.7");
        assert_eq!(
            append_error_response(&AppendError::Busy).status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            append_error_response(&AppendError::Io(std::io::Error::other("x"))).status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
    }

    /// #2678: the ordering decision, exhaustively over small generations:
    /// write iff strictly newer than the watermark; otherwise acknowledge
    /// only an exact (generation, digest) retry of the committed batch.
    #[test]
    fn admit_generation_writes_only_newer_and_acks_only_exact_retries() {
        let (d1, d2) = ([1u8; 32], [2u8; 32]);
        for e in 0..3 {
            for q in 0..3 {
                let gen_ = ArchiveGeneration { epoch: e, seq: q };
                assert_eq!(admit_generation(gen_, &d1, None, None, 0), Admission::Write);
                for we in 0..3 {
                    for wq in 0..3 {
                        let seen = ArchiveGeneration { epoch: we, seq: wq };
                        for committed in [None, Some((seen, d1)), Some((seen, d2))] {
                            let got =
                                admit_generation(gen_, &d1, Some(seen), committed.as_ref(), 0);
                            let want = if gen_ > seen {
                                Admission::Write
                            } else if committed == Some((gen_, d1)) {
                                Admission::Retry
                            } else {
                                Admission::Superseded
                            };
                            assert_eq!(got, want, "{gen_} vs {seen} {committed:?}");
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn a_superseded_older_generation_never_lands_after_a_newer_one() {
        let dir = tempfile::tempdir().unwrap();
        let ad = ArchiveDir::new(dir.path().to_path_buf());
        let line = vec![serde_json::json!({"instanceKey": 1}).to_string()];
        let other = vec![serde_json::json!({"instanceKey": 2}).to_string()];
        ad.append(3, &line, Some(NODE_MS), g(1, 2)).unwrap();
        // Order is the generation's alone: a later node time does not help.
        assert!(matches!(
            ad.append(3, &other, Some(NODE_MS + 99), g(1, 1)),
            Err(AppendError::Superseded { seen, .. }) if Some(seen) == g(1, 2)
        ));
        // An exact retry of the newest batch is acknowledged without a write;
        // the same generation with other content is not.
        ad.append(3, &line, Some(NODE_MS), g(1, 2)).unwrap();
        assert!(matches!(
            ad.append(3, &other, Some(NODE_MS), g(1, 2)),
            Err(AppendError::Superseded { .. })
        ));
        assert_eq!(manifest_times(dir.path()), vec![NODE_MS]);
        // A newer generation is written even at an older node time.
        ad.append(3, &other, Some(NODE_MS - 50), g(2, 1)).unwrap();
        assert_eq!(manifest_times(dir.path()), vec![NODE_MS, NODE_MS - 50]);
        // An exact retry of an older batch is no longer the newest: rejected.
        assert!(matches!(
            ad.append(3, &line, Some(NODE_MS), g(1, 2)),
            Err(AppendError::Superseded { .. })
        ));
        assert_eq!(durable_newest(dir.path(), 3).unwrap(), g(2, 1));
        // The watermark survives an exporter restart; what this process
        // committed does not, so even an exact retry is then rejected (the
        // node retries at a newer generation: a duplicate, never a loss).
        drop(ad);
        let ad = ArchiveDir::new(dir.path().to_path_buf());
        assert!(matches!(
            ad.append(3, &other, Some(NODE_MS), g(2, 1)),
            Err(AppendError::Superseded { seen, .. }) if Some(seen) == g(2, 1)
        ));
        ad.append(3, &other, Some(NODE_MS), g(3, 1)).unwrap();
        assert_eq!(manifest_times(dir.path()).len(), 3);
    }

    /// #3468: a node retrying one eviction during a long downstream outage
    /// sends the identical batch at a fresh generation (and node time) each
    /// time. The directory already holds it durably, so only the watermark
    /// advances: the archive does not grow one copy per retry. Any other
    /// content, or a restart (which forgets what was committed), still writes.
    #[test]
    fn identical_retries_at_newer_generations_do_not_grow_the_archive() {
        let dir = tempfile::tempdir().unwrap();
        let ad = ArchiveDir::new(dir.path().to_path_buf());
        let line = vec![serde_json::json!({"instanceKey": 1}).to_string()];
        let other = vec![serde_json::json!({"instanceKey": 2}).to_string()];
        ad.append(3, &line, Some(NODE_MS), g(1, 1)).unwrap();
        for seq in 2..50 {
            ad.append(3, &line, Some(NODE_MS + seq), g(1, seq)).unwrap();
        }
        assert_eq!(manifest_times(dir.path()), vec![NODE_MS]);
        // The watermark still advanced: an older generation is superseded,
        // and an exact retry of the newest generation is acknowledged.
        assert_eq!(durable_newest(dir.path(), 3).unwrap(), g(1, 49));
        assert!(matches!(
            ad.append(3, &line, Some(NODE_MS), g(1, 48)),
            Err(AppendError::Superseded { .. })
        ));
        ad.append(3, &line, Some(NODE_MS), g(1, 49)).unwrap();
        // Other content at a newer generation is written.
        ad.append(3, &other, Some(NODE_MS + 60), g(1, 60)).unwrap();
        assert_eq!(manifest_times(dir.path()), vec![NODE_MS, NODE_MS + 60]);
        // After a restart nothing is known to be committed: written again.
        drop(ad);
        let ad = ArchiveDir::new(dir.path().to_path_buf());
        ad.append(3, &other, Some(NODE_MS + 70), g(1, 70)).unwrap();
        ad.append(3, &other, Some(NODE_MS + 71), g(1, 71)).unwrap();
        assert_eq!(
            manifest_times(dir.path()),
            vec![NODE_MS, NODE_MS + 60, NODE_MS + 70]
        );
    }

    /// #3468: a copy stamped with this host's clock (no node time) is never
    /// reused for a request carrying node time, nor vice versa.
    #[test]
    fn advance_requires_matching_timestamp_provenance() {
        let dir = tempfile::tempdir().unwrap();
        let ad = ArchiveDir::new(dir.path().to_path_buf());
        let line = vec![serde_json::json!({"instanceKey": 1}).to_string()];
        ad.append(3, &line, None, g(1, 1)).unwrap();
        ad.append(3, &line, Some(NODE_MS + 2), g(1, 2)).unwrap();
        assert!(manifest_times(dir.path()).contains(&(NODE_MS + 2)));
        assert_eq!(manifest_times(dir.path()).len(), 2);
        ad.append(3, &line, None, g(1, 3)).unwrap();
        assert_eq!(manifest_times(dir.path()).len(), 3);
    }

    /// #3468: A@g1 -> unordered B -> A@g2 rewrites A, so a cold read returns
    /// the acknowledged A rather than B.
    #[test]
    fn legacy_append_clears_commitment() {
        let dir = tempfile::tempdir().unwrap();
        let ad = ArchiveDir::new(dir.path().to_path_buf());
        let a = vec![serde_json::json!({"instanceKey": 1, "v": "a"}).to_string()];
        let b = vec![serde_json::json!({"instanceKey": 1, "v": "b"}).to_string()];
        ad.append(3, &a, Some(NODE_MS), g(1, 1)).unwrap();
        ad.append(3, &b, Some(NODE_MS + 1), None).unwrap();
        ad.append(3, &a, Some(NODE_MS + 2), g(1, 2)).unwrap();
        assert_eq!(
            manifest_times(dir.path()),
            vec![NODE_MS, NODE_MS + 1, NODE_MS + 2]
        );
    }

    /// #3468: a split eviction (chunks A then B) whose B keeps failing is
    /// resent A, B on every retry; both chunks are reused, so the archive
    /// does not grow per retry. A later write overlapping A's keys
    /// invalidates A (a cold read now returns the newer copy), so A is
    /// written again.
    #[test]
    fn split_eviction_retries_do_not_grow_the_archive() {
        let dir = tempfile::tempdir().unwrap();
        let ad = ArchiveDir::new(dir.path().to_path_buf());
        let a = vec![serde_json::json!({"instanceKey": 1}).to_string()];
        let b = vec![serde_json::json!({"instanceKey": 2}).to_string()];
        ad.append(3, &a, Some(NODE_MS), g(1, 1)).unwrap();
        ad.append(3, &b, Some(NODE_MS), g(1, 2)).unwrap();
        for seq in 1..20 {
            ad.append(3, &a, Some(NODE_MS + seq), g(1, 2 * seq + 1))
                .unwrap();
            ad.append(3, &b, Some(NODE_MS + seq), g(1, 2 * seq + 2))
                .unwrap();
        }
        assert_eq!(manifest_times(dir.path()), vec![NODE_MS, NODE_MS]);
        let a2 = vec![serde_json::json!({"instanceKey": 1, "v": 2}).to_string()];
        ad.append(3, &a2, Some(NODE_MS + 50), g(1, 50)).unwrap();
        ad.append(3, &a, Some(NODE_MS + 51), g(1, 51)).unwrap();
        ad.append(3, &b, Some(NODE_MS + 52), g(1, 52)).unwrap();
        assert_eq!(
            manifest_times(dir.path()),
            vec![NODE_MS, NODE_MS, NODE_MS + 50, NODE_MS + 51]
        );
    }

    /// #3468: a split eviction of more chunks than the old 16-entry cache,
    /// retried in full through a persistent downstream failure, never
    /// rewrites an earlier chunk.
    #[test]
    fn large_split_eviction_retries_never_rewrite_earlier_chunks() {
        const CHUNKS: u64 = 40;
        let dir = tempfile::tempdir().unwrap();
        let ad = ArchiveDir::new(dir.path().to_path_buf());
        let chunk = |k: u64| vec![serde_json::json!({"instanceKey": k}).to_string()];
        let mut seq = 0;
        for _retry in 0..5 {
            for k in 0..CHUNKS {
                seq += 1;
                ad.append(3, &chunk(k), Some(NODE_MS), g(1, seq)).unwrap();
            }
        }
        assert_eq!(manifest_times(dir.path()).len(), CHUNKS as usize);
    }

    /// #2678 durability (crash-ordering): a crash at each point of the
    /// acknowledgement protocol, then recovery. Whatever the crash point, no
    /// acknowledged record is lost, the node's retry (at a fresh, newer
    /// generation) is accepted, and a delayed older snapshot of the same
    /// instance never lands after (and so shadows) a newer one.
    #[test]
    fn a_crash_at_any_ack_step_loses_nothing_and_never_lets_an_older_snapshot_win() {
        for point in [CrashPoint::Watermark, CrashPoint::Content] {
            let dir = tempfile::tempdir().unwrap();
            let snap = |v: &str| {
                vec![serde_json::json!({"format": 1, "instanceKey": 1, "v": v, "tables": {"process_instances": [{"key": 1, "state": 1}]}}).to_string()]
            };
            let ad = ArchiveDir::new(dir.path().to_path_buf());
            ad.append(3, &snap("acked"), Some(NODE_MS), g(1, 1))
                .unwrap();
            ad.crash_at(Some(point));
            assert!(
                ad.append(3, &snap("newest"), Some(NODE_MS + 10), g(1, 3))
                    .is_err(),
                "{point:?}: not acked"
            );
            drop(ad); // the simulated crash
            let ad = ArchiveDir::new(dir.path().to_path_buf());
            // A delayed older snapshot (a timed-out request outliving its
            // retry) is rejected whether or not the newer content landed.
            assert!(
                matches!(
                    ad.append(3, &snap("older"), Some(NODE_MS + 20), g(1, 2)),
                    Err(AppendError::Superseded { .. })
                ),
                "{point:?}"
            );
            // The node's retry of the unacknowledged batch, at a fresh
            // generation, is accepted.
            ad.append(3, &snap("newest"), Some(NODE_MS + 10), g(2, 1))
                .unwrap();
            let (hit, _) = nano_server_storage::history_cold::find_instance(
                dir.path(),
                &|_| true,
                1,
                &nano_server_storage::history_cold::ColdBudget::default(),
            );
            let (rec, at) = hit.expect("acknowledged record lost");
            assert_eq!(at.archived_at_ms, NODE_MS + 10, "{point:?}: {rec:?}");
            assert_eq!(durable_newest(dir.path(), 3).unwrap(), g(2, 1));
            assert!(!manifest_times(dir.path()).contains(&(NODE_MS + 20)));
        }
    }

    /// #2678 durability: partition ownership fails over while an ack is in
    /// flight. The old owner's batch is durable but its ack is lost; the new
    /// owner (a lower epoch) is told 409 with the watermark, not acked; it
    /// moves its epoch past it and is stored; the old owner's delayed retry is
    /// then superseded, never acknowledged, and never shadows the new copy.
    #[test]
    fn an_ownership_failover_mid_ack_loses_nothing_and_keeps_the_newest() {
        let dir = tempfile::tempdir().unwrap();
        let ad = ArchiveDir::new(dir.path().to_path_buf());
        let snap = |v: &str| vec![serde_json::json!({"instanceKey": 1, "v": v}).to_string()];
        ad.append(3, &snap("old-owner"), Some(NODE_MS + 10), g(5, 9))
            .unwrap(); // ack lost
        let seen = match ad.append(3, &snap("new-owner"), Some(NODE_MS + 12), g(2, 1)) {
            Err(AppendError::Superseded { seen, .. }) => seen,
            other => panic!("{other:?}"),
        };
        assert_eq!(Some(seen), g(5, 9));
        ad.append(3, &snap("new-owner"), Some(NODE_MS + 12), g(6, 1))
            .unwrap();
        assert!(matches!(
            ad.append(3, &snap("old-owner"), Some(NODE_MS + 10), g(5, 9)),
            Err(AppendError::Superseded { .. })
        ));
        drop(ad);
        let ad = ArchiveDir::new(dir.path().to_path_buf());
        assert!(matches!(
            ad.append(3, &snap("old-owner"), Some(NODE_MS + 10), g(5, 9)),
            Err(AppendError::Superseded { .. })
        ));
        assert_eq!(manifest_times(dir.path()), vec![NODE_MS + 10, NODE_MS + 12]);
    }

    /// #2678: a write that fails after the watermark moved (in the same
    /// process) leaves nothing committed, so a retry of that generation is
    /// never acknowledged on a copy that may not be durable.
    #[test]
    fn a_failed_write_is_not_acknowledged_by_an_exact_retry() {
        for point in [CrashPoint::Watermark, CrashPoint::Content] {
            let dir = tempfile::tempdir().unwrap();
            let ad = ArchiveDir::new(dir.path().to_path_buf());
            let a = vec![serde_json::json!({"instanceKey": 1}).to_string()];
            ad.crash_at(Some(point));
            assert!(ad.append(3, &a, Some(NODE_MS), g(1, 1)).is_err());
            ad.crash_at(None);
            assert!(matches!(
                ad.append(3, &a, Some(NODE_MS), g(1, 1)),
                Err(AppendError::Superseded { .. })
            ));
            ad.append(3, &a, Some(NODE_MS), g(1, 2)).unwrap();
            ad.append(3, &a, Some(NODE_MS), g(1, 2)).unwrap();
            assert!(!manifest_times(dir.path()).is_empty());
        }
    }

    /// #2678: a malformed watermark file fails closed (an error, never an
    /// acknowledgement); a legacy node-time watermark is not read.
    #[test]
    fn a_malformed_watermark_fails_closed() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(".node-watermark-p3"), "1600000000123").unwrap();
        let ad = ArchiveDir::new(dir.path().to_path_buf());
        let a = vec![serde_json::json!({"instanceKey": 1}).to_string()];
        ad.append(3, &a, Some(NODE_MS), g(1, 1)).unwrap();
        std::fs::write(watermark_path(dir.path(), 4), "1600000000123").unwrap();
        assert!(matches!(
            ad.append(4, &a, Some(NODE_MS), g(9, 9)),
            Err(AppendError::Io(_))
        ));
    }

    /// #2678: a batch without a generation (an older node) is written
    /// unordered and never touches the watermark, and the watermark file is
    /// never listed as an archive file.
    #[test]
    fn a_legacy_batch_does_not_touch_the_watermark() {
        let dir = tempfile::tempdir().unwrap();
        let ad = ArchiveDir::new(dir.path().to_path_buf());
        let line = vec![serde_json::json!({"k": 1}).to_string()];
        ad.append(3, &line, Some(NODE_MS), g(1, 5)).unwrap();
        ad.append(3, &line, None, None).unwrap(); // stamped with this clock
        assert_eq!(durable_newest(dir.path(), 3).unwrap(), g(1, 5));
        assert_eq!(manifest_times(dir.path()).len(), 2);
        assert!(
            nano_server_storage::history_cold_remote::list_archive_dir(dir.path())
                .unwrap()
                .iter()
                .all(|f| !f.name.contains("generation"))
        );
    }

    /// #2678 over HTTP: a stale generation is 409 with the watermark, never
    /// 204, so the node keeps records the exporter did not store; a malformed
    /// generation is 400.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_stale_generation_is_not_acknowledged() {
        let dir = tempfile::tempdir().unwrap();
        let st = readable_state(dir.path());
        let at = NODE_MS.to_string();
        assert_eq!(
            send(st.clone(), post_gen(&at, Some("4.2"))).await.0,
            StatusCode::NO_CONTENT
        );
        let resp = app(st.clone(), 1 << 20)
            .oneshot(post_gen(&at, Some("4.1")))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CONFLICT);
        assert_eq!(resp.headers()[ARCHIVE_GENERATION_HEADER], "4.2");
        for bad in ["4", "x.1", "4.-1", ""] {
            assert_eq!(
                send(st.clone(), post_gen(&at, Some(bad))).await.0,
                StatusCode::BAD_REQUEST,
                "{bad:?}"
            );
        }
        assert_eq!(manifest_times(dir.path()), vec![NODE_MS]);
    }

    /// #2678/#3507: with a durable target next to the directory, the batch
    /// is acknowledged only once the target accepts it; neither an exact
    /// retry nor a node retry at a fresh generation writes the unchanged
    /// batch to the directory again, so an outage cannot grow the archive.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_target_outage_is_not_acknowledged_and_retries_are_not_rewritten() {
        let dir = tempfile::tempdir().unwrap();
        let target = Arc::new(RecordingTarget::default());
        target.fail.store(true, std::sync::atomic::Ordering::SeqCst);
        let st = AppState {
            target: target.clone(),
            ..readable_state(dir.path())
        };
        let at = NODE_MS.to_string();
        for gen_ in ["1.1", "1.1", "1.2", "1.3", "2.1"] {
            assert_eq!(
                send(st.clone(), post_gen(&at, Some(gen_))).await.0,
                StatusCode::SERVICE_UNAVAILABLE
            );
        }
        assert_eq!(manifest_times(dir.path()).len(), 1);
        target
            .fail
            .store(false, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(
            send(st.clone(), post_gen(&at, Some("2.2"))).await.0,
            StatusCode::NO_CONTENT
        );
        assert_eq!(manifest_times(dir.path()).len(), 1);
        assert_eq!(target.archived.lock().unwrap().len(), 1);
        // The reuse advanced the watermark: an older delayed request is 409.
        assert_eq!(
            send(st.clone(), post_gen(&at, Some("2.1"))).await.0,
            StatusCode::CONFLICT
        );
    }

    fn rec(key: u64, v: &str) -> Vec<String> {
        vec![serde_json::json!({"instanceKey": key, "v": v}).to_string()]
    }

    /// #3507: a split eviction (chunks A and B) retried whole, at fresh
    /// generations, while the target is down, stores each chunk once.
    #[test]
    fn split_batch_retries_at_fresh_generations_do_not_grow_the_archive() {
        let dir = tempfile::tempdir().unwrap();
        let ad = ArchiveDir::new(dir.path().to_path_buf());
        let mut seq = 0;
        for _ in 0..4 {
            for chunk in [rec(1, "a"), rec(2, "b")] {
                seq += 1;
                ad.append(3, &chunk, Some(NODE_MS), g(1, seq)).unwrap();
            }
        }
        assert_eq!(manifest_times(dir.path()).len(), 2);
        assert_eq!(durable_newest(dir.path(), 3).unwrap(), g(1, 8));
    }

    /// #3507: a reused copy is always the newest of its instances. After
    /// A, then B (same instance), A again is a newer snapshot and is written,
    /// so a cold read returns it, never the older physical B.
    #[test]
    fn a_reverted_snapshot_is_written_again_not_reused() {
        let dir = tempfile::tempdir().unwrap();
        let ad = ArchiveDir::new(dir.path().to_path_buf());
        ad.append(3, &rec(1, "a"), Some(NODE_MS), g(1, 1)).unwrap();
        ad.append(3, &rec(1, "b"), Some(NODE_MS + 1), g(1, 2))
            .unwrap();
        ad.append(3, &rec(1, "a"), Some(NODE_MS + 2), g(1, 3))
            .unwrap();
        assert_eq!(manifest_times(dir.path()).len(), 3);
        // A record without an instance key overlaps every batch.
        ad.append(3, &rec(2, "c"), Some(NODE_MS), g(1, 4)).unwrap();
        let keyless = vec![serde_json::json!({"v": 1}).to_string()];
        ad.append(3, &keyless, Some(NODE_MS), g(1, 5)).unwrap();
        ad.append(3, &rec(2, "c"), Some(NODE_MS), g(1, 6)).unwrap();
        assert_eq!(manifest_times(dir.path()).len(), 6);
    }

    /// #3507: a write that fails (whatever it left on disk) drops every
    /// remembered copy of its instances first, so A → failed B → A writes A.
    #[test]
    fn a_failed_write_forgets_overlapping_remembered_copies() {
        for point in [CrashPoint::Watermark, CrashPoint::Content] {
            let dir = tempfile::tempdir().unwrap();
            let ad = ArchiveDir::new(dir.path().to_path_buf());
            ad.append(3, &rec(1, "a"), Some(NODE_MS), g(1, 1)).unwrap();
            ad.crash_at(Some(point));
            assert!(ad.append(3, &rec(1, "b"), Some(NODE_MS), g(1, 2)).is_err());
            ad.crash_at(None);
            let before = manifest_times(dir.path()).len();
            ad.append(3, &rec(1, "a"), Some(NODE_MS), g(1, 3)).unwrap();
            assert_eq!(manifest_times(dir.path()).len(), before + 1, "{point:?}");
        }
    }

    /// #3507: a new writer reservation forgets every copy the previous
    /// owner wrote, so its first append is written under its own coverage.
    #[test]
    fn a_reservation_forgets_remembered_copies() {
        let dir = tempfile::tempdir().unwrap();
        let ad = ArchiveDir::new(dir.path().to_path_buf());
        let old = ad.reserve_epoch(3, None).unwrap().0;
        ad.append(3, &rec(1, "a"), Some(NODE_MS), g(old, 1))
            .unwrap();
        let new = ad.reserve_epoch(3, None).unwrap().0;
        ad.append(3, &rec(1, "a"), Some(NODE_MS + 9), g(new, 1))
            .unwrap();
        assert_eq!(manifest_times(dir.path()).len(), 2);
    }

    /// #3507: the reuse cache bounds retained keys, not batches: full-size
    /// disjoint batches keep at most one eviction's keys.
    #[test]
    fn the_reuse_cache_bounds_retained_keys() {
        let dir = tempfile::tempdir().unwrap();
        let ad = ArchiveDir::new(dir.path().to_path_buf());
        let full = |base: u64| -> Vec<String> {
            (0..MAX_REMEMBERED as u64)
                .map(|k| serde_json::json!({"instanceKey": base + k}).to_string())
                .collect()
        };
        for i in 0..3u64 {
            ad.append(3, &full(i * 1_000_000), Some(NODE_MS), g(1, i + 1))
                .unwrap();
        }
        let slot = ad.slot(3);
        let slot = slot.lock().unwrap();
        assert_eq!(slot.remembered.len(), 1);
        assert_eq!(slot.remembered_weight, MAX_REMEMBERED);
        let total: usize = slot.remembered.iter().map(Remembered::weight).sum();
        assert!(total <= MAX_REMEMBERED);
    }

    /// #3507: a node-stamped batch never reuses a copy stamped with this
    /// host's clock (an older node's), and the reverse.
    #[test]
    fn reuse_requires_the_same_time_provenance() {
        let dir = tempfile::tempdir().unwrap();
        let ad = ArchiveDir::new(dir.path().to_path_buf());
        ad.append(3, &rec(1, "a"), None, g(1, 1)).unwrap();
        ad.append(3, &rec(1, "a"), Some(NODE_MS), g(1, 2)).unwrap();
        ad.append(3, &rec(1, "a"), Some(NODE_MS), g(1, 3)).unwrap();
        assert_eq!(manifest_times(dir.path()).len(), 2);
    }

    /// #3507: a retry reuses a stored copy by digest within its writer's
    /// epoch, whatever archive time it carries (the backward-clock-step
    /// exception), and a new epoch's reservation stops any reuse across it.
    #[test]
    fn reuse_is_by_digest_within_an_epoch_only() {
        let dir = tempfile::tempdir().unwrap();
        let ad = ArchiveDir::new(dir.path().to_path_buf());
        let first = ad.reserve_epoch(3, None).unwrap().0;
        ad.append(3, &rec(1, "a"), Some(99), g(first, 1)).unwrap();
        ad.append(3, &rec(1, "a"), Some(101), g(first, 2)).unwrap();
        ad.append(3, &rec(1, "a"), Some(98), g(first, 3)).unwrap();
        assert_eq!(manifest_times(dir.path()), vec![99]);
        let second = ad.reserve_epoch(3, None).unwrap().0;
        ad.append(3, &rec(1, "a"), Some(100), g(second, 1)).unwrap();
        assert_eq!(manifest_times(dir.path()), vec![99, 100]);
        ad.append(3, &rec(1, "a"), Some(102), g(second, 2)).unwrap();
        assert_eq!(manifest_times(dir.path()), vec![99, 100]);
    }

    /// #3507: the epoch reservation is newer than the fence, the watermark
    /// and the node's floor.
    #[test]
    fn next_reserved_epoch_is_newer_than_every_input() {
        for f in 0..4 {
            for n in [None, Some(0), Some(2), Some(5)] {
                for fl in [None, Some(1), Some(6)] {
                    let e = next_reserved_epoch(f, n, fl).unwrap();
                    assert!(e > f && n.is_none_or(|n| e > n) && fl.is_none_or(|x| e > x));
                    assert_eq!(e, f.max(n.unwrap_or(0)).max(fl.unwrap_or(0)) + 1);
                }
            }
        }
        assert_eq!(next_reserved_epoch(u64::MAX, None, None), None);
    }

    /// #3621: once an epoch is reserved, a delayed legacy request that
    /// issued its epoch locally is fenced whether its epoch equals or
    /// exceeds the reserved one (only the reserved epoch proves the
    /// reservation), so it cannot land past the measured boundary.
    #[test]
    fn unreserved_epochs_at_or_past_the_reservation_are_fenced() {
        let dir = tempfile::tempdir().unwrap();
        let ad = ArchiveDir::new(dir.path().to_path_buf());
        ad.append(3, &rec(1, "legacy"), Some(NODE_MS), g(10, 1))
            .unwrap();
        let (epoch, entries) = ad.reserve_epoch(3, g(1, 0)).unwrap();
        assert_eq!(epoch, 11);
        assert_eq!(entries, 1);
        for (e, q) in [(11, 1), (11, 9), (12, 1), (u64::MAX, 0)] {
            // An equal epoch is still admitted only for the reserving
            // writer; a strictly newer one never is.
            if e == epoch {
                continue;
            }
            assert!(
                matches!(
                    ad.append(3, &rec(2, "late"), Some(NODE_MS + 1), g(e, q)),
                    Err(AppendError::Superseded { .. })
                ),
                "{e}.{q}"
            );
        }
        for e in [9, 10, 12, 99] {
            assert_eq!(
                admit_generation(
                    ArchiveGeneration { epoch: e, seq: 5 },
                    &[0; 32],
                    None,
                    None,
                    11
                ),
                Admission::Superseded,
                "{e}"
            );
        }
        assert_eq!(
            admit_generation(
                ArchiveGeneration { epoch: 11, seq: 5 },
                &[0; 32],
                None,
                None,
                11
            ),
            Admission::Write
        );
        ad.append(3, &rec(2, "new"), Some(NODE_MS + 2), g(epoch, 1))
            .unwrap();
        assert_eq!(manifest_times(dir.path()), vec![NODE_MS, NODE_MS + 2]);
    }

    /// #3621: a proving writer's reservation admits only appends proving
    /// that epoch, so a delayed legacy request whose local epoch equals the
    /// reserved one is fenced too, across an exporter restart.
    #[test]
    fn a_proving_reservation_fences_an_unproved_equal_epoch() {
        let dir = tempfile::tempdir().unwrap();
        let ad = ArchiveDir::new(dir.path().to_path_buf());
        ad.append(3, &rec(1, "legacy"), Some(NODE_MS), g(10, 1))
            .unwrap();
        let (epoch, _) = ad.reserve_epoch_proving(3, None, true).unwrap();
        assert_eq!(epoch, 11);
        for proof in [None, Some(10), Some(12)] {
            assert!(
                matches!(
                    ad.append_proved(3, &rec(2, "late"), Some(NODE_MS + 1), g(11, 1), proof),
                    Err(AppendError::Superseded { .. })
                ),
                "{proof:?}"
            );
        }
        drop(ad);
        let ad = ArchiveDir::new(dir.path().to_path_buf());
        assert!(matches!(
            ad.append(3, &rec(2, "late"), Some(NODE_MS + 1), g(11, 1)),
            Err(AppendError::Superseded { .. })
        ));
        ad.append_proved(3, &rec(2, "new"), Some(NODE_MS + 2), g(11, 1), Some(11))
            .unwrap();
        assert_eq!(manifest_times(dir.path()), vec![NODE_MS, NODE_MS + 2]);
        // A later non-proving reservation (an older node) does not lift the
        // requirement, across a restart too: a delayed legacy request of the
        // new epoch stays fenced.
        let (e2, _) = ad.reserve_epoch(3, None).unwrap();
        assert_eq!(e2, 12);
        assert!(matches!(
            ad.append(3, &rec(3, "legacy"), Some(NODE_MS + 3), g(e2, 9)),
            Err(AppendError::Superseded { .. })
        ));
        drop(ad);
        let ad = ArchiveDir::new(dir.path().to_path_buf());
        assert!(matches!(
            ad.append(3, &rec(3, "legacy"), Some(NODE_MS + 3), g(e2, 9)),
            Err(AppendError::Superseded { .. })
        ));
        ad.append_proved(3, &rec(3, "new"), Some(NODE_MS + 3), g(e2, 1), Some(e2))
            .unwrap();
        assert_eq!(
            manifest_times(dir.path()),
            vec![NODE_MS, NODE_MS + 2, NODE_MS + 3]
        );
    }

    /// #3621: a crash after the new proof marker is durable but before the
    /// new fence is keeps the current fence proved across a restart, so a
    /// delayed unproved batch of the current epoch stays fenced.
    #[test]
    fn a_crash_between_proof_and_fence_keeps_the_current_epoch_proved() {
        for proving in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let ad = ArchiveDir::new(dir.path().to_path_buf());
            let (epoch, _) = ad.reserve_epoch_proving(3, None, true).unwrap();
            ad.crash_at(Some(CrashPoint::Proof));
            assert!(ad.reserve_epoch_proving(3, None, proving).is_err());
            drop(ad);
            let ad = ArchiveDir::new(dir.path().to_path_buf());
            assert!(
                matches!(
                    ad.append(3, &rec(1, "late"), Some(NODE_MS), g(epoch, 9)),
                    Err(AppendError::Superseded { .. })
                ),
                "proving={proving}"
            );
            ad.append_proved(3, &rec(1, "ok"), Some(NODE_MS), g(epoch, 9), Some(epoch))
                .unwrap();
        }
    }

    /// #3507 cross-owner fencing: a request still in flight from an earlier
    /// owner is rejected once a new owner reserved its epoch, even when its
    /// generation is newer than anything the directory accepted, and the
    /// fence survives an exporter restart.
    #[test]
    fn a_new_owner_reservation_fences_an_earlier_owner_in_flight_request() {
        let dir = tempfile::tempdir().unwrap();
        let ad = ArchiveDir::new(dir.path().to_path_buf());
        let old = ad.reserve_epoch(3, None).unwrap().0;
        ad.append(3, &rec(1, "old-1"), Some(NODE_MS), g(old, 20))
            .unwrap();
        // The new owner reserves (its local floor is behind) and writes.
        let new = ad.reserve_epoch(3, g(1, 1)).unwrap().0;
        assert!(new > old);
        // The old owner's delayed request, newer than the watermark, is
        // fenced before the new owner's first write lands...
        assert!(matches!(
            ad.append(3, &rec(1, "old-2"), Some(NODE_MS + 5), g(old, 21)),
            Err(AppendError::Superseded { seen, .. }) if seen == ArchiveGeneration { epoch: new, seq: 0 }
        ));
        ad.append(3, &rec(1, "new"), Some(NODE_MS + 9), g(new, 1))
            .unwrap();
        drop(ad);
        // ...and after a restart.
        let ad = ArchiveDir::new(dir.path().to_path_buf());
        assert!(matches!(
            ad.append(3, &rec(1, "old-3"), Some(NODE_MS + 7), g(old, 22)),
            Err(AppendError::Superseded { .. })
        ));
        assert_eq!(manifest_times(dir.path()), vec![NODE_MS, NODE_MS + 9]);
        // A reservation is newer than the node's floor too.
        assert_eq!(ad.reserve_epoch(3, g(40, 2)).unwrap().0, 41);
        std::fs::write(fence_path(dir.path(), 4), "x").unwrap();
        assert!(matches!(ad.reserve_epoch(4, None), Err(AppendError::Io(_))));
    }

    /// #3621: the reservation is the deletion-coverage handshake. An append
    /// still running holds the partition lock, so the reservation waits for
    /// it (Busy); once reserved, the count includes every landed line, and a
    /// delayed pre-upgrade append (an older epoch, or an older node's batch
    /// without a generation) is fenced, so no line lands past the count.
    #[test]
    fn a_delayed_pre_upgrade_append_cannot_land_past_the_reserved_boundary() {
        use nano_server_storage::history_cold::manifest_entry_count;
        let dir = tempfile::tempdir().unwrap();
        let ad = ArchiveDir::new(dir.path().to_path_buf());
        let old = ad.reserve_epoch(3, None).unwrap().0;
        ad.append(3, &rec(1, "a"), Some(NODE_MS), g(old, 1))
            .unwrap();
        // A pre-upgrade append in flight holds the partition lock.
        {
            let slot = ad.slot(3);
            let _in_flight = slot.lock().unwrap();
            assert!(matches!(ad.reserve_epoch(3, None), Err(AppendError::Busy)));
        }
        ad.append(3, &rec(2, "b"), Some(NODE_MS), g(old, 2))
            .unwrap();
        let (new, entries) = ad.reserve_epoch(3, g(1, 1)).unwrap();
        assert_eq!(entries, 2);
        assert_eq!(entries, manifest_entry_count(dir.path(), 3).unwrap());
        // Delayed pre-upgrade appends arrive after the handshake: fenced.
        assert!(matches!(
            ad.append(3, &rec(3, "late"), Some(NODE_MS + 1), g(old, 3)),
            Err(AppendError::Superseded { .. })
        ));
        assert!(matches!(
            ad.append(3, &rec(4, "late"), Some(NODE_MS + 1), None),
            Err(AppendError::Superseded { seen, .. })
                if seen == ArchiveGeneration { epoch: new, seq: 0 }
        ));
        assert_eq!(
            manifest_entry_count(dir.path(), 3).unwrap(),
            entries,
            "no fenced append landed past the boundary"
        );
        // The new owner's own appends land after it.
        ad.append(3, &rec(5, "new"), Some(NODE_MS + 2), g(new, 1))
            .unwrap();
        assert_eq!(manifest_entry_count(dir.path(), 3).unwrap(), entries + 1);
    }

    /// #3621: before any reservation an older node's batch without a
    /// generation is still written (compatibility) and the first
    /// reservation counts it; after it, such a batch is fenced, durably.
    #[test]
    fn generation_less_batches_are_fenced_only_after_a_reservation() {
        let dir = tempfile::tempdir().unwrap();
        let ad = ArchiveDir::new(dir.path().to_path_buf());
        ad.append(3, &rec(1, "a"), None, None).unwrap();
        assert_eq!(ad.reserve_epoch(3, None).unwrap(), (1, 1));
        assert!(matches!(
            ad.append(3, &rec(2, "b"), None, None),
            Err(AppendError::Superseded { .. })
        ));
        drop(ad);
        let ad = ArchiveDir::new(dir.path().to_path_buf());
        assert!(matches!(
            ad.append(3, &rec(2, "b"), None, None),
            Err(AppendError::Superseded { .. })
        ));
    }

    /// #3507 over HTTP: `POST /archive/epoch` reserves increasing epochs
    /// behind the secret, and answers 501 without a readable directory.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_epoch_endpoint_reserves_increasing_epochs() {
        let dir = tempfile::tempdir().unwrap();
        let st = readable_state(dir.path());
        let reserve = |floor: Option<&str>, secret: Option<&str>| {
            let mut r = Request::post("/archive/epoch").header("x-nano-partition", "3");
            if let Some(s) = secret {
                r = r.header(EXPORTER_SECRET_HEADER, s);
            }
            if let Some(f) = floor {
                r = r.header(ARCHIVE_GENERATION_HEADER, f);
            }
            r.body(Body::empty()).unwrap()
        };
        assert_eq!(
            send(st.clone(), reserve(None, Some("s3cret"))).await,
            (StatusCode::OK, b"1".to_vec())
        );
        assert_eq!(
            send(st.clone(), reserve(Some("7.3"), Some("s3cret"))).await,
            (StatusCode::OK, b"8".to_vec())
        );
        // #3621: the answer carries the manifest's entry count.
        let resp = app(st.clone(), 1 << 20)
            .oneshot(reserve(None, Some("s3cret")))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers()
                .get(ARCHIVE_MANIFEST_ENTRIES_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some("0")
        );
        assert_eq!(
            send(st.clone(), reserve(Some("bad"), Some("s3cret")))
                .await
                .0,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            send(st.clone(), reserve(None, None)).await.0,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            send(state(4), reserve(None, Some("s3cret"))).await.0,
            StatusCode::NOT_IMPLEMENTED
        );
        // A batch of the fenced epoch is now 409.
        assert_eq!(
            send(st, post_gen(&NODE_MS.to_string(), Some("1.5")))
                .await
                .0,
            StatusCode::CONFLICT
        );
    }

    /// #2678: an append overlapping one still running on the same partition
    /// is rejected (no queuing while holding a permit), and a busy partition
    /// never blocks another one.
    #[test]
    fn an_overlapping_append_is_rejected_and_other_partitions_proceed() {
        let dir = tempfile::tempdir().unwrap();
        let ad = ArchiveDir::new(dir.path().to_path_buf());
        let line = vec![serde_json::json!({"k": 1}).to_string()];
        let slot = ad.slot(3);
        let held = slot.lock().unwrap();
        assert!(matches!(
            ad.append(3, &line, Some(NODE_MS), g(1, 1)),
            Err(AppendError::Busy)
        ));
        ad.append(4, &line, Some(NODE_MS), g(1, 1)).unwrap();
        drop(held);
        ad.append(3, &line, Some(NODE_MS), g(1, 1)).unwrap();
    }

    /// #2678: a directory created empty next to a durable target records its
    /// coverage start; the listing reports it, and a node then answers a miss
    /// as unavailable, never as a definitive "not archived". Deleting the
    /// marker (after a backfill) makes misses definitive again.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_late_archive_dir_reports_its_coverage_start_and_misses_are_not_definitive() {
        use nano_server_storage::history_cold::{
            ColdArchive, ColdBudget, ExporterSource, find_instance_in,
        };
        use nano_server_storage::history_cold_remote as remote;
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            remote::ensure_coverage_marker(dir.path(), 1_700_000_000_000).unwrap(),
            Some(1_700_000_000_000)
        );
        // Kept across restarts, never moved forward.
        assert_eq!(
            remote::ensure_coverage_marker(dir.path(), 1_800_000_000_000).unwrap(),
            Some(1_700_000_000_000)
        );
        let st = readable_state(dir.path());
        let listing = Request::get("/archive/files")
            .header(EXPORTER_SECRET_HEADER, "s3cret")
            .body(Body::empty())
            .unwrap();
        let resp = app(st.clone(), 1 << 20).oneshot(listing).await.unwrap();
        assert_eq!(
            resp.headers()
                .get(remote::COVERAGE_START_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some("1700000000000")
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(axum::serve(listener, app(st, 1 << 20)).into_future());
        let source = ColdArchive::Exporter(ExporterSource {
            endpoint: format!("http://{addr}/archive"),
            secret: Some("s3cret".to_string()),
        });
        let path = dir.path().to_path_buf();
        let (late, after) = tokio::task::spawn_blocking(move || {
            let (found, late) = find_instance_in(&source, &|_| true, 99, &ColdBudget::default());
            assert!(found.is_none());
            std::fs::remove_file(path.join(remote::COVERAGE_MARKER_FILE)).unwrap();
            let (_, after) = find_instance_in(&source, &|_| true, 99, &ColdBudget::default());
            (late, after)
        })
        .await
        .unwrap();
        assert_eq!(late.coverage_starts_at_ms, Some(1_700_000_000_000));
        assert!(!late.definitive_miss(), "{late:?}");
        assert!(after.definitive_miss(), "{after:?}");
    }

    /// A directory that already holds archive files from before markers
    /// existed gets none (its start is unknown; nothing is invented), and a
    /// corrupt marker fails the listing rather than reading as "complete".
    #[tokio::test]
    async fn coverage_marker_edge_cases() {
        use nano_server_storage::history_cold_remote as remote;
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("manifest-p3.ndjson"), b"").unwrap();
        assert_eq!(remote::ensure_coverage_marker(dir.path(), 5).unwrap(), None);
        assert!(!dir.path().join(remote::COVERAGE_MARKER_FILE).exists());
        std::fs::write(dir.path().join(remote::COVERAGE_MARKER_FILE), b"{oops").unwrap();
        assert_eq!(
            send(
                readable_state(dir.path()),
                get("/archive/files", Some("s3cret"))
            )
            .await
            .0,
            StatusCode::SERVICE_UNAVAILABLE
        );
    }
}
