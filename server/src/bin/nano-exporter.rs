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
//! Targets are pluggable behind [`RemoteTarget`]:
//! * [`ElasticsearchTarget`] — bulk-appends to an ES index via `_bulk`.
//! * [`StdoutTarget`] — logs batch summaries; the default when no ES URL is set,
//!   so the service runs standalone for smoke tests.

use std::sync::Arc;

use axum::Router;
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use nano_server_storage::remote_sink::{
    EXPORTER_SECRET_HEADER, exporter_secret_ok, validate_exporter_secret,
};
use serde_json::Value;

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
        .route("/health", get(|| async { "ok" }))
        .layer(DefaultBodyLimit::max(max_body))
        .with_state(state)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let bind = std::env::var("NANO_EXPORTER_BIND").unwrap_or_else(|_| "127.0.0.1:9700".to_string());
    let secret = std::env::var("NANO_EXPORTER_SECRET")
        .map_err(|_| "nano-exporter: NANO_EXPORTER_SECRET is required (shared with the nodes' NANOBPMN_EXPORTER_SECRET)".to_string())
        .and_then(|s| {
            validate_exporter_secret(&s)
                .map_err(|e| format!("nano-exporter: NANO_EXPORTER_SECRET invalid: {e}"))?;
            Ok(s)
        })?;
    let max_concurrency = std::env::var("NANO_EXPORTER_MAX_CONCURRENCY")
        .ok()
        .and_then(|s| s.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(DEFAULT_MAX_CONCURRENCY);
    let target = build_target();
    tracing::info!("nano-exporter: target = {}", target.name());

    // axum defaults request bodies to 2 MiB; a drained 50 KB-payload export
    // batch blows past that and returns 413, which (before the node-side chunk +
    // drop fix) poisoned the export pipeline. Raise the limit generously so a
    // full chunked batch is accepted. Overridable via NANO_EXPORTER_MAX_BODY_BYTES.
    let max_body = std::env::var("NANO_EXPORTER_MAX_BODY_BYTES")
        .ok()
        .and_then(|s| s.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(64 * 1024 * 1024);

    let app = app(
        AppState {
            target,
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
            Arc::new(ElasticsearchTarget::new(url, index))
        }
        None => Arc::new(StdoutTarget),
    }
}

/// Admission for `/ingest`, run BEFORE the body is read: rejects a missing or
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
    let Ok(_permit) = state.gate.clone().try_acquire_owned() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    // Bound the permit's lifetime: a stalled target must not pin it forever.
    match tokio::time::timeout(state.request_timeout, next.run(req)).await {
        Ok(resp) => resp,
        Err(_) => {
            tracing::warn!(
                "nano-exporter: /ingest exceeded {:?}; shedding with 503",
                state.request_timeout
            );
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
    }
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
    let partition = headers
        .get("x-nano-partition")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(u64::MAX);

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

/// A downstream sink for projected read-model event batches. Implementations
/// MUST be idempotent-friendly (batches may be re-delivered under the node's
/// at-least-once retry) and MUST return `Err` on a transient failure so the node
/// retries instead of the service silently dropping data.
#[async_trait::async_trait]
trait RemoteTarget: Send + Sync {
    async fn write_batch(&self, partition: u64, events: &[Value]) -> anyhow::Result<()>;
    fn name(&self) -> &'static str;
}

/// Bulk-appends events to an Elasticsearch index via the `_bulk` API. Each event
/// becomes one `index` action; the index's own mapping handles the JSON. This is
/// the reference target (mirrors Zeebe/Camunda 8's ES exporter shape).
struct ElasticsearchTarget {
    url: String,
    index: String,
    client: reqwest::Client,
}

impl ElasticsearchTarget {
    fn new(url: String, index: String) -> Self {
        Self {
            url: url.trim_end_matches('/').to_string(),
            index,
            client: reqwest::Client::new(),
        }
    }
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
        let bulk_url = format!("{}/{}/_bulk", self.url, self.index);
        let resp = self
            .client
            .post(&bulk_url)
            .header(reqwest::header::CONTENT_TYPE, "application/x-ndjson")
            .body(body)
            .send()
            .await?;
        if !resp.status().is_success() {
            let status = resp.status();
            anyhow::bail!("elasticsearch _bulk returned {status}");
        }
        // ES returns 200 even when individual items error; surface the aggregate
        // `errors` flag so a mapping problem is retried rather than lost.
        let parsed: Value = serde_json::from_str(&resp.text().await?)?;
        if parsed.get("errors").and_then(Value::as_bool) == Some(true) {
            anyhow::bail!("elasticsearch _bulk reported item-level errors");
        }
        Ok(())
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

    fn name(&self) -> &'static str {
        "stdout"
    }
}

#[cfg(test)]
mod tests {
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    use super::*;

    fn state(permits: usize) -> AppState {
        AppState {
            target: Arc::new(StdoutTarget),
            secret: Arc::from(b"s3cret".to_vec()),
            gate: Arc::new(tokio::sync::Semaphore::new(permits)),
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
        }
    }

    /// A target that never completes, standing in for a hung Elasticsearch.
    struct StallTarget;

    #[async_trait::async_trait]
    impl RemoteTarget for StallTarget {
        async fn write_batch(&self, _partition: u64, _events: &[Value]) -> anyhow::Result<()> {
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
}
