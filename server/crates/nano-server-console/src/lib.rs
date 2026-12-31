//! Embedded web console for the self-contained single-node distribution.
//!
//! Feature-gated behind `console`. Serves a single-page app (the built Vite/React
//! bundle under `../console/dist`) at `/console` and a small JSON API under
//! `/console/api/*` that reads cluster/topology state straight off [`ServerImpl`].
//!
//! Design constraints (deliberate):
//! - This namespace is **separate** from the generated Camunda REST surface. The
//!   console API is nanobpmn-specific and MUST NOT leak into `spec/`, `generated/`,
//!   or `spec-patches/`.
//! - In debug builds `rust-embed` reads assets from disk (live frontend reload);
//!   release builds bake them into the binary for a single-file distribution.
//! - Everything here is additive and feature-gated, so the default gateway build
//!   is unaffected.

use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::LazyLock;
use std::time::Duration;

use axum::{
    Router,
    extract::{
        ConnectInfo, FromRequestParts, Path, Query, RawQuery, State,
        ws::{CloseFrame, Message, Utf8Bytes, WebSocket, WebSocketUpgrade},
    },
    http::{HeaderMap, StatusCode, header, request::Parts},
    response::{
        IntoResponse, Json, Redirect, Response,
        sse::{Event, KeepAlive, Sse},
    },
    routing::{any, get},
};
use futures_util::stream::{Stream, unfold};
use futures_util::{SinkExt, StreamExt};
use nano_server_runtime::backpressure::SlaMode;
use nano_server_runtime::cluster::{RecoveryCounts, Topology};
use nano_server_storage::readstore::ReadModel;
use nanobpmn_engine_core::bpmn::parse_bpmn;
use rust_embed::RustEmbed;
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;

pub mod agent_brief;
pub mod app_log;
pub mod cache_policy;
pub mod config;
pub mod connectors;
use nano_data_envelope as envelope_scan;
pub mod extensions;
mod history;
pub mod log_tail;
use history::{
    ArchiveCompletenessDto, ArchiveLocationDto, archived_instance_detail, ms_to_rfc3339,
};
pub use history::{
    ArchiveLookupIncomplete, DEFAULT_MAX_COLD_READS, MAX_COLD_READS_CEILING,
    instances_with_archive, parse_max_cold_reads, set_max_cold_reads,
};
pub mod local_operator;
pub mod projects;
pub mod pty;
pub mod server_update;
pub mod standalone;
pub mod terminal_settings;
// The in-memory instance-trace store was extracted into the `nano-trace-store`
// leaf crate (ADR 0064 Phase 3) to break the console↔core import cycle. Alias
// it back to `trace` here so every `trace::…` path in this module keeps
// resolving unchanged.
pub use nano_trace_store as trace;
pub mod trigger_sources;
pub mod triggers;
pub mod urban;
pub mod worker_export;
pub mod workers;
pub mod workspace;

/// The built frontend bundle. Path is relative to this source file
/// (`server/crates/nano-server-console/src/`), so it points at the repo-level
/// `console/dist`.
///
/// ADR 0034 ships two console build profiles. The default `console` feature
/// bakes in the full "studio" RAD IDE from `console/dist`. The additive
/// `console-observe` feature swaps in the lean operator bundle from
/// `console/dist-observe` (~158KB gzip vs ~4.7MB) — build it first with
/// `npm run build:observe` in `console/`. Only one `Assets` is compiled.
#[cfg(not(feature = "console-observe"))]
#[derive(RustEmbed)]
#[folder = "../../../console/dist"]
struct Assets;

#[cfg(feature = "console-observe")]
#[derive(RustEmbed)]
#[folder = "../../../console/dist-observe"]
struct Assets;

/// The standalone marketing landing page (self-contained: inline canvas particle
/// effect, no external assets), served at `/`.
const LANDING_HTML: &str = include_str!("landing.html");

/// The shared "Videos" section, generated from `website/data/videos.json` by
/// `website/build.mjs` — the single source of truth it shares with the public
/// nanobpm.io `/#videos` section. Spliced into [`LANDING_HTML`] at
/// [`VIDEOS_MARKER`]. Regenerate with `node website/build.mjs`.
const VIDEOS_SECTION_HTML: &str = include_str!("videos.gen.html");

/// Marker in `landing.html` where the generated Videos section is spliced in.
const VIDEOS_MARKER: &str = "<!--VIDEOS_SECTION-->";

/// The fully assembled `/` landing page: [`LANDING_HTML`] with the generated
/// Videos section spliced in at [`VIDEOS_MARKER`]. Built once on first use.
static LANDING_PAGE: LazyLock<String> = LazyLock::new(|| {
    splice_once(
        LANDING_HTML,
        "landing.html",
        VIDEOS_MARKER,
        VIDEOS_SECTION_HTML,
    )
});

/// The standalone feature-comparison page (self-contained), served at
/// `/features`.
const FEATURES_HTML: &str = include_str!("features.html");

/// The standalone runtime process-optimization explainer (self-contained,
/// inline SVG diagrams), served at `/optimization`.
const OPTIMIZATION_HTML: &str = include_str!("optimization.html");

/// The standalone stack-positioning page (self-contained) explaining where
/// Nano BPM and Nano Workforce sit relative to coding agents, served at
/// `/stack`.
const STACK_HTML: &str = include_str!("stack.html");

/// The "Where Nano sits in the landscape" comparison table, generated from
/// `website/data/landscape.json` by `website/build.mjs` — the single source of
/// truth it shares with the public `/architecture#landscape` page. Injected into
/// [`STACK_HTML`] at the `<!--LANDSCAPE_TABLE-->` marker so the console copy can
/// never drift from the public one. Regenerate with `node website/build.mjs`.
const LANDSCAPE_TABLE_HTML: &str = include_str!("landscape.gen.html");

/// Marker in `stack.html` where the generated landscape table is spliced in.
const LANDSCAPE_MARKER: &str = "<!--LANDSCAPE_TABLE-->";

/// The fully assembled `/stack` page: [`STACK_HTML`] with the generated
/// landscape table spliced in at [`LANDSCAPE_MARKER`]. Built once on first use.
///
/// Splices via [`str::split_once`] rather than [`str::replace`] so the marker
/// must appear *exactly once*: `split_once` matches only the first occurrence,
/// and the `rest.contains(...)` assert makes a duplicated marker a loud panic
/// instead of silently injecting the table twice. A missing marker is likewise
/// a panic — the table must never be silently dropped.
static STACK_PAGE: LazyLock<String> = LazyLock::new(|| {
    splice_once(
        STACK_HTML,
        "stack.html",
        LANDSCAPE_MARKER,
        LANDSCAPE_TABLE_HTML,
    )
});

/// Splice a generated `fragment` into `page` at `marker`, which must appear
/// *exactly once*: a missing or duplicated marker panics loudly rather than
/// silently dropping or double-injecting the shared content.
fn splice_once(page: &str, name: &str, marker: &str, fragment: &str) -> String {
    let (head, rest) = page
        .split_once(marker)
        .unwrap_or_else(|| panic!("{name} is missing the {marker} marker"));
    assert!(
        !rest.contains(marker),
        "{name} contains the {marker} marker more than once",
    );
    format!("{head}{}{rest}", fragment.trim())
}

/// Result of a console API core handler: a JSON body on success, or an HTTP
/// status + message on failure. The binary's generated trait layer
/// (`server/src/console_api.rs`) maps these onto the spec's typed response
/// variants.
pub type ApiResult = Result<serde_json::Value, (StatusCode, String)>;

/// Serializes a response body into [`ApiResult`], mapping a serialization
/// failure to a `500`. The response DTOs are plain `Serialize` structs so this
/// never fails in practice, but Epic #1357 bans a bare `.unwrap()`/`.expect()`
/// in production — propagating a typed `(StatusCode, String)` keeps the handler
/// total instead of panicking the request task.
fn json_response<T: serde::Serialize>(value: T) -> ApiResult {
    serde_json::to_value(value).map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("serialize response: {e}"),
        )
    })
}

/// The console's view of the running gateway node (ADR 0064 Phase 3, Option B
/// seam).
///
/// The web console reaches the live gateway **only** through this object-safe
/// trait, so the binary's `ServerImpl` god-object never crosses the crate
/// boundary. The binary implements it in `server/src/console_api.rs` and hands
/// the [`router`] an `Arc<dyn ConsoleServer>` ([`ConsoleServerRef`]). Every
/// console handler takes `&dyn ConsoleServer`, and the binary's generated
/// `impl apis::* for ServerImpl` blocks pass `&ServerImpl`, which coerces.
#[async_trait::async_trait]
pub trait ConsoleServer: Send + Sync + 'static {
    /// The read-model projection backing every list/detail view.
    fn store(&self) -> &Arc<ReadModel>;

    /// The store whose progress tells the live feed that data changed. It can
    /// cover more partitions than [`store`](Self::store), and never answers a
    /// read.
    fn change_signal(&self) -> &Arc<ReadModel> {
        self.store()
    }

    /// The partitions whose archived history this node can read, when they are
    /// fewer than those of [`store`](Self::store). An archive never claims to
    /// be complete for any other partition.
    fn archive_partitions(&self) -> Option<std::collections::BTreeSet<u64>> {
        None
    }

    /// The in-memory instance-trace store (studio "Traces" tab).
    fn trace_store(&self) -> &trace::TraceStore;

    /// The static cluster topology (node/partition/replica layout).
    fn cluster_topology(&self) -> &Topology;

    /// The current backpressure SLA mode.
    fn sla_mode(&self) -> SlaMode;

    /// Switch the backpressure SLA mode at runtime.
    async fn switch_sla_mode(&self, mode: SlaMode);

    /// Whether Raft replication is enabled on this node.
    fn raft_enabled(&self) -> bool;

    /// This node's live active-instance backlog, the count its `/metrics`
    /// reports as `nanobpm_active_backlog`.
    fn active_backlog(&self) -> i64;

    /// Per-node recovery counters for the topology dashboard.
    fn recovery_counts(&self) -> RecoveryCounts;

    /// Live Raft leader/term for a partition this node hosts, as
    /// `(current_leader, current_term)`; `None` when the node does not host the
    /// group (the caller then falls back to the static topology leader).
    fn raft_partition_metrics(&self, partition: u64) -> Option<(Option<u32>, u64)>;

    /// Replication lag (Raft log entries behind the leader) of observer `node`
    /// on `partition` (ADR 0072, #3591). Known only on the partition's leader,
    /// so `None` when this node does not lead it or has no replication record
    /// for the observer yet.
    fn observer_replication_lag(&self, partition: u64, node: u32) -> Option<u64>;

    /// Overlay the live engine `Activated` lease state onto a set of job keys for
    /// the instance-detail view. Returns an empty map when this node does not
    /// host the partition (non-leader) — the caller then leaves the read-model
    /// rows as-is.
    async fn instance_job_overlay(&self, partition: u64, keys: Vec<u64>) -> HashMap<u64, LiveJob>;

    /// Where this node reads archived (evicted) history from (#1783).
    fn history_cold(&self) -> nano_server_storage::history_cold::ColdSource;
}

/// A shared, type-erased handle to the gateway node — the console router's axum
/// state (Option B seam, ADR 0064 Phase 3).
pub type ConsoleServerRef = Arc<dyn ConsoleServer>;

/// Mounts the console SPA and its JSON API onto the gateway.
pub fn router(server: ConsoleServerRef) -> Router {
    Router::new()
        .route("/", get(landing))
        .route("/features", get(features))
        .route("/optimization", get(optimization))
        .route("/stack", get(stack))
        .route("/swagger", get(swagger_index))
        .route("/swagger/", get(swagger_index))
        .route("/swagger/{*path}", get(swagger_asset))
        .route("/asyncapi", get(asyncapi_index))
        .route("/asyncapi/", get(asyncapi_index))
        .route("/asyncapi/{*path}", get(asyncapi_asset))
        .route("/docs", get(docs_index))
        .route("/docs/", get(docs_index))
        .route("/docs/{*path}", get(docs_asset))
        // Agent authoring surface (ADR 0051): the "point your agent here" brief
        // and its `llms.txt` discovery index. Rendered live per node (base URL
        // from the request, projects root + packs from disk) so an agent can act
        // with no other context. Hand-wired text responses, not in the OpenAPI
        // spec. Under any console profile these are read-only.
        .route("/agent", get(agent_brief_md))
        .route("/agent/", get(agent_brief_md))
        .route("/agent.md", get(agent_brief_md))
        .route("/llms.txt", get(llms_txt))
        .route("/whitepaper", get(whitepaper_index))
        .route("/whitepaper/", get(whitepaper_index))
        .route(
            "/console/api/gateway-proxy/{*path}",
            get(gateway_proxy)
                .post(gateway_proxy)
                .put(gateway_proxy)
                .delete(gateway_proxy)
                .patch(gateway_proxy),
        )
        // Console App View reverse proxy (ADR 0057, issue #638 — Slice 5). A dumb
        // same-origin passthrough to a *running* app's declared UI port on
        // loopback, so the studio can frame the app's own UI even when the host
        // isn't the user's machine (and without mixed content). It injects no
        // auth (the app authenticates itself). HTTP is proxied directly;
        // WebSocket upgrades are tunneled byte-opaquely to the same port (ADR
        // 0057 §3 amendment, issue #1054). Other Upgrade streams stay refused.
        .route("/console/app-view/{name}", any(app_view_root_redirect))
        .route("/console/app-view/{name}/", any(app_view_proxy_index))
        .route("/console/app-view/{name}/{*rest}", any(app_view_proxy))
        // App-shipped left-rail icon (ADR 0057, issue #638). When a project's
        // `ui.icon` names a project asset path (not a bundled glyph), the rail
        // renders it via <img> from this path-guarded, image-only route.
        .route("/console/app-view-icon/{name}", get(app_view_icon))
        // Streaming / binary / static routes that are intentionally excluded
        // from the console OpenAPI spec stay hand-wired here. Every typed
        // `/console/api/*` operation is served by the generated rust-axum router
        // (see `generated_api` and the merge in `main.rs`).
        .route("/console/api/stream", get(stream))
        .route("/console/api/workers/{name}/logs", get(worker_logs))
        // The vendored `@nanobpm/urban` type surface for the Studio editor's
        // Monaco IntelliSense. Hand-wired (not in the OpenAPI spec) like the
        // embedded worker SDK / Node types it sits beside: a static text asset
        // baked into the binary, served verbatim.
        .route("/console/api/urban-types", get(urban_types))
        // GET on this path returns text OR a binary descriptor via `X-File-*`
        // headers, so it stays hand-wired; PUT/POST/DELETE are owned by the
        // generated router (axum merges the differing methods on the same path).
        .route("/console/api/projects/{name}/file", get(project_file_get))
        .route("/console/api/projects/{name}/logs", get(project_logs))
        .route("/console/api/projects/{name}/export", get(project_export))
        .route(
            "/console/api/projects/{name}/derived-models",
            get(project_derived_models),
        )
        // Loopback-only host filesystem browser for the Import-by-reference
        // picker (ADR 0041). Hand-wired (not in the OpenAPI spec) because it
        // exposes the server's filesystem and is gated on the peer being local.
        .route("/console/api/fs/browse", get(fs_browse))
        .route("/console/api/projects/{name}/pty", get(pty::pty_ws))
        // Terminal enablement: read (informational, ungated) + toggle (loopback
        // -gated, since it turns on a shell). Hand-wired like the other peer-
        // gated endpoints rather than living in the typed OpenAPI spec.
        .route(
            "/console/api/config/terminal",
            get(config_terminal).put(config_terminal_set),
        )
        // Trigger webhook ingress (ADR 0025 phase 2): the universal external
        // emit endpoint. Hand-wired (not in the OpenAPI spec) because it accepts
        // an arbitrary body + custom shared-secret auth and acks after persist.
        // Any external producer — including a pack source driver (§6) — POSTs
        // here. Under the observe profile the console guard refuses it (a
        // mutation), keeping observe truly read-only.
        .route(
            "/console/api/projects/{name}/hooks/{triggerId}",
            axum::routing::post(project_hook),
        )
        .route(
            "/console/api/export-workers-app",
            axum::routing::post(workers_export),
        )
        .route("/console", get(spa_index))
        .route("/console/", get(spa_index))
        .route("/console/{*path}", get(spa_asset))
        .with_state(server)
}

/// Test-only: a minimal router mounting just the trigger ingress route (the
/// real [`project_hook`] handler, which takes no `State`), so a hermetic
/// integration test can drive a pack source's driver end-to-end over HTTP.
#[cfg(test)]
pub(crate) fn test_ingress_router() -> Router {
    Router::new().route(
        "/console/api/projects/{name}/hooks/{triggerId}",
        axum::routing::post(project_hook),
    )
}

// The `*path` catch-all must not swallow `/console/api/*`. axum's matchit router
// ranks literal segments above wildcards, so the API routes above always win;
// the catch-all only handles SPA asset/deep-link requests. The list of
// `/console/api/...` routes is registered explicitly to keep that guarantee
// obvious rather than relying on registration order.

// ---------------------------------------------------------------------------
// Static asset serving (SPA)
// ---------------------------------------------------------------------------

/// Serves `index.html` for the SPA entry points (`/console`, `/console/`).
async fn spa_index(headers: HeaderMap) -> Response {
    serve_embedded("index.html", accepted_encodings(&headers))
}

/// Serves a built asset by path under `/console/`. Unknown paths that are not
/// API routes fall back to `index.html` so client-side routing (deep links like
/// `/console/explorer`) works on a full-page load.
async fn spa_asset(
    axum::extract::Path(path): axum::extract::Path<String>,
    headers: HeaderMap,
) -> Response {
    let path = path.trim_start_matches('/');
    let enc = accepted_encodings(&headers);
    if Assets::get(path).is_some() {
        serve_embedded(path, enc)
    } else if is_auth_route(path) {
        // `/console/auth/*` is the login router's namespace. When no login is
        // mounted it answers a definitive 404 (never the SPA shell), so the
        // console can tell "no console login" from an HTML error page served
        // by a proxy in front of the gateway (#2854).
        StatusCode::NOT_FOUND.into_response()
    } else {
        // SPA fallback: let the client router resolve the route.
        serve_embedded("index.html", enc)
    }
}

/// Whether `path` (below `/console/`) is in the login router's namespace.
fn is_auth_route(path: &str) -> bool {
    path == "auth" || path.starts_with("auth/")
}

/// Looks an asset up in the embedded bundle and returns it with a guessed
/// content type. Serving order (ADR 0034):
///   1. a build-time precompressed sibling — `<path>.br` (Brotli) or `<path>.gz`
///      (gzip) — when the client accepts that encoding. These are produced by
///      `console/scripts/precompress.mjs` at max quality, so the gateway streams
///      them with zero compression CPU on the hot path.
///   2. otherwise the raw asset, gzip-ed on the fly when worth it. This keeps
///      CI's stub bundle (no siblings) and any hand-built `dist` working.
///   3. otherwise the raw bytes.
fn serve_embedded(path: &str, enc: AcceptedEncodings) -> Response {
    if enc.br
        && let Some(resp) = precompressed_sibling(path, "br")
    {
        return resp;
    }
    if enc.gzip
        && let Some(resp) = precompressed_sibling(path, "gzip")
    {
        return resp;
    }
    match Assets::get(path) {
        Some(content) => {
            let mime = mime_guess::from_path(path).first_or_octet_stream();
            let mime_str = mime.as_ref().to_string();
            let bytes = content.data.into_owned();
            if enc.gzip
                && is_compressible(&mime_str)
                && bytes.len() >= 1024
                && let Some(gz) = gzip(&bytes)
            {
                return (
                    [
                        (header::CONTENT_TYPE, mime_str),
                        (header::CONTENT_ENCODING, "gzip".to_string()),
                        (header::VARY, "Accept-Encoding".to_string()),
                    ],
                    gz,
                )
                    .into_response();
            }
            (
                [
                    (header::CONTENT_TYPE, mime_str),
                    (header::VARY, "Accept-Encoding".to_string()),
                ],
                bytes,
            )
                .into_response()
        }
        None => (
            StatusCode::NOT_FOUND,
            "console assets not found — build the frontend first (`make console` or \
             `cd console && npm install && npm run build`)",
        )
            .into_response(),
    }
}

/// Serves a build-time precompressed sibling of `path` (`<path>.br` or
/// `<path>.gz`) if one is embedded, returning `None` so the caller falls back
/// when it is absent. `encoding` is the `Content-Encoding` token (`"br"` /
/// `"gzip"`); the content type is guessed from the *original* path so a
/// `foo.js.br` is still served as JavaScript.
fn precompressed_sibling(path: &str, encoding: &str) -> Option<Response> {
    let sibling = format!("{path}.{}", if encoding == "br" { "br" } else { "gz" });
    let content = Assets::get(&sibling)?;
    let mime = mime_guess::from_path(path)
        .first_or_octet_stream()
        .as_ref()
        .to_string();
    Some(
        (
            [
                (header::CONTENT_TYPE, mime),
                (header::CONTENT_ENCODING, encoding.to_string()),
                (header::VARY, "Accept-Encoding".to_string()),
            ],
            content.data.into_owned(),
        )
            .into_response(),
    )
}

/// The content encodings a client advertised in `Accept-Encoding`.
#[derive(Clone, Copy)]
struct AcceptedEncodings {
    br: bool,
    gzip: bool,
}

/// Parses `Accept-Encoding` into the subset of encodings we can serve. `q=0`
/// niceties are ignored — clients that list an encoding at all accept it.
fn accepted_encodings(headers: &HeaderMap) -> AcceptedEncodings {
    let mut enc = AcceptedEncodings {
        br: false,
        gzip: false,
    };
    if let Some(val) = headers
        .get(header::ACCEPT_ENCODING)
        .and_then(|v| v.to_str().ok())
    {
        for token in val.split(',') {
            match token.trim().split(';').next().map(str::trim) {
                Some("br") => enc.br = true,
                Some("gzip") => enc.gzip = true,
                _ => {}
            }
        }
    }
    enc
}

/// Whether a MIME type benefits from gzip (text-like, JS/JSON, wasm, SVG).
/// Already-compressed binaries (png/woff2/…) are left untouched.
fn is_compressible(mime: &str) -> bool {
    mime.starts_with("text/")
        || matches!(
            mime,
            "application/javascript" | "application/json" | "application/wasm" | "image/svg+xml"
        )
}

/// Gzip a byte slice; returns `None` on the (unexpected) encoder failure so the
/// caller transparently falls back to the uncompressed body.
fn gzip(bytes: &[u8]) -> Option<Vec<u8>> {
    use std::io::Write;

    use flate2::{Compression, write::GzEncoder};
    let mut enc = GzEncoder::new(Vec::new(), Compression::default());
    enc.write_all(bytes).ok()?;
    enc.finish().ok()
}

// ---------------------------------------------------------------------------
// Landing page + Swagger UI (root-level, console feature only)
// ---------------------------------------------------------------------------

/// Serves the standalone marketing landing page at `/`.
async fn landing() -> Response {
    (
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        LANDING_PAGE.as_str(),
    )
        .into_response()
}

/// Serves the standalone feature-comparison page at `/features`.
async fn features() -> Response {
    (
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        FEATURES_HTML,
    )
        .into_response()
}

/// Serves the standalone runtime process-optimization explainer at
/// `/optimization`.
async fn optimization() -> Response {
    (
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        OPTIMIZATION_HTML,
    )
        .into_response()
}

/// Serves the standalone stack-positioning page at `/stack`.
async fn stack() -> Response {
    (
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        STACK_PAGE.as_str(),
    )
        .into_response()
}

#[cfg(test)]
mod spa_auth_namespace_tests {
    use super::*;

    /// #2854: with no login router mounted, `/console/auth/*` is a definitive
    /// 404 rather than the SPA shell, so the console can tell "no login" from
    /// a proxy's HTML error page.
    #[tokio::test]
    async fn auth_paths_never_fall_back_to_the_spa_shell() {
        for p in ["auth", "auth/config", "auth/login"] {
            let r = spa_asset(axum::extract::Path(p.to_string()), HeaderMap::new()).await;
            assert_eq!(r.status(), StatusCode::NOT_FOUND, "{p}");
        }
        assert!(!is_auth_route("authors"));
        assert!(!is_auth_route("apps/auth"));
    }
}

#[cfg(test)]
mod landing_page_tests {
    use super::*;

    #[test]
    fn landing_html_carries_exactly_one_videos_marker() {
        assert_eq!(
            LANDING_HTML.matches(VIDEOS_MARKER).count(),
            1,
            "landing.html must contain the {VIDEOS_MARKER} marker exactly once",
        );
    }

    #[tokio::test]
    async fn served_landing_page_splices_the_videos_section() {
        let res = landing().await;
        let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .expect("landing body");
        let page = std::str::from_utf8(&bytes).expect("utf-8 landing page");
        assert!(
            !page.contains(VIDEOS_MARKER),
            "served / page still contains the un-substituted videos marker",
        );
        assert!(page.contains("@generated by website/build.mjs from website/data/videos.json"));
        assert!(page.contains("<section class=\"videos\" id=\"videos\""));
        assert!(page.contains("<h2 id=\"videos-title\">Videos</h2>"));
    }

    /// Regression (PR #1356 review): the landing page used to lock the viewport
    /// (`overflow: hidden` on `html, body` + a fixed `height: 100%` centered
    /// `.wrap`), so in short or zoomed windows the Videos section (and any
    /// growing content) was clipped with no way to scroll to it. Guard the
    /// whole class: the page must scroll vertically, the wrapper must be able
    /// to grow past the viewport, and centering must not push content off-top.
    #[test]
    fn landing_layout_never_clips_overflowing_content() {
        let css = LANDING_HTML.split("</style>").next().expect("inline style");
        let rule = |sel: &str| -> String {
            let start = css
                .find(&format!("{sel} {{"))
                .unwrap_or_else(|| panic!("{sel} rule"));
            let body = &css[start..];
            body[..body.find('}').unwrap()].to_string()
        };
        let root = rule("body");
        assert!(
            !root.contains("overflow: hidden"),
            "html/body must not hide overflow: {root}"
        );
        assert!(
            root.contains("overflow-y: auto"),
            "html/body must scroll vertically: {root}"
        );
        let wrap = rule(".wrap");
        assert!(
            !wrap.contains("\n        height: 100%"),
            ".wrap must not be capped at viewport height: {wrap}"
        );
        assert!(
            wrap.contains("min-height: 100%"),
            ".wrap must fill at least the viewport: {wrap}"
        );
        assert!(
            wrap.contains("justify-content: safe center"),
            ".wrap centering must be overflow-safe: {wrap}"
        );
        assert!(
            wrap.contains("padding-bottom"),
            ".wrap must clear the fixed footer: {wrap}"
        );
    }

    #[test]
    #[should_panic(expected = "missing the <!--VIDEOS_SECTION--> marker")]
    fn splice_panics_on_missing_marker() {
        splice_once("<p>no marker</p>", "x.html", VIDEOS_MARKER, "frag");
    }

    #[test]
    #[should_panic(expected = "more than once")]
    fn splice_panics_on_duplicate_marker() {
        splice_once(
            "<!--VIDEOS_SECTION--><!--VIDEOS_SECTION-->",
            "x.html",
            VIDEOS_MARKER,
            "frag",
        );
    }
}

#[cfg(test)]
mod stack_page_tests {
    use super::*;

    #[test]
    fn stack_html_carries_the_landscape_marker() {
        // The single-source-of-truth splice depends on this marker existing; if a
        // future edit drops it, STACK_PAGE's split_once finds no match and panics
        // on first request. This test catches that at test time instead.
        assert!(
            STACK_HTML.contains(LANDSCAPE_MARKER),
            "stack.html must contain the {LANDSCAPE_MARKER} landscape-table marker",
        );
    }

    #[test]
    fn stack_html_carries_exactly_one_landscape_marker() {
        // STACK_PAGE splices via split_once and panics on a duplicate marker, so a
        // second marker would inject the table twice (loudly). Guard the invariant
        // here too so the failure is caught at test time, not first request.
        assert_eq!(
            STACK_HTML.matches(LANDSCAPE_MARKER).count(),
            1,
            "stack.html must contain the {LANDSCAPE_MARKER} landscape-table marker exactly once",
        );
    }

    #[test]
    fn assembled_page_injects_the_generated_table_and_drops_the_marker() {
        let page = STACK_PAGE.as_str();
        assert!(
            !page.contains(LANDSCAPE_MARKER),
            "assembled /stack page still contains the un-substituted marker",
        );
        // Structural markers that only exist in the generated landscape artifact
        // (landscape.gen.html) must be present after injection. Assert on the
        // artifact's stable scaffolding — its `@generated` provenance header and
        // table structure — rather than specific positioning copy from
        // website/data/landscape.json, so edits to that copy don't break this
        // splice test.
        assert!(page.contains("@generated by website/build.mjs"));
        assert!(page.contains("<table class=\"landscape\">"));
        assert!(page.contains("<th scope=\"row\" class=\"feature\">"));
    }
}

/// Reconstructs the `scheme://host` base URL a client used to reach this node,
/// from the request headers, so a served document can print URLs the caller can
/// actually reach (through whatever proxy/host mapping is in front of us).
///
/// Prefers `X-Forwarded-Proto`/`Host` (set by a reverse proxy); falls back to the
/// `Host` header with an `http` scheme, and finally to `http://localhost` when no
/// host is advertised at all. No trailing slash. `native_tls` forces `https`:
/// the request reached the native-TLS listener over TLS (see
/// [`arrived_over_native_tls`]).
fn request_base_url(headers: &HeaderMap, native_tls: bool) -> String {
    let host = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .filter(|h| !h.is_empty())
        .unwrap_or("localhost");
    // Only honour a forwarded scheme we actually emit URLs for; a misconfigured
    // proxy (or a hostile client) supplying anything else must not leak into the
    // links a downstream agent might auto-follow. Normalised to canonical case.
    let scheme = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(',').next())
        .map(str::trim)
        .filter(|s| s.eq_ignore_ascii_case("https"))
        .map(|_| "https")
        .unwrap_or(if native_tls { "https" } else { "http" });
    format!("{scheme}://{host}")
}

/// Whether a request reached the native-TLS public listener over TLS (issue
/// #2627). That listener serves plaintext to loopback peers only, so a
/// non-loopback peer there is TLS. A loopback peer is reported as plaintext:
/// `http` links stay reachable for it either way.
fn arrived_over_native_tls(extensions: &axum::http::Extensions) -> bool {
    extensions
        .get::<nano_server_net::NativeTlsListener>()
        .is_some()
        && extensions
            .get::<ConnectInfo<nano_server_net::PeerAddr>>()
            .is_some_and(|ConnectInfo(peer)| !peer.0.ip().to_canonical().is_loopback())
}

/// Serves the agent authoring brief (ADR 0051) at `/agent` (+ `/agent.md`) — the
/// "point your agent here" Markdown, rendered live for this node.
async fn agent_brief_md(extensions: axum::http::Extensions, headers: HeaderMap) -> Response {
    let base = request_base_url(&headers, arrived_over_native_tls(&extensions));
    let body = agent_brief::render(&base);
    serve_text("text/markdown; charset=utf-8", body, &headers)
}

/// Serves the `/llms.txt` discovery index (ADR 0051): a short, link-first pointer
/// at the agent brief and this node's machine-readable specs.
async fn llms_txt(extensions: axum::http::Extensions, headers: HeaderMap) -> Response {
    let base = request_base_url(&headers, arrived_over_native_tls(&extensions));
    let body = agent_brief::render_llms_txt(&base);
    serve_text("text/plain; charset=utf-8", body, &headers)
}

/// Serves a freshly-rendered text body with the given content type, gzipping it
/// when the client advertised `gzip` (these documents are regenerated per
/// request, so they are not pre-compressed like the embedded SPA assets).
fn serve_text(content_type: &'static str, body: String, headers: &HeaderMap) -> Response {
    // Regenerated per request (base URL, packs, templates are node/request
    // specific), so an intermediary must never cache and replay one host's or
    // client's variant to another. `Vary: Accept-Encoding` is set on both branches
    // so the encoding negotiation is honoured regardless of which we return.
    let enc = accepted_encodings(headers);
    if enc.gzip
        && let Some(gz) = gzip(body.as_bytes())
    {
        return (
            [
                (header::CONTENT_TYPE, content_type),
                (header::CONTENT_ENCODING, "gzip"),
                (header::VARY, "Accept-Encoding"),
                (header::CACHE_CONTROL, "no-store"),
            ],
            gz,
        )
            .into_response();
    }
    (
        [
            (header::CONTENT_TYPE, content_type),
            (header::VARY, "Accept-Encoding"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        body,
    )
        .into_response()
}

/// Serves the Swagger UI shell at `/swagger`.
async fn swagger_index(headers: HeaderMap) -> Response {
    serve_embedded("swagger/index.html", accepted_encodings(&headers))
}

/// Serves Swagger UI assets and the bundled OpenAPI spec under `/swagger/`. All
/// files (the UI assets and `openapi.json`) are built into the frontend bundle
/// under `dist/swagger/`.
async fn swagger_asset(
    axum::extract::Path(path): axum::extract::Path<String>,
    headers: HeaderMap,
) -> Response {
    let path = path.trim_start_matches('/');
    serve_embedded(&format!("swagger/{path}"), accepted_encodings(&headers))
}

/// Serves the Falcon Protocol reference (AsyncAPI) at `/asyncapi`. The
/// page is generated at build time from `docs/falcon.asyncapi.yaml`
/// (see `console/scripts/copy-asyncapi.mjs`) into `dist/asyncapi/index.html`.
async fn asyncapi_index(headers: HeaderMap) -> Response {
    serve_embedded("asyncapi/index.html", accepted_encodings(&headers))
}

/// Serves any further assets under `/asyncapi/` (the page is currently a single
/// self-contained `index.html`, but this keeps the route shape parallel to
/// `/swagger/`).
async fn asyncapi_asset(
    axum::extract::Path(path): axum::extract::Path<String>,
    headers: HeaderMap,
) -> Response {
    let path = path.trim_start_matches('/');
    serve_embedded(&format!("asyncapi/{path}"), accepted_encodings(&headers))
}

/// Serves the bundled documentation website at `/docs`. The pages are generated
/// at build time from `README.md` (see `console/scripts/build-docs.mjs`) into
/// `dist/docs/*.html`, one page per README H2 section.
async fn docs_index(headers: HeaderMap) -> Response {
    serve_embedded("docs/index.html", accepted_encodings(&headers))
}

/// Serves a documentation page (or asset) under `/docs/`. Page links are
/// extensionless (`/docs/usage`), so a trailing `.html` is added when the path
/// carries no file extension; explicit asset paths pass through unchanged.
async fn docs_asset(
    axum::extract::Path(path): axum::extract::Path<String>,
    headers: HeaderMap,
) -> Response {
    let path = path.trim_start_matches('/').trim_end_matches('/');
    let enc = accepted_encodings(&headers);
    if path.is_empty() {
        return serve_embedded("docs/index.html", enc);
    }
    let last = path.rsplit('/').next().unwrap_or(path);
    let key = if last.contains('.') {
        format!("docs/{path}")
    } else {
        format!("docs/{path}.html")
    };
    serve_embedded(&key, enc)
}

/// Serves the bundled whitepaper at `/whitepaper`. The page is generated at
/// build time from `docs/whitepaper.md` (see
/// `console/scripts/build-whitepaper.mjs`) into `dist/whitepaper/index.html`, so
/// it refreshes on every console build and is embedded in the release binary.
async fn whitepaper_index(headers: HeaderMap) -> Response {
    serve_embedded("whitepaper/index.html", accepted_encodings(&headers))
}

#[derive(Serialize)]
pub struct TopologyDto {
    /// This gateway node's id.
    node_id: u32,
    num_nodes: u32,
    num_partitions: u64,
    replication_factor: u32,
    /// Whether per-partition Raft replication is active on this node.
    raft_enabled: bool,
    gateway_version: String,
    nodes: Vec<NodeDto>,
    partitions: Vec<PartitionDto>,
}

#[derive(Serialize)]
struct NodeDto {
    node_id: u32,
    /// `http://host:port` base URL (empty for self in a single-node cluster).
    address: String,
    is_self: bool,
    /// A non-voting observer node (ADR 0072): it replicates every partition as
    /// a Raft learner and never owns, leads or votes.
    is_observer: bool,
}

/// One observer's replica of a partition (ADR 0072, #3591).
#[derive(Serialize)]
struct ObserverReplicaDto {
    node_id: u32,
    /// Raft log entries behind the leader. Only the partition's leader knows
    /// it, so `None` when the answering gateway does not lead the partition.
    replication_lag: Option<u64>,
}

#[derive(Serialize)]
struct PartitionDto {
    /// 1-based partition id (Camunda display convention).
    partition_id: u64,
    /// Nodes replicating this partition.
    replicas: Vec<u32>,
    /// The static owner (preferred leader) of this partition.
    owner: u32,
    /// The current serving leader: the live Raft leader when Raft is active,
    /// otherwise the static owner.
    leader: Option<u32>,
    /// Live Raft term for this partition's group (when Raft is active here).
    raft_term: Option<u64>,
    /// `true` when the partition is being served by a failover incumbent rather
    /// than its owner (the live leader differs from the owner). While `true` the
    /// owner is down or catching up — the cluster is not fully rebalanced. Only
    /// meaningful for partitions this node hosts a Raft group for; `false`
    /// otherwise (this node can't observe their live leader).
    recovering: bool,
    /// The observer nodes replicating this partition as learners (ADR 0072),
    /// with their lag. Observers are never in `replicas`.
    observers: Vec<ObserverReplicaDto>,
}

/// `GET /console/api/topology` — the cluster/topology view's data source.
pub fn topology(server: &dyn ConsoleServer) -> TopologyDto {
    let topology = server.cluster_topology();
    let num_nodes = topology.num_nodes();
    let num_partitions = topology.num_partitions;
    let raft_on = server.raft_enabled();

    let nodes: Vec<NodeDto> = (0..num_nodes)
        .map(|node| NodeDto {
            node_id: node,
            address: topology.peer_addr(node).unwrap_or("").to_string(),
            is_self: node == topology.node_id,
            is_observer: topology.is_observer(node),
        })
        .collect();

    let partitions: Vec<PartitionDto> = (0..num_partitions)
        .map(|p| {
            let owner = topology.owner_of(p);
            // Prefer the live Raft leader/term when this node hosts the group;
            // fall back to the static topology leader otherwise.
            let (leader, term, hosted) = match server.raft_partition_metrics(p) {
                Some((leader, term)) => (leader, Some(term), true),
                None => (Some(topology.leader_of(p)), None, false),
            };
            // A partition is "recovering" when we can see its live leader (we host
            // the group) and it is not its owner — a failover incumbent is serving
            // it while the owner is down or catching up.
            let recovering = hosted && leader != Some(owner);
            PartitionDto {
                partition_id: p + 1,
                replicas: topology.replicas_of(p),
                owner,
                leader,
                raft_term: term,
                recovering,
                observers: topology
                    .observers
                    .iter()
                    .map(|&node_id| ObserverReplicaDto {
                        node_id,
                        replication_lag: server.observer_replication_lag(p, node_id),
                    })
                    .collect(),
            }
        })
        .collect();

    TopologyDto {
        node_id: topology.node_id,
        num_nodes,
        num_partitions,
        replication_factor: topology.effective_rf(),
        raft_enabled: raft_on,
        gateway_version: env!("NANOBPM_VERSION").to_string(),
        nodes,
        partitions,
    }
}

// ---------------------------------------------------------------------------
// Cluster health (live per-node liveness probe)
// ---------------------------------------------------------------------------

/// Live health of every node in the cluster, as seen from this gateway. Unlike
/// [`topology`] (which reports the *configured* membership), this actively
/// probes each peer's always-on `GET /v2/topology` to report whether it is
/// reachable right now, its gateway version, and the round-trip latency.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ClusterHealthDto {
    checked_at_ms: u64,
    nodes: Vec<NodeHealthDto>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct NodeHealthDto {
    node_id: u32,
    /// `http://host:port` base URL (empty for self in a single-node cluster).
    address: String,
    is_self: bool,
    /// Whether the node answered the probe within the timeout.
    reachable: bool,
    /// The node's reported gateway version (when reachable).
    version: Option<String>,
    /// Probe round-trip time in milliseconds (when reachable).
    latency_ms: Option<u64>,
    /// Why the probe failed (when unreachable).
    error: Option<String>,
}

/// Per-peer probe timeout. Generous enough for a loaded node to answer, short
/// enough that one dead peer doesn't stall the whole health response (all peers
/// are probed concurrently, so the endpoint resolves in ~one timeout at worst).
const HEALTH_PROBE_TIMEOUT: Duration = Duration::from_millis(1500);

/// `GET /console/api/cluster/health` — probes every peer concurrently and
/// reports live reachability/version/latency. Self is reported without a network
/// round-trip (it is, by definition, up and serving this request).
pub async fn cluster_health(server: &dyn ConsoleServer) -> ClusterHealthDto {
    let topology = server.cluster_topology();
    let self_id = topology.node_id;
    let self_version = env!("NANOBPM_VERSION").to_string();
    let num_nodes = topology.num_nodes();

    let probes = (0..num_nodes).map(|node| {
        let is_self = node == self_id;
        let address = topology.peer_addr(node).unwrap_or("").to_string();
        let self_version = self_version.clone();
        async move {
            if is_self {
                return NodeHealthDto {
                    node_id: node,
                    address,
                    is_self: true,
                    reachable: true,
                    version: Some(self_version),
                    latency_ms: Some(0),
                    error: None,
                };
            }
            match probe_peer(&address).await {
                Ok((version, latency)) => NodeHealthDto {
                    node_id: node,
                    address,
                    is_self: false,
                    reachable: true,
                    version,
                    latency_ms: Some(latency.as_millis() as u64),
                    error: None,
                },
                Err(err) => NodeHealthDto {
                    node_id: node,
                    address,
                    is_self: false,
                    reachable: false,
                    version: None,
                    latency_ms: None,
                    error: Some(err),
                },
            }
        }
    });

    let nodes = futures_util::future::join_all(probes).await;
    let checked_at_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);

    Json(ClusterHealthDto {
        checked_at_ms,
        nodes,
    })
    .0
}

/// Probes one peer's `GET {base_url}/v2/topology`, returning its reported
/// `gatewayVersion` and the round-trip latency. HTTP/1.1, over TLS for
/// `https://` peers (cluster TLS, #2302). Any transport error, non-2xx
/// status, or timeout is mapped to a short human-readable string.
async fn probe_peer(base_url: &str) -> Result<(Option<String>, Duration), String> {
    if base_url.is_empty() {
        return Err("no address configured".to_string());
    }

    // One peer GET path (authenticated as a cluster peer) for every probe.
    let started = std::time::Instant::now();
    let (status, body) = peer_http_get(base_url, "/v2/topology").await?;

    if !status.is_success() {
        return Err(format!("HTTP {}", status.as_u16()));
    }

    // gatewayVersion is best-effort: a reachable node with an unparseable body
    // is still "up", just without a version string.
    let version = serde_json::from_slice::<serde_json::Value>(&body)
        .ok()
        .and_then(|v| {
            v.get("gatewayVersion")
                .and_then(|s| s.as_str())
                .map(str::to_string)
        });

    Ok((version, started.elapsed()))
}

// ---------------------------------------------------------------------------
// Cross-origin gateway proxy
// ---------------------------------------------------------------------------

/// Same-origin proxy for arbitrary Camunda REST calls (e.g. `/v2/deployments`,
/// `/v2/process-instances`) targeting a **foreign** gateway — typically a
/// Camunda 8 self-managed cluster running on a different port than the Nano
/// console. Browsers block direct cross-origin `fetch()` unless the target
/// gateway serves CORS headers, which stock `c8run` does not; routing the
/// request through this proxy sidesteps that requirement by making the call
/// server-side.
///
/// Contract:
/// - Client sends `{METHOD} /console/api/gateway-proxy/{path}` with header
///   `X-Gateway-Target: http(s)://host[:port]` and the original request body.
/// - Server forwards `{METHOD} {target}/{path}` verbatim (body + content-type +
///   authorization pass through) and streams the upstream status + body back.
/// - No caching, no rewriting — this is a dumb pass-through so the Camunda
///   REST semantics are unchanged.
///
/// This is deliberately generic (one handler for all `/v2/*`) rather than
/// endpoint-specific: we don't want to grow a shim every time the Camunda REST
/// surface adds a route.
async fn gateway_proxy(
    Path(rest): Path<String>,
    method: axum::http::Method,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let target = match headers
        .get("x-gateway-target")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
    {
        Some(t) if !t.is_empty() => t.trim_end_matches('/').to_string(),
        _ => {
            return (
                StatusCode::BAD_REQUEST,
                "missing or empty X-Gateway-Target header",
            )
                .into_response();
        }
    };

    if !(target.starts_with("http://") || target.starts_with("https://")) {
        return (
            StatusCode::BAD_REQUEST,
            "X-Gateway-Target must be an absolute http(s) URL",
        )
            .into_response();
    }

    // Issue #2299: only allowlisted targets, never this server itself.
    let parsed = match reqwest::Url::parse(&target) {
        Ok(u) => u,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                format!("bad X-Gateway-Target: {e}"),
            )
                .into_response();
        }
    };
    let (Some(host), Some(port)) = (parsed.host_str(), parsed.port_or_known_default()) else {
        return (StatusCode::BAD_REQUEST, "X-Gateway-Target needs a host").into_response();
    };
    let allowlist = std::env::var(GATEWAY_PROXY_TARGETS_ENV).unwrap_or_default();
    if !gateway_proxy_target_allowed(&parsed, &allowlist) {
        return (
            StatusCode::FORBIDDEN,
            format!(
                "gateway proxy target {target} is not allowed: only loopback gateways or \
                 origins listed in {GATEWAY_PROXY_TARGETS_ENV} may be proxied"
            ),
        )
            .into_response();
    }
    // Resolve ONCE, validate those addresses, and pin them into the client
    // (issue #2299): a separate resolution by reqwest could be rebound to a
    // local address after the self-target check passed.
    let Some(resolved) = local_operator::resolve_host(host, port).await else {
        return (
            StatusCode::BAD_GATEWAY,
            format!("gateway proxy target host {host} does not resolve"),
        )
            .into_response();
    };
    if local_operator::targets_self(&resolved, port, &local_operator::registered_self_ports()) {
        return (
            StatusCode::FORBIDDEN,
            "the gateway proxy cannot target this server itself",
        )
            .into_response();
    }
    let pinned: Vec<std::net::SocketAddr> = resolved
        .iter()
        .map(|ip| std::net::SocketAddr::new(*ip, port))
        .collect();

    let url = format!("{target}/{rest}");
    let client = match nano_tls::reqwest_client_builder()
        .resolve_to_addrs(host, &pinned)
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(30))
        .build()
    {
        Ok(c) => c,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("proxy client init: {e}"),
            )
                .into_response();
        }
    };

    let up_method = match reqwest::Method::from_bytes(method.as_str().as_bytes()) {
        Ok(m) => m,
        Err(e) => {
            return (StatusCode::BAD_REQUEST, format!("bad method: {e}")).into_response();
        }
    };

    let mut req = client.request(up_method, &url);
    // Forward only the request-shaping headers we actually need. Hop-by-hop
    // headers (Host, Connection, Content-Length) are dropped so reqwest can
    // recompute them for the upstream connection.
    for name in [header::CONTENT_TYPE, header::ACCEPT, header::AUTHORIZATION] {
        if let Some(v) = headers.get(&name) {
            req = req.header(name, v);
        }
    }
    req = req.header(local_operator::PROXIED_HEADER, "1");
    if !body.is_empty() {
        req = req.body(body.to_vec());
    }

    let upstream = match req.send().await {
        Ok(r) => r,
        Err(e) => {
            return (StatusCode::BAD_GATEWAY, format!("upstream {url}: {e}")).into_response();
        }
    };

    let status =
        StatusCode::from_u16(upstream.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    let ct = upstream.headers().get(header::CONTENT_TYPE).cloned();
    let cd = upstream.headers().get(header::CONTENT_DISPOSITION).cloned();
    // Redirects are not followed (issue #2299), so the client must get the
    // destination: same-target locations are mapped back through the proxy.
    let location = upstream
        .headers()
        .get(header::LOCATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| gateway_proxy_rewrite_location(v, upstream.url(), &parsed))
        .and_then(|v| axum::http::HeaderValue::from_str(&v).ok());
    let bytes = match read_capped(upstream, GATEWAY_PROXY_MAX_RESPONSE_BYTES).await {
        Ok(b) => b,
        Err(e) => return (StatusCode::BAD_GATEWAY, e).into_response(),
    };

    let mut out = Response::new(axum::body::Body::from(bytes));
    *out.status_mut() = status;
    if let Some(v) = ct {
        out.headers_mut().insert(header::CONTENT_TYPE, v);
    }
    if let Some(v) = cd {
        out.headers_mut().insert(header::CONTENT_DISPOSITION, v);
    }
    if let Some(v) = location {
        out.headers_mut().insert(header::LOCATION, v);
    }
    out
}

/// Map an upstream redirect `location` (resolved against the request `url`)
/// for the gateway-proxy client: a destination on the proxied `target`
/// (same origin, under its base path) becomes the matching
/// `/console/api/gateway-proxy/...` path; any other destination is returned
/// absolute. `None` only when the location cannot be parsed.
fn gateway_proxy_rewrite_location(
    location: &str,
    url: &reqwest::Url,
    target: &reqwest::Url,
) -> Option<String> {
    let dest = url.join(location).ok()?;
    let base = target.path().trim_end_matches('/');
    if dest.origin() == target.origin() {
        let path = dest.path();
        let rest = if base.is_empty() {
            Some(path)
        } else {
            path.strip_prefix(base)
                .filter(|r| r.is_empty() || r.starts_with('/'))
        };
        if let Some(rest) = rest {
            let mut out = format!(
                "/console/api/gateway-proxy/{}",
                rest.trim_start_matches('/')
            );
            if let Some(q) = dest.query() {
                out.push('?');
                out.push_str(q);
            }
            return Some(out);
        }
    }
    Some(dest.to_string())
}

/// Env var: comma-separated origins (`https://host:port`) the gateway proxy may
/// target besides loopback gateways (issue #2299).
pub const GATEWAY_PROXY_TARGETS_ENV: &str = "NANOBPM_GATEWAY_PROXY_TARGETS";

/// Largest upstream response the gateway proxy buffers (issue #2299).
const GATEWAY_PROXY_MAX_RESPONSE_BYTES: usize = 32 * 1024 * 1024;

/// Whether the gateway proxy may target `url`: a loopback host (a local
/// `c8run`, the documented use) or an origin in the comma-separated
/// `allowlist`. The self-target refusal is applied separately.
fn gateway_proxy_target_allowed(url: &reqwest::Url, allowlist: &str) -> bool {
    let Some(host) = url.host_str() else {
        return false;
    };
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    let loopback = bare.eq_ignore_ascii_case("localhost")
        || bare
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.to_canonical().is_loopback());
    if loopback {
        return true;
    }
    let origin = url.origin().ascii_serialization();
    allowlist
        .split(',')
        .map(|o| o.trim().trim_end_matches('/'))
        .any(|o| !o.is_empty() && o.eq_ignore_ascii_case(&origin))
}

/// Reads an upstream body, failing once it exceeds `cap` bytes.
async fn read_capped(upstream: reqwest::Response, cap: usize) -> Result<Vec<u8>, String> {
    if upstream.content_length().is_some_and(|n| n > cap as u64) {
        return Err(format!("upstream response exceeds {cap} bytes"));
    }
    let mut out = Vec::new();
    let mut stream = upstream.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|e| format!("upstream read: {e}"))?;
        if out.len().saturating_add(chunk.len()) > cap {
            return Err(format!("upstream response exceeds {cap} bytes"));
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Console App View reverse proxy (ADR 0057, issue #638 — Slice 5)
//
// A same-origin HTTP passthrough to a *running* app's declared UI port on
// loopback. Same-origin (posture A) so the console can embed the app in a
// sandboxed iframe without mixed-content or cross-origin fetch breakage; the
// app authenticates itself (the console injects no credentials) and we never
// proxy its WebSocket / SSE stream (ADR 0057 §3 — WS deferred, replies 501).

/// Request headers we must never forward verbatim to the upstream: hop-by-hop
/// headers (recomputed per-connection) plus `accept-encoding` — reqwest is
/// built without the `gzip` feature so it can't transparently decode a
/// compressed body, and we forward the body untouched. Forcing identity keeps
/// the response coherent (no `content-encoding` lie).
/// Request headers we must never forward verbatim to the upstream: hop-by-hop
/// headers are recomputed per-connection. `accept-encoding` IS forwarded so the
/// app can compress — reqwest is built without any decode feature, so it hands
/// back the coded bytes untouched and we relay `content-encoding` verbatim (see
/// [`app_view_strip_response_header`]), keeping metadata and body coherent.
/// Client-supplied [`FORWARDING_HEADERS`] are dropped too (issue #2299
/// review): the app must never see a caller-spoofed address.
fn app_view_strip_request_header(name: &str) -> bool {
    matches!(
        name,
        "host"
            | "connection"
            | "keep-alive"
            | "proxy-connection"
            | "transfer-encoding"
            | "te"
            | "trailer"
            | "upgrade"
            | "content-length"
            | APP_VIEW_PREFIX_HEADER
    ) || FORWARDING_HEADERS.contains(&name)
}

/// The request header carrying the proxy's public path prefix upstream (issue
/// #1038), so a proxied app can reconstruct its own public URL. Always stripped
/// from the client request (see [`app_view_strip_request_header`]) and set by
/// the proxy itself, so an app only ever sees the proxy's own value.
const APP_VIEW_PREFIX_HEADER: &str = "x-forwarded-prefix";

/// The public path prefix an app is served under through the app-view proxy:
/// `/console/app-view/{name}`. The single source for both the request-side
/// `X-Forwarded-Prefix` and the response-side `Location` rewrite. `name` must
/// already have passed [`workspace::is_safe_name`].
fn app_view_public_prefix(name: &str) -> String {
    format!("/console/app-view/{name}")
}

/// Response headers we must not copy back: hop-by-hop, length/transfer framing
/// (the body is re-streamed by axum), the framing guards (`x-frame-options`,
/// `content-security-policy*`) that would otherwise stop the console from
/// embedding the app, and `service-worker-allowed` (a framed app must not be
/// able to widen a service-worker scope beyond its own proxy path onto the
/// console origin), and `clear-site-data` (its `"cookies"` directive clears
/// cookies for the whole registered domain, so an app could wipe the
/// console's session cookie despite `set-cookie` filtering), and
/// `x-accel-*` (a reverse proxy such as NGINX in front of the gateway treats
/// `X-Accel-Redirect` and its siblings as internal routing instructions, so an
/// app could route outside the app-view proxy boundary). CSP is dropped wholesale rather than surgically edited: an
/// app's own CSP has no authority over the console origin that now frames it,
/// and partial rewriting is error-prone. `content-encoding` is deliberately
/// NOT stripped — reqwest doesn't decode it, so the relayed bytes still match.
fn app_view_strip_response_header(name: &str) -> bool {
    matches!(
        name,
        "connection"
            | "keep-alive"
            | "proxy-connection"
            | "transfer-encoding"
            | "te"
            | "trailer"
            | "upgrade"
            | "content-length"
            | "x-frame-options"
            | "content-security-policy"
            | "content-security-policy-report-only"
            | "service-worker-allowed"
            | "clear-site-data"
    ) || name.starts_with("x-accel-")
}

/// Rewrite an upstream `Location` (redirect) header so the browser stays inside
/// the proxied namespace. Handles root-relative (`/foo`) and absolute-loopback
/// (`http://127.0.0.1:{port}/foo`) targets; anything else (cross-host absolute,
/// relative) is passed through unchanged.
fn app_view_rewrite_location(value: &str, name: &str, port: u16) -> String {
    let prefix = app_view_public_prefix(name);
    for origin in [
        format!("http://127.0.0.1:{port}"),
        format!("http://localhost:{port}"),
    ] {
        if let Some(rest) = value.strip_prefix(&origin) {
            let rest = if rest.is_empty() { "/" } else { rest };
            return app_view_prefix_path(&prefix, rest);
        }
    }
    if value.starts_with('/') && !value.starts_with("//") {
        return app_view_prefix_path(&prefix, value);
    }
    value.to_string()
}

/// Prepend the mount `prefix` to a root-relative `path`, unless the path is
/// already under the mount (a prefix-aware app honouring `X-Forwarded-Prefix`).
/// The check is on a path boundary, so `/console/app-view/acme2` is not treated
/// as being under `/console/app-view/acme`.
fn app_view_prefix_path(prefix: &str, path: &str) -> String {
    if let Some(after) = path.strip_prefix(prefix)
        && (after.is_empty() || after.starts_with(['/', '?', '#']))
    {
        return path.to_string();
    }
    format!("{prefix}{path}")
}

/// Base path (`/console/app-view/{name}`) → redirect to the trailing-slash form
/// so the app's root-relative asset URLs resolve under the proxied namespace.
async fn app_view_root_redirect(Path(name): Path<String>) -> Response {
    if !workspace::is_safe_name(&name) {
        return (StatusCode::BAD_REQUEST, "invalid project name").into_response();
    }
    Redirect::permanent(&format!("/console/app-view/{name}/")).into_response()
}

/// The optional request extensions the app-view proxy reads: the console
/// session (#2706), the connecting peer and the gateway-admitted principal.
type AppViewRequestContext = (
    Option<axum::Extension<nano_server_net::security::session::SessionHandle>>,
    Option<axum::Extension<ConnectInfo<nano_server_net::PeerAddr>>>,
    Option<axum::Extension<nano_server_net::security::Principal>>,
);

/// Trailing-slash root (`/console/app-view/{name}/`) — proxies path `""`.
async fn app_view_proxy_index(
    Path(name): Path<String>,
    RawQuery(query): RawQuery,
    method: axum::http::Method,
    headers: HeaderMap,
    MaybeWebSocketUpgrade(ws): MaybeWebSocketUpgrade,
    (session, peer, principal): AppViewRequestContext,
    body: axum::body::Bytes,
) -> Response {
    app_view_proxy_inner(
        name,
        String::new(),
        query,
        method,
        headers,
        (
            ws,
            session,
            peer.map(|axum::Extension(ConnectInfo(p))| p),
            principal.map(|axum::Extension(p)| p),
        ),
        body,
    )
    .await
}

/// Wildcard (`/console/app-view/{name}/{*rest}`).
async fn app_view_proxy(
    Path((name, rest)): Path<(String, String)>,
    RawQuery(query): RawQuery,
    method: axum::http::Method,
    headers: HeaderMap,
    MaybeWebSocketUpgrade(ws): MaybeWebSocketUpgrade,
    (session, peer, principal): AppViewRequestContext,
    body: axum::body::Bytes,
) -> Response {
    app_view_proxy_inner(
        name,
        rest,
        query,
        method,
        headers,
        (
            ws,
            session,
            peer.map(|axum::Extension(ConnectInfo(p))| p),
            principal.map(|axum::Extension(p)| p),
        ),
        body,
    )
    .await
}

/// An optional [`WebSocketUpgrade`] extractor: `Some` for a well-formed
/// WebSocket handshake, `None` otherwise — which covers *both* a plain HTTP
/// request *and* a request that advertises `Upgrade: websocket` but whose
/// handshake is malformed (the extractor's rejection is swallowed by `.ok()`
/// below). Callers that need to tell those two `None` cases apart must inspect
/// the `Upgrade` header themselves (see `app_view_proxy_inner`, which maps a
/// malformed WS handshake to 400 and a non-WS upgrade token to 501).
/// `WebSocketUpgrade` itself has no `OptionalFromRequestParts` impl (a non-WS
/// request is a hard rejection), so the app-view proxy — one route that must
/// serve *both* HTTP and WebSocket — wraps it here to branch at runtime.
struct MaybeWebSocketUpgrade(Option<WebSocketUpgrade>);

impl<S> FromRequestParts<S> for MaybeWebSocketUpgrade
where
    S: Send + Sync,
{
    type Rejection = Infallible;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Infallible> {
        // `.ok()` swallows the rejection, so `None` here means either "not a
        // WebSocket request at all" or "WebSocket handshake was malformed".
        Ok(Self(
            WebSocketUpgrade::from_request_parts(parts, state)
                .await
                .ok(),
        ))
    }
}

async fn app_view_proxy_inner(
    name: String,
    rest: String,
    query: Option<String>,
    method: axum::http::Method,
    headers: HeaderMap,
    // The upgrade (if any) and the console session the request rides on
    // (#2706), if any: both the WebSocket tunnel and the streamed HTTP body
    // end when the session does.
    // The connecting peer (`ConnectInfo`) is last; `None` is treated as remote.
    // The gateway-admitted principal (if any) follows it.
    (ws, session, peer, principal): (
        Option<WebSocketUpgrade>,
        Option<axum::Extension<nano_server_net::security::session::SessionHandle>>,
        Option<nano_server_net::PeerAddr>,
        Option<nano_server_net::security::Principal>,
    ),
    body: axum::body::Bytes,
) -> Response {
    if !workspace::is_safe_name(&name) {
        return (StatusCode::BAD_REQUEST, "invalid project name").into_response();
    }

    // Issue #2917: a remote peer may reach an app's `/agentic` channel only
    // when the app declares SECURE agentic mode in its manifest AND the
    // running app reports exactly SECURE on its loopback-only
    // `GET /agentic/mode` (so a runtime override to LOCAL, whose well-known
    // `nano-local` token must never authorise a remote connection, keeps it
    // closed). A missing endpoint, an unreadable manifest or report, or any
    // other value fails closed. Valid gateway credentials (an `Authorization`
    // the chain verified) also allow it; a console session alone does not.
    // The run the mode probe vouched for (issue #2917): a credential-free
    // remote upgrade is tunnelled only to that same port and run.
    let mut pinned: Option<ProbedRun> = None;
    if rest == "agentic" && !peer.is_some_and(|p| request_is_loopback(&p, &headers)) {
        let credentialed = local_operator::has_gateway_credentials(principal.as_ref(), &headers);
        let declared = triggers::read_manifest(&name)
            .map(|m| local_operator::agentic_mode_of(&m))
            .unwrap_or(local_operator::AgenticMode::Undeclared);
        let (reported, probed) = if !credentialed && declared == local_operator::AgenticMode::Secure
        {
            app_reported_agentic_mode(&name).await
        } else {
            (local_operator::AgenticMode::Undeclared, None)
        };
        if !local_operator::remote_agentic_allowed(declared, reported, credentialed) {
            return (
                StatusCode::FORBIDDEN,
                "remote access to this app's agentic channel requires the app to \
                 declare \"agentic\": { \"mode\": \"secure\" } in nano.app.json and \
                 report {\"mode\":\"secure\"} on GET /agentic/mode, or valid gateway credentials",
            )
                .into_response();
        }
        pinned = probed;
    }

    // Upgrade streams. Transparent WebSocket tunneling (ADR 0057 §3, issue
    // #1054): a request whose `Connection` header contains `upgrade` AND whose
    // `Upgrade` header is `websocket` is bridged byte-opaquely to the app's own
    // UI port (see `app_view_ws_tunnel`). A `websocket` token whose handshake is
    // malformed (so extraction yielded `None`) is a client error → 400. Any
    // OTHER `Upgrade` token (e.g. `h2c`) is refused with 501 — this path is
    // WebSocket-only, and the console never becomes a general stream proxy.
    let connection_upgrades = headers
        .get(header::CONNECTION)
        .and_then(|v| v.to_str().ok())
        .map(|v| v.to_ascii_lowercase().contains("upgrade"))
        .unwrap_or(false);
    if connection_upgrades || headers.contains_key(header::UPGRADE) {
        let is_websocket = headers
            .get(header::UPGRADE)
            .and_then(|v| v.to_str().ok())
            .map(|v| v.eq_ignore_ascii_case("websocket"))
            .unwrap_or(false);
        return match (is_websocket, ws) {
            (true, Some(ws)) => {
                let session = session.map(|axum::Extension(h)| h);
                app_view_ws_tunnel(ws, session, name, rest, query, headers, pinned).await
            }
            (true, None) => (
                StatusCode::BAD_REQUEST,
                "malformed WebSocket handshake for the app view",
            )
                .into_response(),
            (false, _) => (
                StatusCode::NOT_IMPLEMENTED,
                "only WebSocket upgrades are proxied for the app view; other \
                 Upgrade streams are not supported",
            )
                .into_response(),
        };
    }

    let port = match app_view_resolve_port(&name).await {
        Ok(p) => p,
        Err(resp) => return *resp,
    };

    let url = match query.as_deref() {
        Some(q) if !q.is_empty() => format!("http://127.0.0.1:{port}/{rest}?{q}"),
        _ => format!("http://127.0.0.1:{port}/{rest}"),
    };

    // Don't follow redirects: we rewrite `Location` so the browser stays inside
    // the proxied namespace.
    let client = match nano_tls::reqwest_client_builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(30))
        .build()
    {
        Ok(c) => c,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("proxy client init: {e}"),
            )
                .into_response();
        }
    };

    let up_method = match reqwest::Method::from_bytes(method.as_str().as_bytes()) {
        Ok(m) => m,
        Err(e) => return (StatusCode::BAD_REQUEST, format!("bad method: {e}")).into_response(),
    };

    let mut req = client.request(up_method, &url);
    for (k, v) in headers.iter() {
        // Cookies are forwarded below without the gateway's own (#2706).
        if app_view_strip_request_header(k.as_str()) || k == header::COOKIE {
            continue;
        }
        req = req.header(k, v);
    }
    if let Some(cookie) = nano_server_net::security::console_login::app_cookie_header(&headers) {
        req = req.header(header::COOKIE, cookie);
    }
    req = req.header(local_operator::PROXIED_HEADER, "1");
    req = req.header(APP_VIEW_PREFIX_HEADER, app_view_public_prefix(&name));
    if !body.is_empty() {
        req = req.body(body.to_vec());
    }

    let upstream = match req.send().await {
        Ok(r) => r,
        Err(e) => {
            return (StatusCode::BAD_GATEWAY, format!("upstream {url}: {e}")).into_response();
        }
    };

    let status =
        StatusCode::from_u16(upstream.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    let up_headers = upstream.headers().clone();
    // Stream the upstream body rather than buffering it: a running app can emit
    // an arbitrarily large (or long-lived) response — e.g. a file download — and
    // buffering it whole in the console would be a memory-exhaustion hazard.
    // Session-bound (#2706): a long-lived response (SSE feed, download) must
    // not keep flowing after the console session is logged out or expires.
    let body_stream =
        axum::body::Body::from_stream(session_bound(upstream.bytes_stream(), session));

    let mut out = Response::new(body_stream);
    *out.status_mut() = status;
    let out_headers = out.headers_mut();
    for (k, v) in up_headers.iter() {
        let key = k.as_str();
        if app_view_strip_response_header(key) {
            continue;
        }
        // #2854: an app response must not set, overwrite or clear the
        // gateway's own cookies (session fixation / forced logout).
        if key == "set-cookie"
            && nano_server_net::security::console_login::sets_gateway_cookie(v.as_bytes())
        {
            continue;
        }
        if key == "location" {
            if let Ok(loc) = v.to_str() {
                let rewritten = app_view_rewrite_location(loc, &name, port);
                if let Ok(hv) = axum::http::HeaderValue::from_str(&rewritten) {
                    out_headers.append(header::LOCATION, hv);
                }
            }
            continue;
        }
        // `append` (not `insert`) so multi-valued headers — notably
        // `set-cookie` — survive intact.
        out_headers.append(k.clone(), v.clone());
    }
    if app_view_sse_unbuffered(&up_headers) {
        out_headers.insert(
            "x-accel-buffering",
            axum::http::HeaderValue::from_static("no"),
        );
    }
    out
}

/// Whether the gateway should write its own fixed `X-Accel-Buffering: no`
/// (review #3371): the app's `x-accel-*` headers are stripped, but a
/// `text/event-stream` response that opted out of proxy buffering must not
/// be delayed by a buffering reverse proxy. Only that one fixed value is
/// ever emitted; every other `X-Accel-*` directive stays stripped.
fn app_view_sse_unbuffered(up: &axum::http::HeaderMap) -> bool {
    let sse = up
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next())
        .is_some_and(|m| m.trim().eq_ignore_ascii_case("text/event-stream"));
    sse && up.get_all("x-accel-buffering").iter().any(|v| {
        v.to_str()
            .is_ok_and(|v| v.trim().eq_ignore_ascii_case("no"))
    })
}

/// Ask the running app for its effective agentic mode on its loopback-only
/// `GET /agentic/mode` (issue #2917). Any failure (app not running, no
/// endpoint, non-200, oversized or unparsable body, timeout) is
/// [`local_operator::AgenticMode::Undeclared`], so the caller fails closed.
///
/// Returns the report together with the [`ProbedRun`] it was read from, so the
/// WebSocket upgrade can be bound to that same run. The run identity is read
/// before and after the probe; a change in between (a restart) is unknown.
async fn app_reported_agentic_mode(name: &str) -> (local_operator::AgenticMode, Option<ProbedRun>) {
    const UNKNOWN: (local_operator::AgenticMode, Option<ProbedRun>) =
        (local_operator::AgenticMode::Undeclared, None);
    let sup = projects::supervisor();
    let before = sup.run_identity(name).await;
    let Ok(port) = app_view_resolve_port(name).await else {
        return UNKNOWN;
    };
    // `no_proxy`: the verdict must come from the loopback app the tunnel
    // connects to directly, never from an `HTTP_PROXY`/`ALL_PROXY`.
    let Ok(client) = nano_tls::reqwest_client_builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(3))
        .build()
    else {
        return UNKNOWN;
    };
    let Ok(resp) = client
        .get(format!("http://127.0.0.1:{port}/agentic/mode"))
        .send()
        .await
    else {
        return UNKNOWN;
    };
    if resp.status() != reqwest::StatusCode::OK {
        return UNKNOWN;
    }
    let Ok(body) = read_capped(resp, 4096).await else {
        return UNKNOWN;
    };
    let mode = serde_json::from_slice::<serde_json::Value>(&body)
        .map(|v| local_operator::reported_agentic_mode_of(&v))
        .unwrap_or(local_operator::AgenticMode::Undeclared);
    let after = sup.run_identity(name).await;
    if !same_app_run(before, after) {
        return UNKNOWN;
    }
    (mode, after.map(|run| ProbedRun { port, run }))
}

/// The app run a mode probe was answered by (issue #2917): its loopback port
/// and its supervisor run identity (pid, start time).
#[derive(Clone, Copy, Debug)]
struct ProbedRun {
    port: u16,
    run: (u32, u64),
}

/// Whether two run identities name the same, known run. An unknown identity
/// on either side is never the same run, so a binding check fails closed.
fn same_app_run(a: Option<(u32, u64)>, b: Option<(u32, u64)>) -> bool {
    matches!((a, b), (Some(x), Some(y)) if x == y)
}

/// Resolve a running app's embedded-UI loopback port, or the error response the
/// proxy should return. Shared by the HTTP and WebSocket paths so both enforce
/// the ADR 0057 guards in the same order: `is_running` → 503, then the app must
/// declare a reachable UI port → else 404 (headless). The safe-name check
/// happens earlier, in `app_view_proxy_inner`.
async fn app_view_resolve_port(name: &str) -> Result<u16, Box<Response>> {
    let sup = projects::supervisor();
    if !sup.is_running(name).await {
        return Err(Box::new(
            (StatusCode::SERVICE_UNAVAILABLE, "app is not running").into_response(),
        ));
    }
    let ui = sup.app_ui(name).await;
    match ui.port {
        // Issue #2299: an app may not point its UI port at this server.
        Some(p) if ui.enabled && local_operator::host_port_is_self("127.0.0.1", p).await => {
            Err(Box::new(
                (
                    StatusCode::FORBIDDEN,
                    "the app view cannot proxy to this server itself",
                )
                    .into_response(),
            ))
        }
        Some(p) if ui.enabled => Ok(p),
        _ => Err(Box::new(
            (
                StatusCode::NOT_FOUND,
                "app declares no embedded UI (headless)",
            )
                .into_response(),
        )),
    }
}

/// Transparent WebSocket tunnel for the app-view proxy (ADR 0057 §3, issue
/// #1054).
///
/// The gateway completes the WS handshake with the browser and opens a client
/// connection to the app's own UI port, then bridges frames bidirectionally as
/// a byte-opaque pipe (see [`app_view_ws_bridge`]). It parses no frames and
/// injects no credentials of its own — it forwards the browser's *own*
/// end-to-end auth headers (`Cookie`/`Authorization`) upstream, exactly as the
/// HTTP path does — and does not re-resolve the port mid-stream, so the app
/// self-authenticates end-to-end just like on the HTTP path.
///
/// Ordering matters: the upstream connection is opened *before* the browser
/// handshake completes, so (a) an unreachable app fails fast as a 502 rather
/// than a half-open browser socket, and (b) the subprotocol the app selects can
/// be echoed back to the browser in the same 101 response.
async fn app_view_ws_tunnel(
    ws: WebSocketUpgrade,
    session: Option<nano_server_net::security::session::SessionHandle>,
    name: String,
    rest: String,
    query: Option<String>,
    headers: HeaderMap,
    pinned: Option<ProbedRun>,
) -> Response {
    // A probed (credential-free remote agentic) upgrade goes to exactly the
    // port the probe read; every other upgrade resolves it now.
    let port = match pinned {
        Some(p) => p.port,
        None => match app_view_resolve_port(&name).await {
            Ok(p) => p,
            Err(resp) => return *resp,
        },
    };

    let target = match query.as_deref() {
        Some(q) if !q.is_empty() => format!("ws://127.0.0.1:{port}/{rest}?{q}"),
        _ => format!("ws://127.0.0.1:{port}/{rest}"),
    };

    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    let mut request = match target.as_str().into_client_request() {
        Ok(r) => r,
        Err(e) => {
            return (
                StatusCode::BAD_GATEWAY,
                format!("upstream ws {target}: {e}"),
            )
                .into_response();
        }
    };
    // Forward the browser's requested subprotocol(s) upstream verbatim so the
    // app can negotiate against them.
    if let Some(proto) = headers.get(header::SEC_WEBSOCKET_PROTOCOL).cloned() {
        request
            .headers_mut()
            .insert(header::SEC_WEBSOCKET_PROTOCOL, proto);
    }
    // Preserve the browser's *own* end-to-end auth context on the upgrade, just
    // as the HTTP proxy path forwards `Authorization`. Same-origin browsers send
    // `Cookie` automatically on the WS handshake (they cannot set custom headers
    // on it), so a cookie-authenticated app that works over the HTTP proxy would
    // otherwise silently fail to authenticate its WebSocket. This forwards
    // credentials the browser already presented — it injects none — so the
    // "self-authenticates end-to-end, injects no credentials" posture holds.
    // The gateway's own cookies (the console session) are removed (#2706): they
    // are the gateway's credential, not the app's.
    if let Some(v) = nano_server_net::security::console_login::app_cookie_header(&headers)
        .and_then(|c| axum::http::HeaderValue::from_str(&c).ok())
    {
        request.headers_mut().insert(header::COOKIE, v);
    }
    if let Some(v) = headers.get(header::AUTHORIZATION).cloned() {
        request.headers_mut().insert(header::AUTHORIZATION, v);
    }
    request.headers_mut().insert(
        local_operator::PROXIED_HEADER,
        axum::http::HeaderValue::from_static("1"),
    );
    if let Ok(prefix) = axum::http::HeaderValue::from_str(&app_view_public_prefix(&name)) {
        request.headers_mut().insert(APP_VIEW_PREFIX_HEADER, prefix);
    }

    let (upstream, response) = match tokio_tungstenite::connect_async(request).await {
        Ok(pair) => pair,
        Err(e) => {
            return (
                StatusCode::BAD_GATEWAY,
                format!("upstream ws {target}: {e}"),
            )
                .into_response();
        }
    };

    // Issue #2917: the upstream handshake must have reached the run the mode
    // probe vouched for. A restart since the probe (a new run, possibly in
    // LOCAL mode) means the SECURE verdict no longer applies: refuse.
    if let Some(p) = pinned
        && !same_app_run(
            Some(p.run),
            projects::supervisor().run_identity(&name).await,
        )
    {
        drop(upstream);
        return (
            StatusCode::FORBIDDEN,
            "the app restarted after its agentic mode was checked; retry",
        )
            .into_response();
    }

    // Echo the app-selected subprotocol back to the browser. `WebSocketUpgrade`
    // only writes it into the 101 when the browser actually offered it, which it
    // did (we forwarded that same list upstream), so negotiation is preserved.
    let ws = match response
        .headers()
        .get(header::SEC_WEBSOCKET_PROTOCOL)
        .and_then(|v| v.to_str().ok())
    {
        Some(selected) => ws.protocols([selected.to_owned()]),
        None => ws,
    };

    ws.on_upgrade(move |browser| app_view_ws_bridge(browser, upstream, session))
}

/// The upstream half of an app-view WebSocket tunnel: a client connection to the
/// app's loopback UI port.
type AppViewUpstream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// Bridges one browser WebSocket to one upstream app WebSocket for the life of
/// the connection, copying frames verbatim in both directions.
///
/// A single `select!` loop owns both sockets and awaits each `send` before
/// reading the next frame, so neither direction can buffer unboundedly — the
/// same streaming-backpressure discipline the HTTP proxy documents and the PTY
/// socket relies on. When either side closes (a Close frame, EOF, or a transport
/// error) the close is propagated to the peer and the loop tears both halves
/// down, so a dead app can never leave a half-open browser socket spinning.
/// A tunnel opened with a console session (#2706) also closes both sides when
/// that session is logged out or expires.
async fn app_view_ws_bridge(
    browser: WebSocket,
    upstream: AppViewUpstream,
    session: Option<nano_server_net::security::session::SessionHandle>,
) {
    let (browser_tx, browser_rx) = browser.split();
    let (upstream_tx, upstream_rx) = upstream.split();
    ws_bridge_halves(
        browser_tx,
        browser_rx,
        upstream_tx,
        upstream_rx,
        nano_server_net::security::session::ended(session),
    )
    .await;
}

/// Upper bound on every teardown write (the revocation close frame and the
/// final socket closes): a peer that has stopped reading must never keep a
/// revoked tunnel alive (#2706).
const WS_CLOSE_GRACE: Duration = Duration::from_secs(2);

/// The tunnel body, generic over the four socket halves so it is testable
/// with a peer that stops reading. The whole forwarding loop is raced against
/// `session_ended`, so a forwarding `send` blocked on a stalled peer cannot
/// delay revocation; every teardown write is bounded by [`WS_CLOSE_GRACE`].
async fn ws_bridge_halves<BTx, BRx, BErr, UTx, URx, UErr>(
    mut browser_tx: BTx,
    mut browser_rx: BRx,
    mut upstream_tx: UTx,
    mut upstream_rx: URx,
    session_ended: impl std::future::Future<Output = ()>,
) where
    BTx: futures_util::Sink<Message> + Unpin,
    BRx: Stream<Item = Result<Message, BErr>> + Unpin,
    UTx: futures_util::Sink<tokio_tungstenite::tungstenite::Message> + Unpin,
    URx: Stream<Item = Result<tokio_tungstenite::tungstenite::Message, UErr>> + Unpin,
{
    let relay = async {
        loop {
            tokio::select! {
                from_browser = browser_rx.next() => {
                    match from_browser {
                        Some(Ok(msg)) => {
                            let closing = matches!(msg, Message::Close(_));
                            if upstream_tx.send(axum_to_tungstenite(msg)).await.is_err() {
                                break;
                            }
                            if closing {
                                break;
                            }
                        }
                        // Browser closed or errored: signal the app and stop.
                        _ => {
                            let _ = upstream_tx
                                .send(tokio_tungstenite::tungstenite::Message::Close(None))
                                .await;
                            break;
                        }
                    }
                }
                from_upstream = upstream_rx.next() => {
                    match from_upstream {
                        Some(Ok(msg)) => {
                            let closing =
                                matches!(msg, tokio_tungstenite::tungstenite::Message::Close(_));
                            if let Some(msg) = tungstenite_to_axum(msg)
                                && browser_tx.send(msg).await.is_err()
                            {
                                break;
                            }
                            if closing {
                                break;
                            }
                        }
                        // App gone (EOF or transport error) mid-session: close the
                        // browser socket cleanly with a "going away" frame.
                        _ => {
                            let _ = browser_tx
                                .send(Message::Close(Some(CloseFrame {
                                    code: 1001,
                                    reason: Utf8Bytes::from_static("upstream app closed"),
                                })))
                                .await;
                            break;
                        }
                    }
                }
            }
        }
    };
    let revoked = tokio::select! {
        () = relay => false,
        () = session_ended => true,
    };
    if revoked {
        let _ = tokio::time::timeout(
            WS_CLOSE_GRACE,
            browser_tx.send(Message::Close(Some(CloseFrame {
                code: 1008,
                reason: Utf8Bytes::from_static("console session ended"),
            }))),
        )
        .await;
    }
    let _ = tokio::time::timeout(WS_CLOSE_GRACE, upstream_tx.close()).await;
    let _ = tokio::time::timeout(WS_CLOSE_GRACE, browser_tx.close()).await;
}

/// Convert a browser (axum) frame into its upstream (tungstenite) equivalent.
/// Byte-opaque: payloads move verbatim; no inspection or mutation.
fn axum_to_tungstenite(msg: Message) -> tokio_tungstenite::tungstenite::Message {
    use tokio_tungstenite::tungstenite::Message as Ts;
    use tokio_tungstenite::tungstenite::protocol::CloseFrame as TsCloseFrame;
    use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
    match msg {
        Message::Text(t) => Ts::Text(t.as_str().into()),
        Message::Binary(b) => Ts::Binary(b),
        Message::Ping(b) => Ts::Ping(b),
        Message::Pong(b) => Ts::Pong(b),
        Message::Close(Some(cf)) => Ts::Close(Some(TsCloseFrame {
            code: CloseCode::from(cf.code),
            reason: cf.reason.as_str().into(),
        })),
        Message::Close(None) => Ts::Close(None),
    }
}

/// Convert an upstream (tungstenite) frame into its browser (axum) equivalent.
/// Raw `Frame` frames are dropped (never surfaced by a read), as recommended by
/// the tungstenite maintainers.
fn tungstenite_to_axum(msg: tokio_tungstenite::tungstenite::Message) -> Option<Message> {
    use tokio_tungstenite::tungstenite::Message as Ts;
    match msg {
        Ts::Text(t) => Some(Message::Text(t.as_str().into())),
        Ts::Binary(b) => Some(Message::Binary(b)),
        Ts::Ping(b) => Some(Message::Ping(b)),
        Ts::Pong(b) => Some(Message::Pong(b)),
        Ts::Close(Some(cf)) => Some(Message::Close(Some(CloseFrame {
            code: u16::from(cf.code),
            reason: cf.reason.as_str().into(),
        }))),
        Ts::Close(None) => Some(Message::Close(None)),
        Ts::Frame(_) => None,
    }
}

// ---------------------------------------------------------------------------
// App-shipped left-rail icon (ADR 0057, issue #638)
//
// A project's `ui.icon` is either a *bundled glyph name* (resolved client-side
// against the console's icon set) or a *project asset path* (e.g.
// `assets/icon.svg`). This route serves the latter: a path-guarded, image-only
// GET so the rail can render the app's own icon via <img>.

/// Whether a `ui.icon` value denotes a project asset path (served here) rather
/// than a bundled glyph name (resolved client-side). Heuristic mirrored in the
/// console (`isAssetIcon`): a value that contains a path separator or ends in a
/// file extension is an asset; a bare token (`workers`, `docs`) is a glyph.
fn app_view_icon_is_asset(icon: &str) -> bool {
    icon.contains('/')
        || std::path::Path::new(icon)
            .extension()
            .is_some_and(|e| !e.is_empty())
}

/// Map an icon file extension to the image content-type we're willing to serve.
/// `None` ⇒ not an allow-listed image type (we refuse to serve it, so the rail
/// falls back to the default glyph rather than leaking arbitrary project files).
fn app_view_icon_content_type(path: &std::path::Path) -> Option<&'static str> {
    match path
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some("svg") => Some("image/svg+xml"),
        Some("png") => Some("image/png"),
        Some("webp") => Some("image/webp"),
        Some("gif") => Some("image/gif"),
        Some("jpg") | Some("jpeg") => Some("image/jpeg"),
        Some("ico") => Some("image/x-icon"),
        Some("avif") => Some("image/avif"),
        _ => None,
    }
}

/// `GET /console/app-view-icon/{name}` — serve a project's app-shipped rail
/// icon. 404 when the project declares no asset-path icon (bundled names render
/// client-side) or the file is missing/too large/not an allowed image type.
async fn app_view_icon(Path(name): Path<String>) -> Response {
    if !workspace::is_safe_name(&name) {
        return (StatusCode::BAD_REQUEST, "invalid project name").into_response();
    }
    let Some(icon) = projects::supervisor().app_ui(&name).await.icon else {
        return (StatusCode::NOT_FOUND, "no app-shipped icon").into_response();
    };
    // Bundled glyph names are resolved by the console, not served as files.
    if !app_view_icon_is_asset(&icon) {
        return (StatusCode::NOT_FOUND, "icon is a bundled glyph name").into_response();
    }
    let Some(path) = projects::safe_project_path(&name, &icon) else {
        return (StatusCode::BAD_REQUEST, "invalid icon path").into_response();
    };
    let Some(content_type) = app_view_icon_content_type(&path) else {
        return (StatusCode::NOT_FOUND, "icon is not an allowed image type").into_response();
    };
    // `safe_project_path` is purely lexical (rejects `..` etc.), but the file it
    // points at can still be a *symlink* escaping the project dir. Canonicalize
    // both and require containment so this route can never read outside the
    // project (it's unauthenticated and remotely reachable).
    let real = match std::fs::canonicalize(&path) {
        Ok(p) => p,
        Err(_) => return (StatusCode::NOT_FOUND, "no such icon file").into_response(),
    };
    match projects::project_dir(&name).and_then(|d| std::fs::canonicalize(d).ok()) {
        Some(root) if real.starts_with(&root) => {}
        _ => return (StatusCode::NOT_FOUND, "icon resolves outside the project").into_response(),
    }
    // Bound the read: cap memory at MAX+1 bytes even if the file lies about its
    // size, and reject anything over the icon limit.
    const MAX_ICON_BYTES: u64 = 512 * 1024;
    let bytes = {
        use std::io::Read;
        let file = match std::fs::File::open(&real) {
            Ok(f) => f,
            Err(_) => return (StatusCode::NOT_FOUND, "no such icon file").into_response(),
        };
        let mut buf = Vec::new();
        if file.take(MAX_ICON_BYTES + 1).read_to_end(&mut buf).is_err() {
            return (StatusCode::NOT_FOUND, "could not read icon").into_response();
        }
        buf
    };
    if bytes.len() as u64 > MAX_ICON_BYTES {
        return (StatusCode::PAYLOAD_TOO_LARGE, "icon file too large").into_response();
    }

    let mut out = Response::new(axum::body::Body::from(bytes));
    let h = out.headers_mut();
    h.insert(
        header::CONTENT_TYPE,
        axum::http::HeaderValue::from_str(content_type)
            .unwrap_or_else(|_| axum::http::HeaderValue::from_static("application/octet-stream")),
    );
    // Defence in depth for scripted SVGs: served for <img> (scripts don't run
    // there), but a direct navigation to this URL would otherwise execute an
    // embedded <script> in the console origin. `sandbox` (no allow-scripts)
    // neutralises that even on direct load; nosniff keeps the type honest.
    h.insert(
        header::CONTENT_SECURITY_POLICY,
        axum::http::HeaderValue::from_static(
            "sandbox; default-src 'none'; style-src 'unsafe-inline'",
        ),
    );
    h.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        axum::http::HeaderValue::from_static("nosniff"),
    );
    h.insert(
        header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("private, max-age=60"),
    );
    out
}

// ---------------------------------------------------------------------------
// Metrics dashboard API
// ---------------------------------------------------------------------------

/// A point-in-time metrics snapshot for the dashboard. Counters are monotonic;
/// the frontend derives throughput **rates** from the deltas of two successive
/// polls (so this endpoint stays a cheap, stateless reading). `activeInstances`
/// is read on demand from the read model only when this endpoint is polled — it
/// is deliberately NOT an always-on `COUNT` in the engine tick loop, so opening
/// the dashboard never perturbs a running performance demo.
#[derive(Serialize, Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
pub struct MetricsDto {
    /// Server clock at snapshot time (ms). The frontend uses successive
    /// timestamps as the exact dt for rate computation.
    timestamp_ms: u64,
    /// Active (non-terminal) process instances in this node's read model.
    active_instances: i64,

    // Throughput counters (monotonic, split by protocol).
    creates_rest: u64,
    creates_stream: u64,
    creates_total: u64,
    completions_rest: u64,
    completions_stream: u64,
    completions_total: u64,

    // Live gauges.
    connections_active: i64,
    commit_inflight: i64,

    // Durability counters.
    commits_total: u64,
    writes_total: u64,
    bytes_total: u64,
    credit_stalls_total: u64,

    // Derived means (ms / count) from histogram aggregates — convenient for the
    // cards; the frontend doesn't have to carry sum+count itself.
    fsync_mean_ms: f64,
    commit_wait_mean_ms: f64,
    commit_batch_mean: f64,
    frame_processing_mean_ms: f64,

    // Writer duty cycle: busy / (busy + idle) over all time. A value near 1.0
    // means the single journal writer is saturated.
    writer_busy_ratio: f64,

    /// Resident memory (jemalloc `stats.resident`, bytes) — the figure that
    /// tracks the process's real footprint. `null` on non-jemalloc targets.
    #[serde(default)]
    resident_bytes: Option<u64>,

    // Capacity-ceiling "clipping" LEDs + the signals behind them (ADR 0013).
    /// 1 while this node is pressed against the throughput ceiling (create
    /// concurrency / active-backlog limiter) — the amber/red clipping LED.
    ceiling_throughput: bool,
    /// 1 while pressed against the always-on memory-safety rails.
    ceiling_memory: bool,
    /// 1 while export lag has crossed the Tier-1 knee and the global guard is
    /// shedding a graded fraction of create intake — export backpressure is
    /// compressing throughput (distinct from the hard `ceiling_memory` backstop).
    ceiling_exporter: bool,
    /// 1 while producer create-submission is being flow-controlled at the
    /// Falcon/REST edge — the completion-paced credit servo is metering grants,
    /// or a hard admission block is withholding credit from the clients.
    ceiling_flow_control: bool,
    /// Least-full export shard fill in per-mille of budget (0 = empty … 1000 = at
    /// budget) — the live signal behind the `ceiling_exporter` LED.
    exporter_fill_permille: i64,
    /// This node's active SLA mode (`latency` | `admission`). Per node, since it
    /// is configurable at startup (`NANOBPMN_SLA_MODE`) and switchable at runtime,
    /// and governs how the capacity ceilings behave.
    sla_mode: String,
    /// Live submitted-but-not-yet-applied create-queue depth (the OOM signal).
    pending_create_queue: i64,
    /// Live active-instance backlog (created − completed).
    active_backlog: i64,
    /// Configured shed thresholds (0 = rail disabled) so the UI can show headroom.
    admission_backlog_limit: i64,
    admission_create_queue_limit: i64,
    /// Cumulative admissions shed since boot (summed across all rails).
    admission_shed_total: u64,

    /// This node's Raft recovery/leadership state — surfaces whether the node is
    /// catching up after a restart (owns partitions a peer is still leading) or is
    /// acting as a failover incumbent handing leadership back. `null`-equivalent
    /// (all-zero, `recovering=false`) in steady state and on single-node/off-Raft.
    recovery: RecoveryDto,
}

/// Per-node Raft recovery summary for the console cluster view. Lets the UI show
/// "up but catching up" instead of a bare "up" while a restarted node reclaims
/// leadership of its owned partitions (and the incumbent hands it back).
#[derive(Serialize, Deserialize, Clone, Default)]
#[serde(rename_all = "camelCase")]
struct RecoveryDto {
    /// This node owns one or more partitions it does not yet lead — it is still
    /// catching up after a restart before reclaiming leadership. While `true` the
    /// cluster is not fully rebalanced back onto this node.
    recovering: bool,
    /// Partitions this node statically owns (its steady-state leadership set).
    owned: u32,
    /// Owned partitions this node currently leads again (reclaimed / steady).
    reclaimed: u32,
    /// Owned partitions currently led by a peer failover incumbent — the ones
    /// this node is still catching up on.
    catching_up: u32,
    /// Partitions this node leads on behalf of a peer owner (this node is the
    /// failover incumbent, handing leadership back as the owner catches up).
    handing_off: u32,
    /// Largest replication lag (in log entries) of a returning owner this node is
    /// handing a partition back to, when known (incumbent side only).
    handoff_lag_entries: Option<u64>,
    /// Short human-readable summary, e.g. "reclaiming 2/4 partitions" or
    /// "handing back 3 (lag 12k)". Empty in steady state.
    detail: String,
}

/// Assembles a [`RecoveryDto`] from raw partition counts, deriving `recovering`
/// and the human-readable `detail`. Shared by [`build_recovery`] (live engine
/// state) and [`metrics_dto_from_prometheus`] (a peer's scraped gauges) so both
/// render identical recovery summaries.
fn recovery_dto_from_counts(
    owned: u32,
    reclaimed: u32,
    catching_up: u32,
    handing_off: u32,
    handoff_lag: Option<u64>,
) -> RecoveryDto {
    let recovering = catching_up > 0;
    let detail = if recovering {
        format!("reclaiming {catching_up}/{owned} partitions")
    } else if handing_off > 0 {
        match handoff_lag {
            Some(lag) => format!("handing back {handing_off} (lag {lag})"),
            None => format!("handing back {handing_off}"),
        }
    } else {
        String::new()
    };
    RecoveryDto {
        recovering,
        owned,
        reclaimed,
        catching_up,
        handing_off,
        handoff_lag_entries: handoff_lag,
        detail,
    }
}

/// Computes this node's [`RecoveryDto`] from the live Raft metrics of the groups
/// it hosts, via the base-build [`crate::recovery_counts`] (shared with the
/// Prometheus `/metrics` exporter so a local and a scraped node agree).
fn build_recovery(server: &dyn ConsoleServer) -> RecoveryDto {
    let c = server.recovery_counts();
    recovery_dto_from_counts(
        c.owned,
        c.reclaimed,
        c.catching_up,
        c.handing_off,
        c.handoff_lag_entries,
    )
}

/// Builds this node's metrics snapshot DTO. Shared by `GET /console/api/metrics`
/// (the local dashboard) and the self entry of the cluster-wide aggregation, so
/// both report identical numbers.
pub fn build_local_metrics(server: &dyn ConsoleServer) -> MetricsDto {
    let s = nano_server_storage::metrics::snapshot();

    let mean_ms = |sum: f64, count: u64| {
        if count == 0 {
            0.0
        } else {
            sum / count as f64 * 1000.0
        }
    };
    let mean = |sum: f64, count: u64| if count == 0 { 0.0 } else { sum / count as f64 };
    let busy_ratio = {
        let total = s.writer_busy_seconds + s.writer_idle_seconds;
        if total == 0.0 {
            0.0
        } else {
            s.writer_busy_seconds / total
        }
    };

    let timestamp_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);

    MetricsDto {
        timestamp_ms,
        active_instances: server.store().active_instance_count() as i64,

        creates_rest: s.creates_rest,
        creates_stream: s.creates_stream,
        creates_total: s.creates_rest + s.creates_stream,
        completions_rest: s.completions_rest,
        completions_stream: s.completions_stream,
        completions_total: s.completions_rest + s.completions_stream,

        connections_active: s.stream_connections_active,
        commit_inflight: s.commit_inflight,

        commits_total: s.commits_total,
        writes_total: s.writes_total,
        bytes_total: s.bytes_total,
        credit_stalls_total: s.stream_credit_stalls_total,

        fsync_mean_ms: mean_ms(s.fsync_seconds_sum, s.fsync_count),
        commit_wait_mean_ms: mean_ms(s.commit_wait_seconds_sum, s.commit_wait_count),
        commit_batch_mean: mean(s.commit_batch_size_sum, s.commit_batch_count),
        frame_processing_mean_ms: mean_ms(s.frame_processing_seconds_sum, s.frame_processing_count),

        writer_busy_ratio: busy_ratio,

        resident_bytes: nano_server_storage::memory::resident_bytes().map(|b| b as u64),

        ceiling_throughput: s.ceiling_throughput_active,
        ceiling_memory: s.ceiling_memory_active,
        ceiling_exporter: s.ceiling_exporter_active,
        ceiling_flow_control: s.ceiling_flow_control_active,
        exporter_fill_permille: s.exporter_fill_permille,
        sla_mode: server.sla_mode().as_str().to_string(),
        pending_create_queue: s.pending_create_queue,
        active_backlog: server.active_backlog(),
        admission_backlog_limit: s.admission_backlog_limit,
        admission_create_queue_limit: s.admission_create_queue_limit,
        admission_shed_total: s.admission_shed_total,

        recovery: build_recovery(server),
    }
}

// The metrics snapshot DTO is built by `build_local_metrics`; the typed
// `GET /console/api/metrics` operation is served by the generated router.

// ---------------------------------------------------------------------------
// Cluster-wide metrics (per-node aggregation)
// ---------------------------------------------------------------------------

/// Per-node metrics plus a cluster aggregate, for the dashboard's cluster view.
/// Each peer's `GET /console/api/metrics` is probed concurrently; unreachable
/// peers are reported with `reachable=false` and contribute nothing to the
/// aggregate. Self is read locally (no round-trip).
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ClusterMetricsDto {
    checked_at_ms: u64,
    nodes: Vec<NodeMetricsDto>,
    aggregate: AggregateMetricsDto,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct NodeMetricsDto {
    node_id: u32,
    address: String,
    is_self: bool,
    reachable: bool,
    error: Option<String>,
    metrics: Option<MetricsDto>,
}

/// Sums of the headline counters/gauges over all reachable nodes. Cluster-wide
/// throughput is derived client-side from successive deltas of `*_total`.
#[derive(Serialize, Default)]
#[serde(rename_all = "camelCase")]
struct AggregateMetricsDto {
    reachable_nodes: u32,
    total_nodes: u32,
    active_instances: i64,
    creates_total: u64,
    completions_total: u64,
    connections_active: i64,
    commit_inflight: i64,
    resident_bytes: u64,
}

/// `GET /console/api/cluster/metrics` — probes every node's metrics and returns
/// the per-node breakdown plus a reachable-node aggregate.
pub async fn cluster_metrics(server: &dyn ConsoleServer) -> ClusterMetricsDto {
    let topology = server.cluster_topology();
    let self_id = topology.node_id;
    let num_nodes = topology.num_nodes();

    // `build_local_metrics` only reads this node's state and is synchronous, so
    // compute it once up front. Peer probes are the only async work, and they
    // need just the address — this keeps the per-node futures `'static` without
    // cloning a (now type-erased) `&dyn ConsoleServer` into them.
    let self_metrics = build_local_metrics(server);

    let probes = (0..num_nodes).map(|node| {
        let is_self = node == self_id;
        let address = topology.peer_addr(node).unwrap_or("").to_string();
        let self_metrics = is_self.then(|| self_metrics.clone());
        async move {
            if is_self {
                return NodeMetricsDto {
                    node_id: node,
                    address,
                    is_self: true,
                    reachable: true,
                    error: None,
                    metrics: self_metrics,
                };
            }
            match probe_peer_metrics(&address).await {
                Ok(metrics) => NodeMetricsDto {
                    node_id: node,
                    address,
                    is_self: false,
                    reachable: true,
                    error: None,
                    metrics: Some(metrics),
                },
                Err(err) => NodeMetricsDto {
                    node_id: node,
                    address,
                    is_self: false,
                    reachable: false,
                    error: Some(err),
                    metrics: None,
                },
            }
        }
    });

    let nodes = futures_util::future::join_all(probes).await;

    let mut aggregate = AggregateMetricsDto {
        total_nodes: num_nodes,
        ..Default::default()
    };
    for n in &nodes {
        if let Some(m) = &n.metrics {
            aggregate.reachable_nodes += 1;
            aggregate.active_instances += m.active_instances;
            aggregate.creates_total += m.creates_total;
            aggregate.completions_total += m.completions_total;
            aggregate.connections_active += m.connections_active;
            aggregate.commit_inflight += m.commit_inflight;
            aggregate.resident_bytes += m.resident_bytes.unwrap_or(0);
        }
    }

    let checked_at_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);

    Json(ClusterMetricsDto {
        checked_at_ms,
        nodes,
        aggregate,
    })
    .0
}

/// Fetches a peer's metrics for the cluster dashboard. Prefers the rich
/// `GET {base_url}/console/api/metrics` JSON (present only when the peer is built
/// with the `console` feature); if that peer has no console (404), transparently
/// falls back to scraping the peer's always-on `GET {base_url}/metrics`
/// Prometheus exposition and reconstructing a [`MetricsDto`] from it. This lets a
/// single console node report metrics for console-less peers in the cluster.
async fn probe_peer_metrics(base_url: &str) -> Result<MetricsDto, String> {
    if base_url.is_empty() {
        return Err("no address configured".to_string());
    }
    match probe_peer_console_metrics(base_url).await? {
        Some(metrics) => Ok(metrics),
        // Peer has no console feature — reconstruct from its Prometheus endpoint.
        None => probe_peer_prometheus_metrics(base_url).await,
    }
}

/// The TLS client configuration for peer probes: the cluster TLS client config
/// (configured CA + node identity) when `NANOBPMN_CLUSTER_TLS_*` is set, else
/// the public WebPKI roots. Built once; a broken TLS configuration is reported
/// on every probe instead of silently falling back to plaintext.
fn peer_probe_tls() -> Result<std::sync::Arc<rustls::ClientConfig>, String> {
    static CFG: std::sync::OnceLock<Result<std::sync::Arc<rustls::ClientConfig>, String>> =
        std::sync::OnceLock::new();
    CFG.get_or_init(|| {
        let tls = nano_server_net::cluster_tls::ClusterTls::effective();
        let config = match &tls {
            // Probes target the peers' public listener (health, metrics), not
            // the auto-mode cluster identity: trust the public WebPKI roots.
            nano_server_net::cluster_tls::ClusterTls::Auto(_) => None,
            _ => tls
                .client_config()
                .map_err(|e| format!("cluster TLS config: {e}"))?,
        };
        match config {
            Some(c) => Ok(c),
            None => nano_server_net::cluster_tls::client_config(
                &nano_server_net::cluster_tls::ClusterTlsPaths::default(),
            )
            .map_err(|e| format!("cluster TLS config: {e}")),
        }
    })
    .clone()
}

/// Issues a `GET {base_url}{path}` and returns `(status, body)`, sharing one
/// plain-HTTP client + the health-probe timeout for both metrics probes.
/// Authenticates as a cluster peer ([`peer_http_get_as`]).
async fn peer_http_get(
    base_url: &str,
    path: &str,
) -> Result<(hyper::StatusCode, hyper::body::Bytes), String> {
    peer_http_get_with_fallback(
        base_url,
        path,
        nano_server_net::secret::outbound_peer_credential(),
        nano_server_net::remote_auth::outbound_authorization(),
    )
    .await
}

/// Probes with the selected credential ([`select_peer_probe_credential`]) and,
/// when the cluster secret was presented and the peer answered 401 while an API
/// bearer is also configured, retries once with that bearer. A peer still on a
/// binary that admits the cluster secret only on `/cluster` (mixed-version
/// rolling upgrade) then keeps answering read-only topology/metrics probes.
async fn peer_http_get_with_fallback(
    base_url: &str,
    path: &str,
    cluster_secret: Option<(&'static str, String)>,
    api_bearer: Option<String>,
) -> Result<(hyper::StatusCode, hyper::body::Bytes), String> {
    let used_secret = cluster_secret.is_some();
    let first = peer_http_get_as(
        base_url,
        path,
        select_peer_probe_credential(cluster_secret, api_bearer.clone()),
    )
    .await?;
    match api_bearer {
        Some(bearer) if used_secret && first.0 == hyper::StatusCode::UNAUTHORIZED => {
            peer_http_get_as(base_url, path, Some(("authorization", bearer))).await
        }
        _ => Ok(first),
    }
}

/// The credential a peer probe presents: the cluster secret when configured,
/// else the shared `NANOBPM_API_TOKEN` bearer (token-only clusters, #2299,
/// which the `/cluster` dial also supports). OIDC/basic credentials are never
/// forwarded.
fn select_peer_probe_credential(
    cluster_secret: Option<(&'static str, String)>,
    api_bearer: Option<String>,
) -> Option<(&'static str, String)> {
    cluster_secret.or_else(|| api_bearer.map(|b| ("authorization", b)))
}

/// A peer base URL to probe, after the auto-mode upgrade.
#[derive(Debug, PartialEq, Eq)]
struct ProbeBase {
    url: String,
    /// The probe uses the cluster's auto-mode mutual TLS identity and trust:
    /// an `http://` URL upgraded to TLS, or an `https://` URL, which in auto
    /// mode is the same secret-derived listener.
    auto_tls: bool,
}

/// Under cluster TLS (#2674) a peer is probed on its dedicated internal
/// cluster listener (same host, derived port), the only listener that
/// terminates the cluster's TLS; `None` when that port cannot be derived (the
/// probe then fails rather than present the secret on the public port). In
/// auto mode (#2575) an `http://` peer URL is probed over TLS, exactly as the
/// `/cluster` uplink dials it, so the cluster secret the probe presents never
/// crosses the wire in the clear. An `https://` peer in auto mode presents the
/// same secret-derived certificate and requires a client certificate, so it
/// gets the same auto client configuration. Without cluster TLS every URL is
/// probed as given.
fn probe_base_url(base_url: &str, auto_mode: bool, cluster_tls: bool) -> Option<ProbeBase> {
    if !cluster_tls && !auto_mode {
        return Some(ProbeBase {
            url: base_url.to_string(),
            auto_tls: false,
        });
    }
    let internal = nano_server_net::cluster_addr::internal_base_url(base_url)?;
    if !auto_mode {
        // Explicit cluster TLS: the internal listener is TLS-only, so the probe
        // must speak https:// whatever the public scheme is (as peer ws_url does).
        let url =
            nano_server_net::cluster_tls::upgrade_plaintext_url(&internal).unwrap_or(internal);
        return Some(ProbeBase {
            url,
            auto_tls: false,
        });
    }
    let base_url = internal.as_str();
    let has_scheme = |scheme: &str| {
        base_url
            .get(..scheme.len())
            .is_some_and(|p| p.eq_ignore_ascii_case(scheme))
    };
    Some(
        match has_scheme("http://")
            .then(|| nano_server_net::cluster_tls::upgrade_plaintext_url(base_url))
            .flatten()
        {
            Some(url) => ProbeBase {
                url,
                auto_tls: true,
            },
            None => ProbeBase {
                url: base_url.to_string(),
                auto_tls: has_scheme("https://"),
            },
        },
    )
}

/// The auto-mode probe client: the node's own rotating cluster identity and
/// trust in the derived cluster CAs (the `/cluster` uplink's configuration).
#[cfg(test)]
mod peer_probe_redaction_tests {
    /// A peer probe error (surfaced in REST error bodies) never echoes the
    /// credentials of a configured peer URL.
    #[tokio::test]
    async fn probe_error_redacts_peer_credentials() {
        let err = super::peer_http_get_as(
            "http://alice:hunter2@host:badport/?token=s3cr3t",
            "/x",
            None,
        )
        .await
        .unwrap_err();
        assert!(!err.contains("hunter2") && !err.contains("alice"), "{err}");
        assert!(!err.contains("s3cr3t"), "{err}");
    }
}

fn auto_probe_tls() -> Result<std::sync::Arc<rustls::ClientConfig>, String> {
    static CFG: std::sync::OnceLock<Result<std::sync::Arc<rustls::ClientConfig>, String>> =
        std::sync::OnceLock::new();
    CFG.get_or_init(|| {
        nano_server_net::cluster_tls::ClusterTls::effective()
            .client_config()
            .map_err(|e| format!("cluster TLS config: {e}"))?
            .ok_or_else(|| "cluster TLS: auto mode has no client configuration".to_string())
    })
    .clone()
}

/// [`peer_http_get`] with an explicit peer credential `(header, value)`.
async fn peer_http_get_as(
    base_url: &str,
    path: &str,
    credential: Option<(&'static str, String)>,
) -> Result<(hyper::StatusCode, hyper::body::Bytes), String> {
    // `https://` peers (cluster TLS, #2302) are probed with the same trust and
    // client identity as the `/cluster` uplink; `http://` stays plain only when
    // cluster TLS is not configured, so the cluster secret never leaves in the clear.
    // In auto mode (#2575) an `http://` peer is probed over the cluster's mutual
    // TLS on the same port, as the `/cluster` uplink dials it.
    let transport = nano_server_net::cluster_tls::ClusterTls::effective();
    let first = match probe_base_url(
        base_url,
        transport.upgrades_plaintext_urls(),
        transport.is_enabled(),
    ) {
        Some(base) => {
            peer_http_get_at(base, path, credential.clone(), transport.is_enabled()).await
        }
        None => Err(format!(
            "peer {}: cannot derive its internal cluster port",
            nano_server_runtime::secret_env::redact_value(base_url)
        )),
    };
    match (
        first,
        plaintext_probe_fallback(base_url, transport.accepts_plaintext_peers()),
    ) {
        // Enabled but not enforced (#3045): a peer that has not enabled
        // cluster TLS yet serves no TLS internal listener, so probe it on its
        // URL as given, exactly as the `/cluster` uplink falls back to a
        // plaintext link (`PeerLink::connect_requiring`).
        (Err(e), Some(base)) => {
            tracing::warn!(
                peer = %nano_server_runtime::secret_env::redact_value(base_url),
                "cluster TLS not enforced: TLS probe failed ({e}); falling back to a PLAINTEXT probe"
            );
            peer_http_get_at(base, path, credential, false).await
        }
        (first, _) => first,
    }
}

/// The plaintext probe target an unenforced auto-mode node (#3045) falls back
/// to after a failed TLS probe: the peer URL as given (the legacy probe
/// endpoint of a node without cluster TLS). `None` when cluster TLS is
/// enforced or off, so no fallback ever happens outside the rollout stage.
fn plaintext_probe_fallback(base_url: &str, accepts_plaintext_peers: bool) -> Option<ProbeBase> {
    accepts_plaintext_peers.then(|| ProbeBase {
        url: base_url.to_string(),
        auto_tls: false,
    })
}

/// One probe of `{base.url}{path}`; `refuse_plaintext` refuses an `http://`
/// target (cluster TLS configured and enforced).
async fn peer_http_get_at(
    base: ProbeBase,
    path: &str,
    credential: Option<(&'static str, String)>,
    refuse_plaintext: bool,
) -> Result<(hyper::StatusCode, hyper::body::Bytes), String> {
    use http_body_util::BodyExt;
    use hyper_util::client::legacy::Client;
    use hyper_util::rt::TokioExecutor;

    let uri: hyper::Uri = format!("{}{}", base.url.trim_end_matches('/'), path)
        .parse()
        .map_err(|e| format!("bad peer url: {e}"))?;
    let secure = uri.scheme() == Some(&hyper::http::uri::Scheme::HTTPS);
    let tls_config = if base.auto_tls {
        auto_probe_tls()?
    } else {
        nano_server_net::cluster_tls::refuse_plaintext_peer(secure, refuse_plaintext)?;
        peer_probe_tls()?
    };
    let connector = hyper_rustls::HttpsConnectorBuilder::new()
        .with_tls_config((*tls_config).clone())
        .https_or_http()
        .enable_http1()
        .build();
    let client: Client<_, http_body_util::Empty<hyper::body::Bytes>> =
        Client::builder(TokioExecutor::new()).build(connector);

    let fut = async {
        let mut req = hyper::Request::get(uri);
        // Probes authenticate as a cluster PEER, never as an API client: the
        // cluster secret (the receiving gate admits it on the read-only probe
        // routes only), plus the cluster mTLS client identity presented by
        // `peer_probe_tls` when configured. So probes work whatever API auth
        // the peers use (file tokens, OIDC, basic). Token-only clusters fall
        // back to the shared API bearer (`select_peer_probe_credential`).
        if let Some((name, value)) = credential {
            req = req.header(name, value);
        }
        let req = req
            .body(http_body_util::Empty::new())
            .map_err(|e| format!("bad peer request: {e}"))?;
        let resp = client
            .request(req)
            .await
            .map_err(|e| format!("connect: {e}"))?;
        let status = resp.status();
        let body = resp
            .into_body()
            .collect()
            .await
            .map_err(|e| format!("read: {e}"))?
            .to_bytes();
        Ok::<_, String>((status, body))
    };

    tokio::time::timeout(HEALTH_PROBE_TIMEOUT, fut)
        .await
        .map_err(|_| "timeout".to_string())?
}

/// Probes `GET {base_url}/console/api/metrics`. `Ok(Some(_))` on success,
/// `Ok(None)` when the peer's console API is unavailable to us (see
/// [`console_metrics_unavailable`] — caller falls back to Prometheus), `Err`
/// on any transport/parse failure.
async fn probe_peer_console_metrics(base_url: &str) -> Result<Option<MetricsDto>, String> {
    let (status, body) = peer_http_get(base_url, "/console/api/metrics").await?;
    if console_metrics_unavailable(status.as_u16()) {
        return Ok(None);
    }
    if !status.is_success() {
        return Err(format!("HTTP {}", status.as_u16()));
    }
    serde_json::from_slice::<MetricsDto>(&body)
        .map(Some)
        .map_err(|e| format!("parse: {e}"))
}

/// Whether a peer's `/console/api/metrics` status means "no console API for
/// this caller" rather than a failure: 404 (console feature off), 403 (the
/// local-operator boundary, #2299, refuses non-loopback callers) or 401 (the
/// console API is not a peer-probe route, so the cluster secret we present
/// is not admitted there). All fall back to the always-on Prometheus
/// `/metrics` scrape, which the cluster secret does admit.
fn console_metrics_unavailable(status: u16) -> bool {
    matches!(status, 401 | 403 | 404)
}

/// Scrapes a console-less peer's always-on `GET {base_url}/metrics` Prometheus
/// exposition and reconstructs a [`MetricsDto`]. Every dashboard field maps to a
/// permanent series. Since ADR 0035 the two formerly-approximated fields —
/// `active_instances` (the true active COUNT) and `recovery` (per-partition
/// leadership) — are exported as scrape-computed gauges, so a console-less peer
/// now reports full fidelity; the old approximations remain only as a fallback
/// for a pre-0035 peer (see [`metrics_dto_from_prometheus`]).
async fn probe_peer_prometheus_metrics(base_url: &str) -> Result<MetricsDto, String> {
    let (status, body) = peer_http_get(base_url, "/metrics").await?;
    if !status.is_success() {
        return Err(format!("HTTP {}", status.as_u16()));
    }
    let text = std::str::from_utf8(&body).map_err(|e| format!("utf8: {e}"))?;
    Ok(metrics_dto_from_prometheus(text))
}

/// A parsed Prometheus text-exposition scrape: one `(name{labels}, value)` per
/// sample line (comments/blank lines skipped). nanobpm label values never
/// contain spaces, so splitting each line on its first space is unambiguous.
struct PromScrape(Vec<(String, f64)>);

impl PromScrape {
    fn parse(text: &str) -> Self {
        let mut samples = Vec::new();
        for line in text.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let Some((key, rest)) = line.split_once(' ') else {
                continue;
            };
            let Some(tok) = rest.split_whitespace().next() else {
                continue;
            };
            let value = match tok {
                "+Inf" => f64::INFINITY,
                "-Inf" => f64::NEG_INFINITY,
                "NaN" => f64::NAN,
                other => match other.parse::<f64>() {
                    Ok(v) => v,
                    Err(_) => continue,
                },
            };
            samples.push((key.to_string(), value));
        }
        PromScrape(samples)
    }

    /// Value of a bare (label-free) series, e.g. `nanobpm_commit_inflight`.
    fn gauge(&self, name: &str) -> f64 {
        self.0
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| *v)
            .unwrap_or(0.0)
    }

    /// Value of a bare (label-free) series if present, else `None` — lets a
    /// caller distinguish a legitimately-zero gauge from an absent one (e.g. a
    /// pre-ADR-0035 peer that doesn't export it, so the caller can fall back).
    fn get(&self, name: &str) -> Option<f64> {
        self.0.iter().find(|(k, _)| k == name).map(|(_, v)| *v)
    }

    /// Value of the first series named `name` whose label set contains `frag`
    /// (e.g. `protocol="rest"`).
    fn labeled(&self, name: &str, frag: &str) -> f64 {
        let prefix = format!("{name}{{");
        self.0
            .iter()
            .find(|(k, _)| k.starts_with(&prefix) && k.contains(frag))
            .map(|(_, v)| *v)
            .unwrap_or(0.0)
    }

    /// Sum over every series named `name` regardless of labels (bare or any
    /// label set), e.g. summing `nanobpm_admission_shed_total{reason=...}`.
    fn sum(&self, name: &str) -> f64 {
        let braced = format!("{name}{{");
        self.0
            .iter()
            .filter(|(k, _)| k == name || k.starts_with(&braced))
            .map(|(_, v)| *v)
            .sum()
    }
}

/// Reconstructs a [`MetricsDto`] from a peer's Prometheus scrape. Mirrors
/// [`build_local_metrics`] field-for-field so a console-less peer reports the
/// same shape — and, since ADR 0035, the same fidelity — as a console peer,
/// falling back to the old proxies only for a pre-0035 peer.
fn metrics_dto_from_prometheus(text: &str) -> MetricsDto {
    let s = PromScrape::parse(text);

    let creates_rest = s.labeled("nanobpm_creates_total", "protocol=\"rest\"") as u64;
    let creates_stream = s.labeled("nanobpm_creates_total", "protocol=\"stream\"") as u64;
    let completions_rest = s.labeled("nanobpm_job_completions_total", "protocol=\"rest\"") as u64;
    let completions_stream =
        s.labeled("nanobpm_job_completions_total", "protocol=\"stream\"") as u64;

    let mean_ms = |sum: f64, count: f64| {
        if count == 0.0 {
            0.0
        } else {
            sum / count * 1000.0
        }
    };
    let mean = |sum: f64, count: f64| if count == 0.0 { 0.0 } else { sum / count };

    let busy = s.gauge("nanobpm_journal_writer_busy_seconds");
    let idle = s.gauge("nanobpm_journal_writer_idle_seconds");
    let writer_busy_ratio = if busy + idle == 0.0 {
        0.0
    } else {
        busy / (busy + idle)
    };

    let resident = s.labeled("nanobpm_jemalloc_bytes", "kind=\"resident\"");

    let timestamp_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);

    MetricsDto {
        timestamp_ms,
        // Prefer the scrape-computed true COUNT (ADR 0035); fall back to the
        // active_backlog (created−completed) proxy for a pre-0035 peer that
        // doesn't export it.
        active_instances: s
            .get("nanobpm_active_instances")
            .map(|v| v as i64)
            .unwrap_or_else(|| s.gauge("nanobpm_active_backlog") as i64),

        creates_rest,
        creates_stream,
        creates_total: creates_rest + creates_stream,
        completions_rest,
        completions_stream,
        completions_total: completions_rest + completions_stream,

        connections_active: s.gauge("nanobpm_stream_connections_active") as i64,
        commit_inflight: s.gauge("nanobpm_commit_inflight") as i64,

        commits_total: s.gauge("nanobpm_journal_commits_total") as u64,
        writes_total: s.gauge("nanobpm_journal_writes_total") as u64,
        bytes_total: s.gauge("nanobpm_journal_bytes_total") as u64,
        credit_stalls_total: s.gauge("nanobpm_stream_credit_stalls_total") as u64,

        fsync_mean_ms: mean_ms(
            s.gauge("nanobpm_journal_fsync_seconds_sum"),
            s.gauge("nanobpm_journal_fsync_seconds_count"),
        ),
        commit_wait_mean_ms: mean_ms(
            s.gauge("nanobpm_commit_wait_seconds_sum"),
            s.gauge("nanobpm_commit_wait_seconds_count"),
        ),
        commit_batch_mean: mean(
            s.gauge("nanobpm_journal_commit_batch_size_sum"),
            s.gauge("nanobpm_journal_commit_batch_size_count"),
        ),
        frame_processing_mean_ms: mean_ms(
            s.gauge("nanobpm_stream_frame_processing_seconds_sum"),
            s.gauge("nanobpm_stream_frame_processing_seconds_count"),
        ),

        writer_busy_ratio,

        resident_bytes: (resident > 0.0).then_some(resident as u64),

        ceiling_throughput: s.labeled("nanobpm_ceiling_active", "ceiling=\"throughput\"") != 0.0,
        ceiling_memory: s.labeled("nanobpm_ceiling_active", "ceiling=\"memory\"") != 0.0,
        ceiling_exporter: s.labeled("nanobpm_ceiling_active", "ceiling=\"exporter\"") != 0.0,
        ceiling_flow_control: s.labeled("nanobpm_ceiling_active", "ceiling=\"flow_control\"")
            != 0.0,
        exporter_fill_permille: s.gauge("nanobpm_exporter_fill_permille") as i64,
        sla_mode: if s.labeled("nanobpm_sla_mode", "mode=\"admission\"") != 0.0 {
            "admission"
        } else {
            "latency"
        }
        .to_string(),
        pending_create_queue: s.gauge("nanobpm_pending_create_queue") as i64,
        active_backlog: s.gauge("nanobpm_active_backlog") as i64,
        admission_backlog_limit: s.labeled("nanobpm_admission_limit", "limit=\"backlog\"") as i64,
        admission_create_queue_limit: s.labeled("nanobpm_admission_limit", "limit=\"create_queue\"")
            as i64,
        admission_shed_total: s.sum("nanobpm_admission_shed_total") as u64,

        // Per-partition leadership is now exported on scrape (ADR 0035); read it
        // back when present, else default (pre-0035 peer).
        recovery: recovery_from_prometheus(&s),
    }
}

/// Reconstructs a [`RecoveryDto`] from a peer's scraped recovery gauges (ADR
/// 0035). Returns the steady-state default when none are present (a pre-0035
/// peer that doesn't export them).
fn recovery_from_prometheus(s: &PromScrape) -> RecoveryDto {
    match s.get("nanobpm_partition_owned") {
        None => RecoveryDto::default(),
        Some(owned) => recovery_dto_from_counts(
            owned as u32,
            s.gauge("nanobpm_partition_reclaimed") as u32,
            s.gauge("nanobpm_partition_catching_up") as u32,
            s.gauge("nanobpm_partition_handing_off") as u32,
            s.get("nanobpm_handoff_lag_entries").map(|v| v as u64),
        ),
    }
}

// ---------------------------------------------------------------------------
// Process Instance Explorer API
// ---------------------------------------------------------------------------

#[derive(Serialize)]
struct InstanceDto {
    /// u64 engine key rendered as a string — keys exceed JS's safe integer range.
    key: String,
    process_id: String,
    process_definition_key: String,
    version: i32,
    /// `Active` | `Suspended` | `Completed` | `Terminated`.
    state: String,
    start_date_ms: u64,
    has_incident: bool,
    business_id: Option<String>,
    tags: Vec<String>,
    /// ISO-8601 datetime of the most recent suspension while the instance is
    /// `Suspended`, else `None` (serialized `null`). ALWAYS present — mirrors the
    /// gateway v2 `ProcessInstanceResult.suspendedDate`. Derived from the read
    /// model's `suspended_date_ms` column, the same single source of truth that
    /// derives the `Suspended` state, so the two cannot drift.
    #[serde(rename = "suspendedDate")]
    suspended_date: Option<String>,
    /// C8 parent linkage for a call-activity **child** process instance: the key
    /// of the calling (parent) process instance. `None` for a top-level
    /// instance. Mirrors C8's `parentProcessInstanceKey`.
    parent_process_instance_key: Option<String>,
    /// C8 parent linkage for a call-activity **child** process instance: the
    /// element-instance key of the call-activity that spawned this instance in
    /// the parent. `None` for a top-level instance. Mirrors C8's
    /// `parentElementInstanceKey`.
    parent_element_instance_key: Option<String>,
    /// Set only when the instance was read from the history archive (#1783).
    #[serde(skip_serializing_if = "Option::is_none")]
    archived: Option<ArchiveLocationDto>,
}

impl From<&nano_server_storage::readstore::ProcessInstanceRow> for InstanceDto {
    fn from(r: &nano_server_storage::readstore::ProcessInstanceRow) -> Self {
        InstanceDto {
            key: r.key.to_string(),
            process_id: r.process_id.clone(),
            process_definition_key: r.process_definition_key.clone(),
            version: r.version,
            state: format!("{:?}", r.state),
            start_date_ms: r.start_date_ms,
            has_incident: r.has_incident,
            business_id: r.business_id.clone(),
            tags: r.tags.clone(),
            suspended_date: r.suspended_date_ms.map(|ms| {
                // A present column ALWAYS projects to a present datetime string:
                // map (not and_then) so an out-of-range millis value falls back
                // to epoch rather than collapsing to `null`, which would let the
                // wire `suspendedDate` drift from the `Suspended` state derived
                // from the same column. Mirrors the gateway v2 projection.
                //
                // `suspended_date_ms` is a `u64`, so use a checked `i64::try_from`
                // instead of an `as` cast: a value `> i64::MAX` would otherwise
                // wrap to a negative `i64` and yield an arbitrary *pre-epoch*
                // datetime rather than the intended epoch fallback.
                ms_to_rfc3339(ms)
            }),
            parent_process_instance_key: r.parent_process_instance_key.map(|k| k.to_string()),
            parent_element_instance_key: r.parent_element_instance_key.map(|k| k.to_string()),
            archived: None,
        }
    }
}

#[cfg(test)]
mod instance_dto_parent_linkage_tests {
    use nano_server_storage::readstore::ProcessInstanceRow;
    use nanobpmn_engine_core::{Key, ProcessInstanceState};

    use super::*;

    fn row(parent_pi: Option<Key>, parent_ei: Option<Key>) -> ProcessInstanceRow {
        ProcessInstanceRow {
            key: 100,
            process_id: "child".to_string(),
            process_definition_id: "child".to_string(),
            process_definition_key: "7".to_string(),
            version: 1,
            state: ProcessInstanceState::Active,
            start_date_ms: 1_700_000_000_000,
            has_incident: false,
            tags: vec![],
            business_id: None,
            parent_process_instance_key: parent_pi,
            parent_element_instance_key: parent_ei,
            suspended_date_ms: None,
            end_date_ms: None,
        }
    }

    #[test]
    fn call_activity_child_passes_parent_linkage_through_as_strings() {
        let dto = InstanceDto::from(&row(Some(42), Some(4242)));
        assert_eq!(dto.parent_process_instance_key.as_deref(), Some("42"));
        assert_eq!(dto.parent_element_instance_key.as_deref(), Some("4242"));

        // Serialized wire shape carries the parent linkage as string|null fields.
        let json = serde_json::to_value(&dto).unwrap();
        assert_eq!(json["parent_process_instance_key"], "42");
        assert_eq!(json["parent_element_instance_key"], "4242");
    }

    #[test]
    fn top_level_instance_has_null_parent_linkage() {
        let dto = InstanceDto::from(&row(None, None));
        assert!(dto.parent_process_instance_key.is_none());
        assert!(dto.parent_element_instance_key.is_none());

        let json = serde_json::to_value(&dto).unwrap();
        assert!(json["parent_process_instance_key"].is_null());
        assert!(json["parent_element_instance_key"].is_null());
    }

    #[test]
    fn suspended_date_projects_to_an_always_present_nullable_iso_string() {
        // Not suspended: the key is present and null (mirrors the gateway v2
        // `ProcessInstanceResult.suspendedDate`, which is always present).
        let json = serde_json::to_value(InstanceDto::from(&row(None, None))).unwrap();
        assert!(
            json.as_object().unwrap().contains_key("suspendedDate"),
            "suspendedDate must always be present on the wire"
        );
        assert!(json["suspendedDate"].is_null());

        // Suspended: the read-model `suspended_date_ms` column renders as an
        // ISO-8601 datetime string, the same single source of truth that derives
        // the `Suspended` state so the two cannot drift.
        let mut r = row(None, None);
        r.state = ProcessInstanceState::Suspended;
        r.suspended_date_ms = Some(1_700_000_000_000);
        let dto = InstanceDto::from(&r);
        assert_eq!(
            dto.suspended_date.as_deref(),
            Some("2023-11-14T22:13:20+00:00")
        );
        assert_eq!(dto.state, "Suspended");

        // Out-of-range `u64` millis (> i64::MAX) must fall back to the epoch,
        // NOT wrap through an `as` cast into an arbitrary pre-epoch datetime:
        // the column is present, so the wire value stays present (never null)
        // and never drifts negative.
        let mut r = row(None, None);
        r.state = ProcessInstanceState::Suspended;
        r.suspended_date_ms = Some(u64::MAX);
        let dto = InstanceDto::from(&r);
        assert_eq!(
            dto.suspended_date.as_deref(),
            Some("1970-01-01T00:00:00+00:00"),
            "an out-of-range millis value falls back to epoch, not a wrapped pre-epoch time"
        );
    }
}

/// One page of process instances plus the total row count, so the console can
/// render a pager without a second request.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InstancePage {
    items: Vec<InstanceDto>,
    total: i64,
    page: i64,
    page_size: i64,
    /// Completeness notice, present only for `include=archive` (#1783).
    #[serde(skip_serializing_if = "Option::is_none")]
    archive: Option<ArchiveCompletenessDto>,
}

#[derive(Serialize)]
struct VariableDto {
    name: String,
    /// Serialized-JSON value string, mirroring Camunda's wire representation.
    value: String,
    scope_key: String,
}

#[derive(Serialize)]
struct JobDto {
    key: String,
    element_id: String,
    job_type: String,
    state: String,
    retries: i32,
    worker: Option<String>,
    deadline_ms: Option<u64>,
    /// Logical instant (ms since epoch) the current activation lock was acquired.
    /// Only populated for a job the engine reports as `Activated` (studio overlay).
    activated_at_ms: Option<u64>,
    /// The current lock window (`deadline - activated_at`) the job is held for.
    /// Derived from the *live* deadline, so it moves when an `UpdateJobTimeout`
    /// extends (or shortens) the lock and the Explorer's "Timeout" reflects the
    /// modification. `None` unless currently activated.
    timeout_ms: Option<u64>,
}

#[derive(Serialize)]
struct IncidentDto {
    key: String,
    element_id: String,
    kind: String,
    state: String,
    reason: String,
    created_at_ms: u64,
}

impl From<&nano_server_storage::readstore::IncidentRow> for IncidentDto {
    fn from(i: &nano_server_storage::readstore::IncidentRow) -> Self {
        IncidentDto {
            key: i.key.to_string(),
            element_id: i.element_id.clone(),
            kind: format!("{:?}", i.kind),
            state: format!("{:?}", i.state),
            reason: i.reason.clone(),
            created_at_ms: i.created_at_ms,
        }
    }
}

#[derive(Serialize)]
pub struct InstanceDetailDto {
    instance: InstanceDto,
    variables: Vec<VariableDto>,
    jobs: Vec<JobDto>,
    incidents: Vec<IncidentDto>,
    active_elements: Vec<ActiveElementDto>,
    /// The child process instances this instance spawned via call activities
    /// (parent -> child navigation, #1115). Empty when it has no call activities
    /// (or none have spawned a child yet).
    called_instances: Vec<CalledInstanceDto>,
    /// What maps a variable's `scope_key` to its element and run (#4583).
    /// Absent only for an archived record that carries none or whose rows do
    /// not decode.
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    element_instances: Option<ElementInstancesDto>,
}

/// The instance's element instances, bounded by [`MAX_ELEMENT_INSTANCES`]
/// (#4583). `total` counts all of them, so a truncated list is never silent.
#[derive(Serialize)]
struct ElementInstancesDto {
    #[serde(rename = "element_instances")]
    items: Vec<ElementInstanceDto>,
    #[serde(rename = "element_instances_total")]
    total: usize,
}

/// One run of an element: the scope a local variable belongs to.
#[derive(Serialize)]
struct ElementInstanceDto {
    /// Element instance key, the `scope_key` of the run's local variables.
    key: String,
    element_id: String,
    element_name: Option<String>,
    element_type: String,
    /// `Active` | `Completed` | `Terminated`.
    state: String,
    start_date_ms: u64,
    /// The enclosing element instance (sub-process, multi-instance body);
    /// `None` at process level.
    parent_scope_key: Option<String>,
}

/// How many element instances without local variables the instance detail
/// lists. Runs that own variables are always listed: the detail already
/// carries those variables, and each must resolve to its element.
const MAX_ELEMENT_INSTANCES: usize = 1000;

/// Bounds an instance's element instances to those owning a variable plus, up
/// to `max` rows in all, the active ones and then the newest. Listed in start
/// order, so the runs of one element number stably.
fn build_element_instances(
    mut rows: Vec<nano_server_storage::readstore::ElementInstanceRow>,
    variables: &[VariableDto],
    max: usize,
) -> ElementInstancesDto {
    use nano_server_storage::readstore::ElementInstanceState;

    let total = rows.len();
    if total > max {
        let scopes: std::collections::HashSet<&str> =
            variables.iter().map(|v| v.scope_key.as_str()).collect();
        let (mut kept, mut rest): (Vec<_>, Vec<_>) = rows
            .into_iter()
            .partition(|e| scopes.contains(e.element_instance_key.to_string().as_str()));
        rest.sort_by_key(|e| {
            (
                e.state != ElementInstanceState::Active,
                std::cmp::Reverse((e.start_date_ms, e.element_instance_key)),
            )
        });
        rest.truncate(max.saturating_sub(kept.len()));
        kept.append(&mut rest);
        rows = kept;
    }
    rows.sort_by_key(|e| (e.start_date_ms, e.element_instance_key));
    ElementInstancesDto {
        items: rows
            .into_iter()
            .map(|e| ElementInstanceDto {
                key: e.element_instance_key.to_string(),
                parent_scope_key: (e.scope_key != 0 && e.scope_key != e.instance_key)
                    .then(|| e.scope_key.to_string()),
                element_id: e.element_id,
                element_name: e.element_name,
                element_type: e.element_type,
                state: format!("{:?}", e.state),
                start_date_ms: e.start_date_ms,
            })
            .collect(),
        total,
    }
}

/// One child process instance spawned by a call activity in this (parent)
/// instance — the parent -> child navigation surface (#1115). Mirrors Operate's
/// Details-tab "Called Process Instance" row; a multi-instance call activity
/// yields N entries that all share one `calling_element_id`.
#[derive(Serialize)]
struct CalledInstanceDto {
    /// u64 child instance key rendered as a string.
    key: String,
    process_id: String,
    version: i32,
    /// `Active` | `Completed` | `Terminated`.
    state: String,
    has_incident: bool,
    start_date_ms: u64,
    /// BPMN id of the call-activity cell in the parent that spawned the child,
    /// resolved from the child's `parent_element_instance_key` via the parent's
    /// element-instance rows. Resolution does not depend on the cell still being
    /// active (a COMPLETED call activity resolves too). `None` when the calling
    /// element instance is no longer resolvable (e.g. evicted).
    calling_element_id: Option<String>,
    /// The call-activity cell's BPMN name, when the model carries one.
    calling_element_name: Option<String>,
}

/// Builds the `called_instances` list for a parent instance: for each child row
/// (already filtered to `parent_process_instance_key == parent`), resolves the
/// child's `parent_element_instance_key` back to the calling call-activity's
/// BPMN element id (and name) via `resolve_calling_element`.
///
/// Pure over the resolver so the single / multi / none cases are unit-testable
/// without a store. The resolver is expected to read a single element instance
/// by key **without** a state filter (see [`readstore::ReadModel::element_instance`]),
/// so a COMPLETED call-activity cell still resolves — satisfying the contract
/// that resolution must not depend on the cell being currently active. A
/// multi-instance call activity's children each carry their own inner
/// `parent_element_instance_key`, but all resolve to the same BPMN
/// `element_id`, so the N entries share one `calling_element_id`.
fn build_called_instances(
    children: &[nano_server_storage::readstore::ProcessInstanceRow],
    mut resolve_calling_element: impl FnMut(
        nanobpmn_engine_core::Key,
    ) -> Option<
        nano_server_storage::readstore::ElementInstanceRow,
    >,
) -> Vec<CalledInstanceDto> {
    children
        .iter()
        .map(|child| {
            let calling = child
                .parent_element_instance_key
                .and_then(&mut resolve_calling_element);
            CalledInstanceDto {
                key: child.key.to_string(),
                process_id: child.process_id.clone(),
                version: child.version,
                state: format!("{:?}", child.state),
                has_incident: child.has_incident,
                start_date_ms: child.start_date_ms,
                calling_element_id: calling.as_ref().map(|e| e.element_id.clone()),
                calling_element_name: calling.and_then(|e| e.element_name),
            }
        })
        .collect()
}

/// An element instance currently in the `Active` state — a live token position.
/// Unlike jobs (service tasks only), this covers wait states with no job
/// (intermediate catch events, receive tasks, timers, event-based gateways) and
/// active (sub)process bodies, so the Explorer overlay can highlight a waiting
/// instance's location.
#[derive(Serialize)]
pub struct ActiveElementDto {
    element_id: String,
    element_type: String,
    element_name: Option<String>,
}

/// `GET /console/api/instances?page=N&pageSize=M&state=…&hasIncident=…` — one
/// page of process instances, newest first, plus the total count for the pager.
/// The caller supplies `fetch(offset, limit)`, which returns the page's rows
/// and the filtered total from the shared search layer
/// (`nanobpmn_search::process_instance::process_instance_rows_page`, #2169),
/// so the console filters with exactly the `searchProcessInstances` algebra and
/// the pager total always tracks the filtered set.
pub fn instances<E>(
    page: i64,
    page_size: i64,
    fetch: impl FnOnce(
        usize,
        usize,
    ) -> Result<
        (
            Vec<nano_server_storage::readstore::ProcessInstanceRow>,
            usize,
        ),
        E,
    >,
) -> Result<InstancePage, E> {
    let (page, page_size, offset, limit) = page_window(page, page_size);
    let (rows, total) = fetch(offset, limit)?;
    Ok(InstancePage {
        items: rows.iter().map(InstanceDto::from).collect(),
        total: i64::try_from(total).unwrap_or(i64::MAX),
        page,
        page_size,
        archive: None,
    })
}

/// One deployed BPMN process summarised over its versions (#2874).
#[derive(Serialize, Debug, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ProcessDefinitionGroupDto {
    process_definition_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    latest_version: i32,
    latest_key: String,
    version_count: i32,
}

/// `GET /console/api/process-definitions` — one page of processes.
#[derive(Serialize, Debug, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ProcessDefinitionGroupPage {
    items: Vec<ProcessDefinitionGroupDto>,
    total: i64,
    page: i64,
    page_size: i64,
}

/// One deployed version of a process (#2874).
#[derive(Serialize, Debug, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ProcessDefinitionVersionDto {
    key: String,
    version: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
}

/// `GET /console/api/process-definition-versions` — one page of versions.
#[derive(Serialize, Debug, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ProcessDefinitionVersionPage {
    items: Vec<ProcessDefinitionVersionDto>,
    total: i64,
    page: i64,
    page_size: i64,
}

/// The clamped `(page, page_size, offset)` of a console page request, shared by
/// every paged console list so they clamp identically.
pub(crate) fn page_window(page: i64, page_size: i64) -> (i64, i64, usize, usize) {
    let page = page.max(0);
    let page_size = page_size.clamp(1, 500);
    let offset = usize::try_from(page.saturating_mul(page_size)).unwrap_or(usize::MAX);
    let limit = usize::try_from(page_size).unwrap_or(0);
    (page, page_size, offset, limit)
}

/// One page of process groups from the per-id summaries the read model
/// aggregates in SQL (ordered by id), filtered by a case-insensitive substring
/// of the id or latest name. `total` counts process ids. Pure, for unit tests.
pub fn process_definition_groups(
    groups: &[nano_server_storage::readstore::query::resources::process::ProcessDefinitionGroupRow],
    page: i64,
    page_size: i64,
    search: Option<&str>,
) -> ProcessDefinitionGroupPage {
    let (page, page_size, offset, limit) = page_window(page, page_size);
    let groups = groups.iter().map(|g| ProcessDefinitionGroupDto {
        process_definition_id: g.process_id.clone(),
        name: g.latest_name.clone(),
        latest_version: g.latest_version,
        latest_key: g.latest_key.to_string(),
        version_count: i32::try_from(g.version_count).unwrap_or(i32::MAX),
    });
    let needle = search
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_lowercase);
    let matched: Vec<ProcessDefinitionGroupDto> = groups
        .filter(|g| match &needle {
            None => true,
            Some(n) => {
                g.process_definition_id.to_lowercase().contains(n)
                    || g.name
                        .as_deref()
                        .is_some_and(|name| name.to_lowercase().contains(n))
            }
        })
        .collect();
    let total = i64::try_from(matched.len()).unwrap_or(i64::MAX);
    ProcessDefinitionGroupPage {
        items: matched.into_iter().skip(offset).take(limit).collect(),
        total,
        page,
        page_size,
    }
}

/// The deployed versions of one process id, newest first, one page. An unknown
/// id yields an empty page. Pure, for unit tests.
pub fn process_definition_versions(
    rows: &[nano_server_storage::readstore::ProcessDefinitionRow],
    process_definition_id: &str,
    page: i64,
    page_size: i64,
) -> ProcessDefinitionVersionPage {
    let (page, page_size, offset, limit) = page_window(page, page_size);
    let mut versions: Vec<&nano_server_storage::readstore::ProcessDefinitionRow> = rows
        .iter()
        .filter(|r| r.process_id == process_definition_id)
        .collect();
    versions.sort_by(|a, b| b.version.cmp(&a.version).then(b.key.cmp(&a.key)));
    let total = i64::try_from(versions.len()).unwrap_or(i64::MAX);
    ProcessDefinitionVersionPage {
        items: versions
            .into_iter()
            .skip(offset)
            .take(limit)
            .map(|r| ProcessDefinitionVersionDto {
                key: r.key.to_string(),
                version: r.version,
                name: r.name.clone(),
            })
            .collect(),
        total,
        page,
        page_size,
    }
}

#[cfg(test)]
mod process_definition_list_tests {
    use nano_server_storage::readstore::ProcessDefinitionRow;
    use nano_server_storage::readstore::query::resources::process::ProcessDefinitionGroupRow;

    use super::*;

    fn def(key: u64, id: &str, version: i32, name: Option<&str>) -> ProcessDefinitionRow {
        ProcessDefinitionRow {
            key,
            process_id: id.to_string(),
            version,
            name: name.map(str::to_string),
            is_latest: false,
            suspended: false,
        }
    }

    /// The per-id summaries the read model aggregates in SQL, folded here
    /// from version rows (latest version's key and name, version count).
    fn summarise(rows: &[ProcessDefinitionRow]) -> Vec<ProcessDefinitionGroupRow> {
        let mut groups: std::collections::BTreeMap<&str, ProcessDefinitionGroupRow> =
            std::collections::BTreeMap::new();
        for r in rows {
            let g =
                groups
                    .entry(r.process_id.as_str())
                    .or_insert_with(|| ProcessDefinitionGroupRow {
                        process_id: r.process_id.clone(),
                        latest_key: r.key,
                        latest_version: r.version,
                        latest_name: r.name.clone(),
                        version_count: 0,
                    });
            g.version_count += 1;
            if r.version > g.latest_version {
                g.latest_version = r.version;
                g.latest_key = r.key;
                g.latest_name = r.name.clone();
            }
        }
        groups.into_values().collect()
    }

    /// 7 processes, `p0`..`p6`, where `pN` has N+1 versions.
    fn corpus() -> Vec<ProcessDefinitionRow> {
        let mut rows = Vec::new();
        let mut key = 100;
        for n in 0..7 {
            for v in 1..=(n + 1) {
                key += 1;
                rows.push(def(
                    key,
                    &format!("p{n}"),
                    v,
                    Some(&format!("Proc {n} v{v}")),
                ));
            }
        }
        rows
    }

    #[test]
    fn groups_by_process_id_with_latest_version_and_count() {
        let page = process_definition_groups(&summarise(&corpus()), 0, 50, None);
        assert_eq!(page.total, 7);
        let p3 = &page.items[3];
        assert_eq!(p3.process_definition_id, "p3");
        assert_eq!(p3.latest_version, 4);
        assert_eq!(p3.version_count, 4);
        assert_eq!(p3.name.as_deref(), Some("Proc 3 v4"));
    }

    #[test]
    fn pages_over_more_than_one_page_of_processes() {
        let rows = summarise(&corpus());
        let ids = |p: &ProcessDefinitionGroupPage| -> Vec<String> {
            p.items
                .iter()
                .map(|g| g.process_definition_id.clone())
                .collect()
        };
        let first = process_definition_groups(&rows, 0, 3, None);
        let second = process_definition_groups(&rows, 1, 3, None);
        let third = process_definition_groups(&rows, 2, 3, None);
        let past = process_definition_groups(&rows, 3, 3, None);
        assert_eq!(ids(&first), ["p0", "p1", "p2"]);
        assert_eq!(ids(&second), ["p3", "p4", "p5"]);
        assert_eq!(ids(&third), ["p6"]);
        assert!(past.items.is_empty());
        for p in [&first, &second, &third, &past] {
            assert_eq!(p.total, 7);
            assert_eq!(p.page_size, 3);
        }
    }

    #[test]
    fn search_matches_id_or_latest_name_case_insensitively() {
        let rows = vec![
            def(1, "order-flow", 1, Some("Old title")),
            def(2, "order-flow", 2, Some("Checkout")),
            def(3, "invoice", 1, None),
        ];
        let rows = summarise(&rows);
        let ids = |q: &str| -> Vec<String> {
            process_definition_groups(&rows, 0, 50, Some(q))
                .items
                .into_iter()
                .map(|g| g.process_definition_id)
                .collect()
        };
        assert_eq!(ids("ORDER"), ["order-flow"]);
        assert_eq!(ids("checkout"), ["order-flow"]);
        // Only the latest version's name counts.
        assert!(ids("old title").is_empty());
        assert_eq!(ids("  "), ["invoice", "order-flow"]);
        assert_eq!(
            process_definition_groups(&rows, 0, 50, Some("voi")).total,
            1
        );
    }

    #[test]
    fn versions_are_newest_first_and_paged() {
        let rows = corpus();
        let page = process_definition_versions(&rows, "p4", 0, 2);
        assert_eq!(page.total, 5);
        let vs: Vec<i32> = page.items.iter().map(|v| v.version).collect();
        assert_eq!(vs, [5, 4]);
        let last = process_definition_versions(&rows, "p4", 2, 2);
        assert_eq!(
            last.items.iter().map(|v| v.version).collect::<Vec<_>>(),
            [1]
        );
        assert_eq!(process_definition_versions(&rows, "nope", 0, 50).total, 0);
    }
}

/// The live activation view of a single job, read from the authoritative engine
/// state (not the read model). Used to overlay the studio-only `Activated`
/// status — see [`apply_job_activation_overlay`] and [`instance_detail`].
#[derive(Clone, Debug)]
pub struct LiveJob {
    pub state: String,
    pub worker: Option<String>,
    pub deadline_ms: Option<u64>,
    pub activated_at_ms: Option<u64>,
}

/// Overlays live engine job state onto read-model job DTOs (studio-only, nano
/// enhancement — issue #608).
///
/// Job activation is a *volatile* lease that nano deliberately does not journal
/// or export under leader-local activation (see `console::trace`), so the read
/// model shows a leased job as `Created` until it completes. The engine, however,
/// holds the authoritative live state. This upgrades a read-model job still shown
/// as `Created` to the engine's live `Activated` view (state + worker + deadline)
/// when the engine reports it activated.
///
/// Under fully-replicated activation (`NANOBPMN_REPLICATE_ACTIVATION` resolving to
/// `Always`) the `JobActivated` event *is* exported, so the read-model row is
/// already `Activated` — but the projection stores only state/worker/deadline, not
/// `activated_at`, so `activated_at_ms`/`timeout_ms` stay null. An already-
/// `Activated` row is therefore enriched here too (its live `activated_at` filled
/// in and `timeout_ms` recomputed from the live deadline), so the "Timeout" field
/// reflects `UpdateJobTimeout` moves regardless of activation-replication mode.
///
/// Every other case is left exactly as the read model has it: a terminal/failed
/// row is never regressed, and a job the engine no longer holds (evicted on
/// completion) keeps its read-model state. Pure, so the merge is unit-testable
/// without an engine.
fn apply_job_activation_overlay(
    jobs: &mut [JobDto],
    live: &std::collections::HashMap<u64, LiveJob>,
) {
    for dto in jobs.iter_mut() {
        // Only enrich non-terminal, activatable rows: a job still shown as
        // `Created` (leader-local activation) or already `Activated` (replicated
        // activation). Terminal/failed states are never regressed.
        if dto.state != "Created" && dto.state != "Activated" {
            continue;
        }
        let Ok(key) = dto.key.parse::<u64>() else {
            continue;
        };
        if let Some(l) = live.get(&key)
            && l.state == "Activated"
        {
            dto.state = l.state.clone();
            dto.worker = l.worker.clone();
            dto.deadline_ms = l.deadline_ms;
            dto.activated_at_ms = l.activated_at_ms;
            // The current lock window (deadline - activated_at), derived from the
            // *live* deadline so it reflects any UpdateJobTimeout that moved the
            // deadline out (or in) since activation.
            dto.timeout_ms = l
                .deadline_ms
                .zip(l.activated_at_ms)
                .map(|(deadline, activated_at)| deadline.saturating_sub(activated_at));
        }
    }
}

/// `GET /console/api/instances/{key}` — one instance with its variables, jobs,
/// and incidents. Returns `Ok(None)` when the key is malformed or unknown
/// (404).
///
/// A key the hot read model no longer holds is looked up in the history
/// archive (#1783); a hit is returned with `instance.archived` set, and a
/// lookup that could not read everything it needed is `Err` (503), never a
/// 404.
pub async fn instance_detail(
    server: &dyn ConsoleServer,
    key: &str,
) -> Result<Option<InstanceDetailDto>, ArchiveLookupIncomplete> {
    let Ok(key) = key.parse::<u64>() else {
        return Ok(None);
    };
    let Some(row) = server.store().process_instance(key) else {
        return archived_instance_detail(server, key).await;
    };

    let variables: Vec<VariableDto> = server
        .store()
        .instance_variables(key)
        .iter()
        .map(|v| VariableDto {
            name: v.name.clone(),
            value: v.value.clone(),
            scope_key: v.scope_key.to_string(),
        })
        .collect();

    let mut jobs: Vec<JobDto> = server
        .store()
        .jobs_of_instance(key)
        .iter()
        .map(|j| JobDto {
            key: j.key.to_string(),
            element_id: j.element_id.clone(),
            job_type: j.job_type.clone(),
            state: format!("{:?}", j.state),
            retries: j.retries,
            worker: j.worker.clone(),
            deadline_ms: j.deadline_ms,
            activated_at_ms: None,
            timeout_ms: None,
        })
        .collect();

    // Studio-only enhancement (#608): surface the live `Activated` lease that the
    // read model can't see under leader-local activation. For jobs still shown as
    // `Created` — and for rows already `Activated` under replicated activation,
    // which carry no `activated_at`/`timeout_ms` from the projection — ask the
    // owning partition's engine (the authoritative holder of the volatile
    // activation lease) for their true state and overlay
    // `Activated` + worker + deadline + live lock window. On a non-leader node no
    // handle is found (or the job isn't resident) and the row is left as-is (still
    // correct). `POST /jobs/search` is intentionally NOT overlaid, keeping it at
    // Zeebe parity (Zeebe has no queryable Activated job state either). A few point
    // lookups, off the hot path.
    let overlay_keys: Vec<u64> = jobs
        .iter()
        .filter(|d| d.state == "Created" || d.state == "Activated")
        .filter_map(|d| d.key.parse::<u64>().ok())
        .collect();
    if !overlay_keys.is_empty() {
        let live = server
            .instance_job_overlay(nanobpmn_engine_core::partition_of(key), overlay_keys)
            .await;
        apply_job_activation_overlay(&mut jobs, &live);
    }

    let incidents: Vec<IncidentDto> = server
        .store()
        .incidents_matching(&nano_server_storage::readstore::RowPushdown {
            instance_keys: Some(vec![key]),
            ..Default::default()
        })
        .iter()
        .map(IncidentDto::from)
        .collect();

    let active_elements: Vec<ActiveElementDto> = server
        .store()
        .active_element_instances(key)
        .into_iter()
        .map(|e| ActiveElementDto {
            element_id: e.element_id,
            element_type: e.element_type,
            element_name: e.element_name,
        })
        .collect();

    // Parent -> child call-activity navigation (#1115): the child instances this
    // instance spawned via call activities, each tagged with the calling
    // call-activity cell. Children are found through the parent-key index
    // (`parent_process_instance_key == key`); the calling element id
    // is resolved from the child's `parent_element_instance_key` via a point
    // lookup that ignores element state, so a COMPLETED call activity still
    // resolves. Empty when this instance spawned no children.
    let store = server.store();
    let mut child_keys = store.child_process_instance_keys(key);
    child_keys.sort_unstable();
    let children: Vec<nano_server_storage::readstore::ProcessInstanceRow> = child_keys
        .into_iter()
        .filter_map(|k| store.process_instance(k))
        .collect();
    let called_instances = build_called_instances(&children, |eik| store.element_instance(eik));

    let element_instances = build_element_instances(
        store.element_instances_of_instance(key),
        &variables,
        MAX_ELEMENT_INSTANCES,
    );

    Ok(Some(InstanceDetailDto {
        instance: InstanceDto::from(&row),
        variables,
        jobs,
        incidents,
        active_elements,
        called_instances,
        element_instances: Some(element_instances),
    }))
}

#[cfg(test)]
mod element_instances_tests {
    use nano_server_storage::readstore::{ElementInstanceRow, ElementInstanceState};
    use nanobpmn_engine_core::Key;

    use super::*;

    fn run(key: Key, state: ElementInstanceState, scope_key: Key) -> ElementInstanceRow {
        ElementInstanceRow {
            element_instance_key: key,
            instance_key: 1,
            process_definition_id: "p".to_string(),
            process_definition_key: "7".to_string(),
            element_id: "Task".to_string(),
            element_name: None,
            element_type: "SERVICE_TASK".to_string(),
            state,
            start_date_ms: key,
            end_date_ms: None,
            scope_key,
            incident_key: None,
            has_incident: false,
            tenant_id: "<default>".to_string(),
        }
    }

    fn keys(dto: &ElementInstancesDto) -> Vec<&str> {
        dto.items.iter().map(|e| e.key.as_str()).collect()
    }

    #[test]
    fn lists_every_run_in_start_order_with_its_parent_scope() {
        use ElementInstanceState::{Active, Completed};
        let dto = build_element_instances(
            vec![
                run(12, Active, 10),
                run(11, Completed, 0),
                run(10, Active, 1),
            ],
            &[],
            10,
        );
        assert_eq!(keys(&dto), ["10", "11", "12"]);
        assert_eq!(dto.total, 3);
        // The process itself is not a parent element.
        assert_eq!(dto.items[0].parent_scope_key, None);
        assert_eq!(dto.items[1].parent_scope_key, None);
        assert_eq!(dto.items[1].state, "Completed");
        assert_eq!(dto.items[2].parent_scope_key.as_deref(), Some("10"));
    }

    #[test]
    fn a_bounded_list_keeps_variable_scopes_then_active_then_newest_and_the_total() {
        use ElementInstanceState::{Active, Completed};
        let local = |scope: &str| VariableDto {
            name: "x".to_string(),
            value: "1".to_string(),
            scope_key: scope.to_string(),
        };
        let rows = || {
            (10..20)
                .map(|k| run(k, if k == 12 { Active } else { Completed }, 0))
                .collect::<Vec<_>>()
        };
        let dto = build_element_instances(rows(), &[local("10"), local("1")], 3);
        assert_eq!(keys(&dto), ["10", "12", "19"]);
        assert_eq!(dto.total, 10);

        // Scopes that own variables are listed even past the bound.
        let vars: Vec<_> = ["10", "11", "13"].map(local).into();
        let dto = build_element_instances(rows(), &vars, 2);
        assert_eq!(keys(&dto), ["10", "11", "13"]);
        assert_eq!(dto.total, 10);
    }
}

#[cfg(test)]
mod called_instances_tests {
    use std::collections::HashMap;

    use nano_server_storage::readstore::{
        ElementInstanceRow, ElementInstanceState, ProcessInstanceRow,
    };
    use nanobpmn_engine_core::{Key, ProcessInstanceState};

    use super::*;

    fn child(key: Key, parent_pi: Key, parent_ei: Option<Key>) -> ProcessInstanceRow {
        ProcessInstanceRow {
            key,
            process_id: "child-proc".to_string(),
            process_definition_id: "child-proc".to_string(),
            process_definition_key: "9".to_string(),
            version: 3,
            state: ProcessInstanceState::Active,
            start_date_ms: 1_700_000_000_000,
            has_incident: false,
            tags: vec![],
            business_id: None,
            parent_process_instance_key: Some(parent_pi),
            parent_element_instance_key: parent_ei,
            suspended_date_ms: None,
            end_date_ms: None,
        }
    }

    /// A COMPLETED call-activity element instance — resolution must not depend on
    /// the cell still being active, so the tests deliberately build it Completed.
    fn call_activity_element(
        eik: Key,
        parent_instance: Key,
        id: &str,
        name: Option<&str>,
    ) -> ElementInstanceRow {
        ElementInstanceRow {
            element_instance_key: eik,
            instance_key: parent_instance,
            process_definition_id: "parent-proc".to_string(),
            process_definition_key: "7".to_string(),
            element_id: id.to_string(),
            element_name: name.map(str::to_string),
            element_type: "CALL_ACTIVITY".to_string(),
            state: ElementInstanceState::Completed,
            start_date_ms: 1_600_000_000_000,
            end_date_ms: Some(1_600_000_001_000),
            scope_key: 0,
            incident_key: None,
            has_incident: false,
            tenant_id: "<default>".to_string(),
        }
    }

    #[test]
    fn single_child_resolves_calling_element_even_when_completed() {
        // Parent instance 42; its (COMPLETED) call-activity element instance 500
        // spawned child instance 100.
        let children = vec![child(100, 42, Some(500))];
        let elems: HashMap<Key, (&str, Option<&str>)> =
            HashMap::from([(500u64, ("CallChild", Some("Call the child")))]);

        let out = build_called_instances(&children, |eik| {
            elems
                .get(&eik)
                .map(|(id, name)| call_activity_element(eik, 42, id, *name))
        });

        assert_eq!(out.len(), 1);
        assert_eq!(out[0].key, "100");
        assert_eq!(out[0].process_id, "child-proc");
        assert_eq!(out[0].state, "Active");
        assert!(!out[0].has_incident);
        assert_eq!(out[0].calling_element_id.as_deref(), Some("CallChild"));
        assert_eq!(
            out[0].calling_element_name.as_deref(),
            Some("Call the child")
        );

        // Wire shape carries snake_case fields (console `Instance` convention).
        let json = serde_json::to_value(&out[0]).unwrap();
        assert_eq!(json["key"], "100");
        assert_eq!(json["calling_element_id"], "CallChild");
        assert_eq!(json["calling_element_name"], "Call the child");
    }

    #[test]
    fn multi_instance_children_share_one_calling_element_id() {
        // A multi-instance call activity `Fanout`: each inner instance is its own
        // element-instance key (600/601/602) but all resolve to the same BPMN id.
        let children = vec![
            child(100, 42, Some(600)),
            child(101, 42, Some(601)),
            child(102, 42, Some(602)),
        ];
        let elems: HashMap<Key, (&str, Option<&str>)> = HashMap::from([
            (600u64, ("Fanout", None)),
            (601u64, ("Fanout", None)),
            (602u64, ("Fanout", None)),
        ]);

        let out = build_called_instances(&children, |eik| {
            elems
                .get(&eik)
                .map(|(id, name)| call_activity_element(eik, 42, id, *name))
        });

        assert_eq!(out.len(), 3);
        assert!(
            out.iter()
                .all(|c| c.calling_element_id.as_deref() == Some("Fanout"))
        );
        let mut keys: Vec<&str> = out.iter().map(|c| c.key.as_str()).collect();
        keys.sort_unstable();
        assert_eq!(keys, vec!["100", "101", "102"]);
    }

    #[test]
    fn no_children_yields_empty_called_instances() {
        let children: Vec<ProcessInstanceRow> = vec![];
        let out = build_called_instances(&children, |_eik| {
            panic!("resolver must not be called when there are no children")
        });
        assert!(out.is_empty());
    }

    #[test]
    fn unresolvable_calling_element_leaves_ids_null() {
        // The child exists but its calling element instance was evicted — the
        // entry is still returned, with a null calling element id/name.
        let children = vec![child(100, 42, Some(999))];
        let out = build_called_instances(&children, |_eik| None);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].key, "100");
        assert!(out[0].calling_element_id.is_none());
        assert!(out[0].calling_element_name.is_none());
    }
}

#[cfg(test)]
mod job_activation_overlay_tests {
    use std::collections::HashMap;

    use super::*;

    fn job(key: &str, state: &str) -> JobDto {
        JobDto {
            key: key.to_string(),
            element_id: "task".to_string(),
            job_type: "work".to_string(),
            state: state.to_string(),
            retries: 3,
            worker: None,
            deadline_ms: None,
            activated_at_ms: None,
            timeout_ms: None,
        }
    }

    fn activated(worker: &str, deadline_ms: u64) -> LiveJob {
        LiveJob {
            state: "Activated".to_string(),
            worker: Some(worker.to_string()),
            deadline_ms: Some(deadline_ms),
            activated_at_ms: Some(deadline_ms.saturating_sub(300_000)),
        }
    }

    #[test]
    fn upgrades_created_to_activated_with_worker_and_deadline() {
        let mut jobs = vec![job("10", "Created")];
        let mut live = HashMap::new();
        live.insert(10u64, activated("w1", 5_000));
        apply_job_activation_overlay(&mut jobs, &live);
        assert_eq!(jobs[0].state, "Activated");
        assert_eq!(jobs[0].worker.as_deref(), Some("w1"));
        assert_eq!(jobs[0].deadline_ms, Some(5_000));
    }

    #[test]
    fn surfaces_activation_time_and_live_lock_window() {
        let mut jobs = vec![job("10", "Created")];
        let mut live = HashMap::new();
        // Activated at t=1_000 with a 2h lock → deadline 7_201_000. The overlay
        // derives the lock window from the *live* deadline (deadline - activated_at),
        // so it always reflects the current lock, including UpdateJobTimeout moves.
        live.insert(
            10u64,
            LiveJob {
                state: "Activated".to_string(),
                worker: Some("fleet".to_string()),
                deadline_ms: Some(7_201_000),
                activated_at_ms: Some(1_000),
            },
        );
        apply_job_activation_overlay(&mut jobs, &live);
        assert_eq!(jobs[0].activated_at_ms, Some(1_000));
        assert_eq!(jobs[0].timeout_ms, Some(7_200_000));
    }

    #[test]
    fn timeout_reflects_an_update_job_timeout_deadline_move() {
        // A job activated at t=1_000 with a 2h lock (deadline 7_201_000) then
        // extended via UpdateJobTimeout, which moves the deadline out to
        // 10_801_000 (activated_at unchanged). The Explorer "Timeout" must grow
        // to the new lock window (10_800_000 = 3h), not stay frozen at 2h.
        let mut jobs = vec![job("10", "Created")];
        let mut live = HashMap::new();
        live.insert(
            10u64,
            LiveJob {
                state: "Activated".to_string(),
                worker: Some("fleet".to_string()),
                deadline_ms: Some(10_801_000),
                activated_at_ms: Some(1_000),
            },
        );
        apply_job_activation_overlay(&mut jobs, &live);
        assert_eq!(jobs[0].timeout_ms, Some(10_800_000));
    }

    #[test]
    fn leaves_created_untouched_when_engine_has_no_live_entry() {
        // Engine no longer holds the job (e.g. evicted) — keep the read-model row.
        let mut jobs = vec![job("10", "Created")];
        let live: HashMap<u64, LiveJob> = HashMap::new();
        apply_job_activation_overlay(&mut jobs, &live);
        assert_eq!(jobs[0].state, "Created");
        assert!(jobs[0].worker.is_none());
        assert!(jobs[0].deadline_ms.is_none());
    }

    #[test]
    fn leaves_created_when_engine_still_reports_created() {
        let mut jobs = vec![job("10", "Created")];
        let mut live = HashMap::new();
        live.insert(
            10u64,
            LiveJob {
                state: "Created".to_string(),
                worker: None,
                deadline_ms: None,
                activated_at_ms: None,
            },
        );
        apply_job_activation_overlay(&mut jobs, &live);
        assert_eq!(jobs[0].state, "Created");
    }

    #[test]
    fn enriches_an_already_activated_row_from_replicated_activation() {
        // Under fully-replicated activation the `JobActivated` event is exported,
        // so the read-model row is already `Activated` with a worker + deadline —
        // but the projection stores no `activated_at`, leaving `activated_at_ms`
        // and `timeout_ms` null. The overlay must fill those in from the live
        // engine (and recompute the lock window from the live deadline) without
        // regressing the row.
        let mut jobs = vec![job("10", "Activated")];
        jobs[0].worker = Some("fleet".to_string());
        jobs[0].deadline_ms = Some(7_201_000);
        let mut live = HashMap::new();
        live.insert(
            10u64,
            LiveJob {
                state: "Activated".to_string(),
                worker: Some("fleet".to_string()),
                deadline_ms: Some(7_201_000),
                activated_at_ms: Some(1_000),
            },
        );
        apply_job_activation_overlay(&mut jobs, &live);
        assert_eq!(jobs[0].state, "Activated");
        assert_eq!(jobs[0].activated_at_ms, Some(1_000));
        assert_eq!(jobs[0].timeout_ms, Some(7_200_000));
    }

    #[test]
    fn leaves_activated_untouched_when_engine_has_no_live_entry() {
        // Engine no longer holds the job (e.g. evicted just after a replicated
        // activation) — keep the read-model row exactly as projected.
        let mut jobs = vec![job("10", "Activated")];
        jobs[0].worker = Some("fleet".to_string());
        jobs[0].deadline_ms = Some(7_201_000);
        let live: HashMap<u64, LiveJob> = HashMap::new();
        apply_job_activation_overlay(&mut jobs, &live);
        assert_eq!(jobs[0].state, "Activated");
        assert_eq!(jobs[0].worker.as_deref(), Some("fleet"));
        assert_eq!(jobs[0].deadline_ms, Some(7_201_000));
        assert!(jobs[0].activated_at_ms.is_none());
        assert!(jobs[0].timeout_ms.is_none());
    }

    #[test]
    fn never_regresses_a_terminal_row() {
        // A completed read-model job must not be overwritten even if a stale live
        // entry says Activated (guards against any race with eviction ordering).
        let mut jobs = vec![job("10", "Completed")];
        let mut live = HashMap::new();
        live.insert(10u64, activated("w1", 5_000));
        apply_job_activation_overlay(&mut jobs, &live);
        assert_eq!(jobs[0].state, "Completed");
        assert!(jobs[0].worker.is_none());
    }

    #[test]
    fn overlays_only_the_matching_keys() {
        let mut jobs = vec![job("10", "Created"), job("11", "Created")];
        let mut live = HashMap::new();
        live.insert(11u64, activated("w2", 9_000));
        apply_job_activation_overlay(&mut jobs, &live);
        assert_eq!(jobs[0].state, "Created"); // key 10: no live entry
        assert_eq!(jobs[1].state, "Activated"); // key 11: upgraded
        assert_eq!(jobs[1].worker.as_deref(), Some("w2"));
    }
}

/// (most-recent first). Backed by the in-memory [`trace::TraceStore`] folded
/// off the engine event stream (process-optimization design doc §3, Tier A).
pub fn traces(server: &dyn ConsoleServer, limit: usize) -> Vec<trace::TraceSummaryDto> {
    let limit = limit.clamp(1, 1000);
    server.trace_store().list(limit)
}

/// `GET /console/api/traces/{key}` — the full per-element trace for one
/// instance. `None` when the key is malformed or no longer retained in the ring.
pub fn trace_detail(server: &dyn ConsoleServer, key: &str) -> Option<trace::InstanceTraceDto> {
    let key = key.parse::<u64>().ok()?;
    server.trace_store().get(key)
}

/// `GET /console/api/traces/{key}/otel` — the instance trace rendered as an
/// OTLP/JSON trace document (root process span + per-element + per-job spans),
/// ingestible by an OpenTelemetry collector.
pub fn trace_otel(server: &dyn ConsoleServer, key: &str) -> Option<serde_json::Value> {
    let key = key.parse::<u64>().ok()?;
    server.trace_store().otel(key)
}

/// `GET /console/api/traces/config` — the capture configuration and in-memory
/// ring state of this node's [`trace::TraceStore`].
pub fn trace_config(server: &dyn ConsoleServer) -> trace::TraceConfigDto {
    server.trace_store().config()
}

/// `PUT /console/api/traces/config` — toggle variable / stimulus capture at
/// runtime. Node-local and non-persistent (resets to the `NANOBPMN_TRACE_*`
/// env defaults on restart). Returns the resulting configuration.
pub fn set_trace_config(
    server: &dyn ConsoleServer,
    variables: Option<bool>,
    stimuli: Option<bool>,
) -> trace::TraceConfigDto {
    server.trace_store().set_capture(variables, stimuli)
}

/// `GET /console/api/stream` — Server-Sent Events feed for live updates.
///
/// Emits an `instances` event whenever the read model's exported position
/// advances (i.e. the projection consumed new events). The position is a cheap
/// change signal: the client reacts by refetching the list/detail it cares
/// about, so the server stays stateless about *what* changed. An initial event
/// fires immediately so the client syncs on connect; keep-alive comments keep
/// intermediaries from dropping an idle connection.
async fn stream(
    State(server): State<ConsoleServerRef>,
    session: Option<axum::Extension<nano_server_net::security::session::SessionHandle>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let store = server.change_signal().clone();
    // `usize::MAX` as the seed guarantees the first poll differs, emitting an
    // immediate snapshot on connect.
    let s = unfold((store, usize::MAX), |(store, last)| async move {
        loop {
            let position = store.exported_position();
            if position != last {
                let active = store.active_instance_count();
                let data = format!(r#"{{"position":{position},"active":{active}}}"#);
                let event = Event::default().event("instances").data(data);
                return Some((Ok(event), (store, position)));
            }
            tokio::time::sleep(Duration::from_millis(750)).await;
        }
    });
    Sse::new(session_bound(s, session)).keep_alive(KeepAlive::default())
}

/// Ends `s` once the console session that opened it is logged out or expires
/// (#2706), so a session-authenticated SSE stream cannot outlive its session.
/// Streams admitted by another credential (no session) are unaffected. Every
/// long-lived console SSE response is wrapped in this.
fn session_bound<S: Stream>(
    s: S,
    session: Option<axum::Extension<nano_server_net::security::session::SessionHandle>>,
) -> impl Stream<Item = S::Item> {
    s.take_until(Box::pin(nano_server_net::security::session::ended(
        session.map(|axum::Extension(h)| h),
    )))
}

// ---------------------------------------------------------------------------
// Modeler API — workspace-backed BPMN model library
// ---------------------------------------------------------------------------
//
// Models live on disk in the console workspace (see `workspace`), which is the
// authoring source of truth and is separate from the engine data dir. The engine
// holds *deployed* definitions (with their verbatim XML); the console reconciles
// the two. Deploy/pull/duplicate are intentionally **not** endpoints here: the
// frontend deploys via the standard `POST /v2/deployments`, pulls a deployed
// model via `GET /v2/process-definitions/{key}/xml`, and duplicates client-side
// (clone + rename the process id in bpmn-js, then save as a new model). This API
// is therefore pure workspace file CRUD plus a computed deploy status.

/// `not_deployed` (no deployed definition for the model's primary process id),
/// `in_sync` (deployed XML is byte-for-byte the file), `modified` (a definition
/// is deployed but differs), or `unparsable` (the file is not valid BPMN).
///
/// A failed definition read is an error (500), never `not_deployed`: the
/// status must not assert that no deployment exists when it could not look.
fn deploy_status_of(store: &ReadModel, xml: &str) -> Result<ModelStatus, (StatusCode, String)> {
    let process_ids: Vec<String> = match parse_bpmn(xml) {
        Ok(defs) => defs.iter().map(|d| d.id.clone()).collect(),
        Err(_) => {
            return Ok(ModelStatus {
                process_ids: Vec::new(),
                deploy_status: "unparsable".into(),
                deployed_version: None,
                deployed_key: None,
            });
        }
    };
    // Status is reported against the file's primary (first) process id; a
    // multi-process resource is rare in the modeler.
    let primary = process_ids.first().cloned();
    let deployed = match primary.as_ref() {
        None => None,
        Some(id) => store
            .process_definitions_by_process_ids(std::slice::from_ref(id))
            .map_err(|e| {
                tracing::warn!(error = %e, "deploy status: definition read failed");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("could not read deployed definitions: {e}"),
                )
            })?
            .into_iter()
            // Deploy status compares against the current (latest) version, so
            // ignore superseded versions now that every version is surfaced.
            .find(|d| d.is_latest),
    };
    let (deploy_status, deployed_version, deployed_key) = match deployed {
        None => ("not_deployed", None, None),
        Some(row) => {
            let deployed_xml = store.process_definition_xml(row.key).unwrap_or_default();
            let status = if deployed_xml == xml {
                "in_sync"
            } else {
                "modified"
            };
            (status, Some(row.version), Some(row.key.to_string()))
        }
    };
    Ok(ModelStatus {
        process_ids,
        deploy_status: deploy_status.into(),
        deployed_version,
        deployed_key,
    })
}

#[cfg(test)]
mod deploy_status_tests {
    use super::*;

    fn model(id: &str, name: &str) -> String {
        format!(
            r#"<definitions xmlns="http://www.omg.org/spec/BPMN/20100524/MODEL"><process id="{id}" name="{name}" isExecutable="true"><startEvent id="s"/><endEvent id="e"/><sequenceFlow id="f" sourceRef="s" targetRef="e"/></process></definitions>"#
        )
    }

    /// The status compares the file with the LATEST version of its own
    /// process id only (#4311: read by id, not from every definition).
    #[test]
    fn compares_with_the_latest_version_of_its_own_process() {
        let store = ReadModel::in_memory_partitions(&[1]);
        for (key, id, version) in [(1, "a", 1), (2, "a", 2), (3, "b", 7)] {
            let xml = model(id, &format!("v{version}"));
            store.shards()[0]
                .1
                .with_read_conn(|c| {
                    c.execute_batch(&format!(
                        "INSERT INTO process_definitions (key, process_id, version, xml) \
                         VALUES ({key}, '{id}', {version}, '{xml}')"
                    ))?;
                    Ok(())
                })
                .unwrap();
        }
        let status = |id: &str, name: &str| {
            let s = deploy_status_of(&store, &model(id, name)).unwrap();
            (s.deploy_status, s.deployed_version, s.deployed_key)
        };
        let row = |s: &str, v, k: &str| (s.to_string(), Some(v), Some(k.to_string()));
        assert_eq!(status("a", "v2"), row("in_sync", 2, "2"));
        assert_eq!(status("a", "v1"), row("modified", 2, "2"));
        assert_eq!(status("b", "v7"), row("in_sync", 7, "3"));
        assert_eq!(status("c", "v1"), ("not_deployed".into(), None, None));
    }

    /// A failed definition read is a 500, never `not_deployed` (#4388).
    #[test]
    fn a_failed_definition_read_is_an_error_not_not_deployed() {
        let store = ReadModel::in_memory_partitions(&[1]);
        store.shards()[0]
            .1
            .with_read_conn(|c| {
                c.execute_batch("DROP TABLE process_definitions")?;
                Ok(())
            })
            .unwrap();
        let err = deploy_status_of(&store, &model("a", "v1"))
            .err()
            .expect("a failed read must not report a status");
        assert_eq!(err.0, StatusCode::INTERNAL_SERVER_ERROR);
    }
}

struct ModelStatus {
    process_ids: Vec<String>,
    deploy_status: String,
    deployed_version: Option<i32>,
    deployed_key: Option<String>,
}

#[derive(Serialize)]
struct ModelSummaryDto {
    name: String,
    process_ids: Vec<String>,
    deploy_status: String,
    deployed_version: Option<i32>,
    deployed_key: Option<String>,
    updated_at_ms: u64,
    size: u64,
}

#[derive(Serialize)]
struct ModelDto {
    name: String,
    xml: String,
    process_ids: Vec<String>,
    deploy_status: String,
    deployed_version: Option<i32>,
    deployed_key: Option<String>,
}

/// `GET /console/api/models` — the model library, with each model's deploy
/// status relative to the engine. Sorted by name.
pub fn models(server: &dyn ConsoleServer) -> ApiResult {
    let names = workspace::list_model_names().map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("could not read workspace: {e}"),
        )
    })?;
    let mut out = Vec::with_capacity(names.len());
    for name in names {
        let Some(path) = workspace::model_path(&name) else {
            continue;
        };
        let xml = std::fs::read_to_string(&path).unwrap_or_default();
        let (updated_at_ms, size) = workspace::file_meta(&path);
        let status = deploy_status_of(server.store(), &xml)?;
        out.push(ModelSummaryDto {
            name,
            process_ids: status.process_ids,
            deploy_status: status.deploy_status,
            deployed_version: status.deployed_version,
            deployed_key: status.deployed_key,
            updated_at_ms,
            size,
        });
    }
    json_response(out)
}

/// `GET /console/api/models/{name}` — one model's XML and deploy status.
pub fn model_get(server: &dyn ConsoleServer, name: &str) -> ApiResult {
    let Some(path) = workspace::model_path(name) else {
        return Err((StatusCode::BAD_REQUEST, "invalid model name".to_string()));
    };
    let xml = std::fs::read_to_string(&path)
        .map_err(|_| (StatusCode::NOT_FOUND, "no such model".to_string()))?;
    let status = deploy_status_of(server.store(), &xml)?;
    json_response(ModelDto {
        name: name.to_string(),
        xml,
        process_ids: status.process_ids,
        deploy_status: status.deploy_status,
        deployed_version: status.deployed_version,
        deployed_key: status.deployed_key,
    })
}

/// `PUT /console/api/models/{name}` — overwrite (save) a model's XML. The body
/// is the raw BPMN XML. The model must already exist (use POST to create).
pub fn model_save(server: &dyn ConsoleServer, name: &str, xml: String) -> ApiResult {
    let Some(path) = workspace::model_path(name) else {
        return Err((StatusCode::BAD_REQUEST, "invalid model name".to_string()));
    };
    if !path.exists() {
        return Err((
            StatusCode::NOT_FOUND,
            "no such model — create it first".to_string(),
        ));
    }
    if let Err(e) = std::fs::write(&path, &xml) {
        return Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("could not save model: {e}"),
        ));
    }
    let status = deploy_status_of(server.store(), &xml)?;
    json_response(ModelDto {
        name: name.to_string(),
        xml,
        process_ids: status.process_ids,
        deploy_status: status.deploy_status,
        deployed_version: status.deployed_version,
        deployed_key: status.deployed_key,
    })
}

/// `POST /console/api/models` — create a new model. 409 if a model with the
/// same name already exists.
pub fn model_create(server: &dyn ConsoleServer, name: String, xml: String) -> ApiResult {
    let Some(path) = workspace::model_path(&name) else {
        return Err((StatusCode::BAD_REQUEST, "invalid model name".to_string()));
    };
    if let Err(e) = workspace::ensure_models_dir() {
        return Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("could not create workspace: {e}"),
        ));
    }
    if path.exists() {
        return Err((
            StatusCode::CONFLICT,
            "a model with that name already exists".to_string(),
        ));
    }
    if let Err(e) = std::fs::write(&path, &xml) {
        return Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("could not create model: {e}"),
        ));
    }
    let status = deploy_status_of(server.store(), &xml)?;
    json_response(ModelDto {
        name,
        xml,
        process_ids: status.process_ids,
        deploy_status: status.deploy_status,
        deployed_version: status.deployed_version,
        deployed_key: status.deployed_key,
    })
}

/// `DELETE /console/api/models/{name}` — remove a model from the workspace.
/// This never touches the engine; an already-deployed definition stays deployed.
pub fn model_delete(name: &str) -> ApiResult {
    let Some(path) = workspace::model_path(name) else {
        return Err((StatusCode::BAD_REQUEST, "invalid model name".to_string()));
    };
    match std::fs::remove_file(&path) {
        Ok(()) => Ok(serde_json::Value::Null),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            Err((StatusCode::NOT_FOUND, "no such model".to_string()))
        }
        Err(e) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("could not delete model: {e}"),
        )),
    }
}

// ---------------------------------------------------------------------------
// Workers API — workspace-backed worker code + a Node subprocess supervisor
// ---------------------------------------------------------------------------
//
// A worker is a directory of source files under `workers/<name>/` (an entry
// `worker.ts` plus optional helpers and a `node.json`). The supervisor (see
// `workers`) runs each enabled worker as a Node subprocess that speaks
// the Falcon protocol. This API is workspace file CRUD plus start/stop and a live
// log/metrics view; it never touches the engine data dir.

/// Default `worker.ts` scaffold for a new worker. Imports the embedded SDK via
/// the import map in `node.json` and echoes the job's input back as output.
fn worker_scaffold_ts(job_type: &str) -> String {
    format!(
        r#"import {{ defineWorker }} from "@nanobpm/worker";

// A worker handles jobs of one BPMN job type. Return output variables to
// complete the job, or call job.fail(...) / job.error(code, msg). Throwing
// fails the job. You can `import` npm packages with `npm:` specifiers.
defineWorker({{
  type: "{job_type}",
  maxParallelJobs: 10,
  async handle(job) {{
    console.log(`handling job ${{job.jobKey}} for instance ${{job.processInstanceKey}}`);
    // ...do your work here, using job.variables...
    return {{ handledBy: "{job_type}" }};
  }},
}});
"#
    )
}

/// `node.json` mapping the `@nanobpm/worker` specifier to the embedded SDK and
/// the `@lib/` alias to the shared workspace library, so a worker can both
/// `import { defineWorker } from "@nanobpm/worker"` and reuse shared logic with
/// `import { fmt } from "@lib/money.ts"`.
///
/// The target is `<gen>/worker-sdk.ts` — the file the standalone supervisor
/// materialises (`workers::ensure_sdk_written`). A standalone worker directory is
/// `<workspace>/workers/<name>/`, so the relative specifier climbs to the
/// workspace root and back down. **Do not** point this at `workers.ts`: that
/// typed re-export exists only inside a RAD project (magic `{GEN}` dir next to
/// the worker), so a standalone worker would fail module resolution before it
/// ever connects. `worker-sdk.ts` is self-contained (no imports of its own), so
/// it is a complete replacement for `workers.ts`'s `export *`.
const WORKER_NODE_JSON: &str = r#"{
  "imports": {
    "@nanobpm/worker": "../../nano-generated/worker-sdk.ts",
    "@lib/": "../../lib/"
  }
}
"#;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerSummaryDto {
    name: String,
    files: Vec<String>,
    updated_at_ms: u64,
    runtime: workers::WorkerRuntimeDto,
}

#[derive(Deserialize)]
struct FilePathQuery {
    path: String,
}

/// Query for the loopback-only filesystem browser (`fs_browse`). `path` is an
/// optional absolute host path; when absent the browser opens on the home dir.
#[derive(Deserialize)]
struct BrowseQuery {
    path: Option<String>,
}

pub async fn worker_summary(name: &str) -> Option<WorkerSummaryDto> {
    let dir = workspace::worker_dir(name)?;
    if !dir.is_dir() {
        return None;
    }
    let files = workspace::list_worker_files(name).unwrap_or_default();
    let (updated_at_ms, _) = workspace::file_meta(&dir);
    let runtime = workers::supervisor().runtime(name).await;
    Some(WorkerSummaryDto {
        name: name.to_string(),
        files,
        updated_at_ms,
        runtime,
    })
}

/// `GET /console/api/workers` — list workers with files and runtime status.
pub async fn workers_list() -> ApiResult {
    let names = workspace::list_worker_names().map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("could not read workspace: {e}"),
        )
    })?;
    let mut out = Vec::with_capacity(names.len());
    for name in names {
        if let Some(s) = worker_summary(&name).await {
            out.push(s);
        }
    }
    Ok(serde_json::json!({
        "workers": out,
        "nodeAvailable": workers::supervisor().node_available(),
    }))
}

/// `POST /console/api/workers` — scaffold a new worker directory.
pub async fn worker_create(name: String, job_type: Option<String>) -> ApiResult {
    let Some(dir) = workspace::worker_dir(&name) else {
        return Err((StatusCode::BAD_REQUEST, "invalid worker name".to_string()));
    };
    if dir.exists() {
        return Err((
            StatusCode::CONFLICT,
            "a worker with that name already exists".to_string(),
        ));
    }
    if let Err(e) = std::fs::create_dir_all(&dir) {
        return Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("could not create worker: {e}"),
        ));
    }
    let job_type = job_type.unwrap_or_else(|| name.clone());
    if let Err(e) = std::fs::write(dir.join("worker.ts"), worker_scaffold_ts(&job_type)) {
        return Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("could not write worker.ts: {e}"),
        ));
    }
    let _ = std::fs::write(dir.join("node.json"), WORKER_NODE_JSON);
    match worker_summary(&name).await {
        Some(s) => json_response(s),
        None => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            "could not read worker".to_string(),
        )),
    }
}

/// `GET /console/api/worker-sdk` — the embedded worker SDK TypeScript source.
pub fn worker_sdk_source() -> String {
    worker_export::worker_sdk_source().to_string()
}

/// `GET /console/api/urban-types` — the vendored `@nanobpm/urban` type surface,
/// served so the Studio editor's Monaco TS service resolves an Urban app's
/// `@nanobpm/urban` imports with full IntelliSense (offline; see
/// `scripts/vendor-urban-types.md`).
async fn urban_types() -> Response {
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; charset=utf-8".to_string(),
        )],
        worker_export::urban_types_source(),
    )
        .into_response()
}

/// Body for `POST /console/api/export-workers-app`.
#[derive(Deserialize)]
struct ExportWorkersBody {
    /// The worker names to bundle into the standalone application.
    #[serde(default)]
    workers: Vec<String>,
}

/// `POST /console/api/export-workers-app` — bundle the selected workers into a
/// standalone, runnable Node application, returned as a downloadable `.zip`
/// (see [`worker_export`]).
async fn workers_export(Json(body): Json<ExportWorkersBody>) -> Response {
    match worker_export::build_app(&body.workers) {
        Ok(zip) => (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "application/zip".to_string()),
                (
                    header::CONTENT_DISPOSITION,
                    format!("attachment; filename=\"{}\"", worker_export::zip_filename()),
                ),
            ],
            zip,
        )
            .into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, e).into_response(),
    }
}

/// `GET /console/api/workers/{name}` — one worker's files and runtime status.
pub async fn worker_get(name: &str) -> ApiResult {
    match worker_summary(name).await {
        Some(s) => json_response(s),
        None => Err((StatusCode::NOT_FOUND, "no such worker".to_string())),
    }
}

/// `DELETE /console/api/workers/{name}` — remove a worker (must be stopped).
pub async fn worker_delete(name: &str) -> ApiResult {
    let Some(dir) = workspace::worker_dir(name) else {
        return Err((StatusCode::BAD_REQUEST, "invalid worker name".to_string()));
    };
    if workers::supervisor().is_active(name).await {
        return Err((
            StatusCode::CONFLICT,
            "stop the worker before deleting it".to_string(),
        ));
    }
    match std::fs::remove_dir_all(&dir) {
        Ok(()) => Ok(serde_json::Value::Null),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            Err((StatusCode::NOT_FOUND, "no such worker".to_string()))
        }
        Err(e) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("could not delete worker: {e}"),
        )),
    }
}

/// `GET /console/api/workers/{name}/file?path=worker.ts` — read a worker file.
pub fn worker_file_get(name: &str, rel: &str) -> Result<String, (StatusCode, String)> {
    let Some(path) = workspace::worker_file_path(name, rel) else {
        return Err((StatusCode::BAD_REQUEST, "invalid path".to_string()));
    };
    std::fs::read_to_string(&path).map_err(|_| (StatusCode::NOT_FOUND, "no such file".to_string()))
}

/// `PUT /console/api/workers/{name}/file?path=worker.ts` — save (create or
/// overwrite) a worker file. Body is the raw file content.
pub fn worker_file_save(name: &str, rel: &str, body: &str) -> ApiResult {
    let Some(dir) = workspace::worker_dir(name) else {
        return Err((StatusCode::BAD_REQUEST, "invalid worker name".to_string()));
    };
    if !dir.is_dir() {
        return Err((StatusCode::NOT_FOUND, "no such worker".to_string()));
    }
    let Some(path) = workspace::worker_file_path(name, rel) else {
        return Err((StatusCode::BAD_REQUEST, "invalid path".to_string()));
    };
    match std::fs::write(&path, body) {
        Ok(()) => Ok(serde_json::Value::Null),
        Err(e) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("could not save file: {e}"),
        )),
    }
}

/// `POST /console/api/workers/{name}/file` — create a new empty worker file.
pub fn worker_file_create(name: &str, rel: &str) -> ApiResult {
    let Some(dir) = workspace::worker_dir(name) else {
        return Err((StatusCode::BAD_REQUEST, "invalid worker name".to_string()));
    };
    if !dir.is_dir() {
        return Err((StatusCode::NOT_FOUND, "no such worker".to_string()));
    }
    let Some(path) = workspace::worker_file_path(name, rel) else {
        return Err((StatusCode::BAD_REQUEST, "invalid path".to_string()));
    };
    if path.exists() {
        return Err((
            StatusCode::CONFLICT,
            "a file with that name already exists".to_string(),
        ));
    }
    match std::fs::write(&path, "") {
        Ok(()) => Ok(serde_json::Value::Null),
        Err(e) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("could not create file: {e}"),
        )),
    }
}

/// `DELETE /console/api/workers/{name}/file?path=...` — remove a worker file.
pub fn worker_file_delete(name: &str, rel: &str) -> ApiResult {
    let Some(path) = workspace::worker_file_path(name, rel) else {
        return Err((StatusCode::BAD_REQUEST, "invalid path".to_string()));
    };
    match std::fs::remove_file(&path) {
        Ok(()) => Ok(serde_json::Value::Null),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            Err((StatusCode::NOT_FOUND, "no such file".to_string()))
        }
        Err(e) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("could not delete file: {e}"),
        )),
    }
}

/// `POST /console/api/workers/{name}/start` — start the worker subprocess.
pub async fn worker_start(name: &str) -> ApiResult {
    let sup = workers::supervisor();
    match sup.start(name).await {
        Ok(()) => json_response(sup.runtime(name).await),
        Err(e) => Err((StatusCode::BAD_REQUEST, e)),
    }
}

// ---------------------------------------------------------------------------
// Shared library API — reusable TS/JS files under `<workspace>/lib/`, importable
// from every worker via the `@lib/` import-map alias. Mirrors the worker file
// CRUD; the library has no runtime of its own (it is only ever imported).
// ---------------------------------------------------------------------------

/// `GET /console/api/lib` — list the shared library files.
pub fn lib_list() -> ApiResult {
    match workspace::list_lib_files() {
        Ok(files) => Ok(serde_json::json!({ "files": files })),
        Err(e) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("could not read library: {e}"),
        )),
    }
}

/// `GET /console/api/lib/file?path=money.ts` — read a shared library file.
pub fn lib_file_get(rel: &str) -> Result<String, (StatusCode, String)> {
    let Some(path) = workspace::lib_file_path(rel) else {
        return Err((StatusCode::BAD_REQUEST, "invalid path".to_string()));
    };
    std::fs::read_to_string(&path).map_err(|_| (StatusCode::NOT_FOUND, "no such file".to_string()))
}

/// `PUT /console/api/lib/file?path=money.ts` — save (create or overwrite) a
/// shared library file. Body is the raw file content.
pub fn lib_file_save(rel: &str, body: &str) -> ApiResult {
    let Ok(_) = workspace::ensure_lib_dir() else {
        return Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            "could not create library dir".to_string(),
        ));
    };
    let Some(path) = workspace::lib_file_path(rel) else {
        return Err((StatusCode::BAD_REQUEST, "invalid path".to_string()));
    };
    match std::fs::write(&path, body) {
        Ok(()) => Ok(serde_json::Value::Null),
        Err(e) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("could not save file: {e}"),
        )),
    }
}

/// `POST /console/api/lib/file` — create a new empty shared library file.
pub fn lib_file_create(rel: &str) -> ApiResult {
    let Ok(_) = workspace::ensure_lib_dir() else {
        return Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            "could not create library dir".to_string(),
        ));
    };
    let Some(path) = workspace::lib_file_path(rel) else {
        return Err((StatusCode::BAD_REQUEST, "invalid path".to_string()));
    };
    if path.exists() {
        return Err((
            StatusCode::CONFLICT,
            "a file with that name already exists".to_string(),
        ));
    }
    match std::fs::write(&path, "") {
        Ok(()) => Ok(serde_json::Value::Null),
        Err(e) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("could not create file: {e}"),
        )),
    }
}

/// `DELETE /console/api/lib/file?path=...` — remove a shared library file.
pub fn lib_file_delete(rel: &str) -> ApiResult {
    let Some(path) = workspace::lib_file_path(rel) else {
        return Err((StatusCode::BAD_REQUEST, "invalid path".to_string()));
    };
    match std::fs::remove_file(&path) {
        Ok(()) => Ok(serde_json::Value::Null),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            Err((StatusCode::NOT_FOUND, "no such file".to_string()))
        }
        Err(e) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("could not delete file: {e}"),
        )),
    }
}

/// `POST /console/api/workers/{name}/stop` — stop the worker subprocess.
pub async fn worker_stop(name: &str) -> ApiResult {
    let sup = workers::supervisor();
    match sup.stop(name).await {
        Ok(()) => json_response(sup.runtime(name).await),
        Err(e) => Err((StatusCode::BAD_REQUEST, e)),
    }
}

/// Live state for the worker-log SSE stream: replay the history buffer, then
/// stream live lines from the broadcast receiver.
enum LogStreamState {
    History(
        std::vec::IntoIter<workers::LogLine>,
        broadcast::Receiver<workers::LogLine>,
    ),
    Live(broadcast::Receiver<workers::LogLine>),
}

/// `GET /console/api/workers/{name}/logs` — SSE stream of a worker's logs.
/// Replays the recent buffer on connect, then streams live lines.
async fn worker_logs(
    Path(name): Path<String>,
    session: Option<axum::Extension<nano_server_net::security::session::SessionHandle>>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, log_tail::TooManyLogTails> {
    let permit = log_tail::admit()?;
    let sup = workers::supervisor();
    let history = sup.log_history(&name).await;
    let rx = sup.subscribe(&name).await;

    let stream = unfold(
        LogStreamState::History(history.into_iter(), rx),
        |st| async move {
            match st {
                LogStreamState::History(mut it, rx) => match it.next() {
                    Some(line) => Some((Ok(log_event(&line)), LogStreamState::History(it, rx))),
                    None => recv_live(rx).await,
                },
                LogStreamState::Live(rx) => recv_live(rx).await,
            }
        },
    );
    let stream = log_tail::bound(stream, permit, log_tail::MAX_LIFETIME);
    Ok(Sse::new(session_bound(stream, session)).keep_alive(KeepAlive::default()))
}

fn log_event(line: &workers::LogLine) -> Event {
    let data = serde_json::to_string(line).unwrap_or_else(|_| "{}".to_string());
    Event::default().event("log").data(data)
}

/// Pulls the next live log line, skipping lag and ending the stream on close.
async fn recv_live(
    mut rx: broadcast::Receiver<workers::LogLine>,
) -> Option<(Result<Event, Infallible>, LogStreamState)> {
    loop {
        match rx.recv().await {
            Ok(line) => return Some((Ok(log_event(&line)), LogStreamState::Live(rx))),
            Err(broadcast::error::RecvError::Lagged(_)) => continue,
            Err(broadcast::error::RecvError::Closed) => return None,
        }
    }
}

// ---------------------------------------------------------------------------
// Projects API — the RAD environment. A project is a self-contained directory
// (resources/, workers/, lib/, main.ts, node.json, nanobpm.project.json) that
// is itself a runnable Node app. See `projects`.
// ---------------------------------------------------------------------------

/// Public wrapper over [`urban::urban_available`] for the server crate's
/// hand-written-to-generated response adapter (`console_api.rs`), which must
/// supply the required `urbanAvailable` field on its error fallback.
pub fn urban_available() -> bool {
    urban::urban_available()
}

/// `GET /console/api/projects` — list projects (tiles) with resource counts and
/// live run status.
pub async fn projects_list() -> ApiResult {
    let mut list = projects::list_projects().map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("could not read projects: {e}"),
        )
    })?;
    let sup = projects::supervisor();
    let mut out = Vec::with_capacity(list.len());
    for mut p in list.drain(..) {
        p.running = sup.is_running(&p.name).await;
        // Only running apps appear in the left-rail running-apps surface, so
        // resolve the app-view descriptor lazily for those (avoids a manifest +
        // config read per stopped project on every listing).
        if p.running {
            p.app_ui = Some(sup.app_ui(&p.name).await);
        }
        out.push(p);
    }
    Ok(serde_json::json!({
        "projects": out,
        "nodeAvailable": sup.node_available(),
        "urbanAvailable": urban::urban_available(),
        "platforms": projects::PLATFORMS,
        "templates": projects::project_templates(),
        "extensions": extensions_overview(),
    }))
}

/// Extensions + which lang/app packs are usable on this machine.
pub fn extensions_overview() -> serde_json::Value {
    let exts = extensions::all_extensions();
    let trust = extensions::load_trust();
    let list: Vec<_> = exts.iter().map(extension_json).collect();
    serde_json::json!({ "extensions": list, "yolo": trust.yolo })
}

/// Enrich a pack manifest into the spec's `Extension` response shape. The
/// generated model requires the computed `toolchainAvailable` and `trusted`
/// fields on top of the raw manifest, so both the overview list and the
/// install response must build entries through here — returning a bare
/// manifest makes the generated round-trip panic on the missing fields.
/// `toolchain_available` shells out (`<bin> --version`), so call this off the
/// async runtime (it already runs inside sync/`spawn_blocking` contexts).
fn extension_json(e: &extensions::ExtManifest) -> serde_json::Value {
    let trusted = extensions::is_trusted(&e.id);
    serde_json::json!({
        "id": e.id, "kind": e.kind, "displayName": e.display_name, "builtin": e.builtin,
        "icon": e.icon,
        "fileTypes": e.file_types, "templates": e.templates,
        "themes": e.themes,
        "intellisense": e.intellisense,
        "components": extensions::pack_component_templates(&e.id),
        "toolchainAvailable": extensions::toolchain_available(e),
        // Resolve trust once and reuse it for both the reported flag and the tour
        // filtering, so the two cannot disagree and the trust store is read once.
        "trusted": trusted,
        // Handoff steps are stripped for untrusted packs before they are ever
        // sent — see extensions::visible_tours.
        "tours": extensions::visible_tours(e, trusted),
    })
}

/// `POST /console/api/projects` — scaffold a new project.
pub fn project_create(
    name: &str,
    description: &str,
    template: &str,
    options: &std::collections::HashMap<String, String>,
) -> ApiResult {
    match projects::create_project_with_options(name, description, template, options) {
        Ok(cfg) => json_response(projects::redacted_config(&cfg)),
        Err(e) if e.contains("already exists") => Err((StatusCode::CONFLICT, e)),
        Err(e) if e.contains("invalid") => Err((StatusCode::BAD_REQUEST, e)),
        Err(e) => Err((StatusCode::INTERNAL_SERVER_ERROR, e)),
    }
}

/// `GET /console/api/extensions` — installed + built-in packs and trust state.
pub fn extensions_list() -> serde_json::Value {
    extensions_overview()
}

/// `GET /console/api/config/server` — SLA mode + read-only env-parameter registry.
pub fn config_server(server: &dyn ConsoleServer) -> serde_json::Value {
    config::server_config_json(server.sla_mode())
}

/// `PUT /console/api/config/server/sla` — switch the SLA mode at runtime. Body
/// `{"mode":"latency"|"admission"}`. An unrecognised mode is rejected (400)
/// rather than silently fail-safing, so an operator gets clear feedback; the
/// updated config is returned on success.
pub async fn config_server_sla(server: &dyn ConsoleServer, mode: &str) -> ApiResult {
    let mode = match mode.trim().to_ascii_lowercase().as_str() {
        "latency" => SlaMode::Latency,
        "admission" => SlaMode::Admission,
        other => {
            return Err((
                StatusCode::BAD_REQUEST,
                format!("unknown SLA mode {other:?}; expected \"latency\" or \"admission\""),
            ));
        }
    };
    server.switch_sla_mode(mode).await;
    Ok(config::server_config_json(server.sla_mode()))
}

/// `GET /console/api/config/ide` — toolchain dependencies + language-pack config.
/// Probing toolchains shells out (`<bin> --version`), so run it off the async
/// runtime's worker threads.
pub async fn config_ide() -> ApiResult {
    match tokio::task::spawn_blocking(config::ide_config_json).await {
        Ok(v) => Ok(v),
        Err(e) => Err((StatusCode::INTERNAL_SERVER_ERROR, e.to_string())),
    }
}

/// `GET /console/api/extensions/marketplace` — packs on npm tagged `nano-ide-ext`,
/// categorised by language/app/example, with installed status. `force` is the
/// "check now" bypass that skips the cache TTL (still single-flight).
pub async fn extensions_marketplace(force: bool) -> ApiResult {
    match tokio::task::spawn_blocking(move || extensions::marketplace_refresh(force)).await {
        Ok(Ok(list)) => Ok(serde_json::json!({ "entries": list })),
        Ok(Err(e)) => Err((StatusCode::BAD_GATEWAY, e)),
        Err(e) => Err((StatusCode::INTERNAL_SERVER_ERROR, e.to_string())),
    }
}

/// `GET /console/api/extensions/readme?pkg=<name>` — a pack's README (markdown).
/// Reads an installed pack's bundled README, else fetches it from npm. Returns
/// 404 when no README can be found. `npm view` shells out, so run it off the
/// async runtime's worker threads.
pub async fn extensions_readme(pkg: String) -> ApiResult {
    let name = pkg.clone();
    match tokio::task::spawn_blocking(move || extensions::pack_readme(&name)).await {
        Ok(Some(r)) => Ok(serde_json::json!({
            "pkg": pkg,
            "readme": r.readme,
            "installed": r.installed,
        })),
        Ok(None) => Err((StatusCode::NOT_FOUND, "no README for that pack".to_string())),
        Err(e) => Err((StatusCode::INTERNAL_SERVER_ERROR, e.to_string())),
    }
}

/// `GET /console/api/extensions/changelog?pkg=<name>&from=<installed>&to=<latest>`
/// — a pack's changelog (markdown). Reads an installed pack's bundled
/// `CHANGELOG.md`, else downloads the published registry tarball and reads it.
/// When `from` (the installed version) is supplied and the headings parse, the
/// result is scoped to the delta between `from` and the latest — i.e. what
/// changed since the running version. Returns 404 when no changelog can be
/// found. Shells out (`npm pack`), so run it off the async worker threads.
pub async fn extensions_changelog(
    pkg: String,
    from: Option<String>,
    to: Option<String>,
) -> ApiResult {
    let name = pkg.clone();
    match tokio::task::spawn_blocking(move || {
        extensions::pack_changelog(&name, from.as_deref(), to.as_deref())
    })
    .await
    {
        Ok(Some(c)) => Ok(serde_json::json!({
            "pkg": pkg,
            "changelog": c.changelog,
            "installed": c.installed,
            "delta": c.delta,
        })),
        Ok(None) => Err((
            StatusCode::NOT_FOUND,
            "no changelog for that pack".to_string(),
        )),
        // Join failure (the blocking task panicked). Log the underlying
        // `JoinError` so a real panic in `pack_changelog` is diagnosable in
        // production, then return a generic message — never surface the
        // internal `JoinError` string to the client — and let the API layer
        // map the 500 status to a distinct InternalError response.
        Err(join_err) => {
            tracing::error!(error = %join_err, "changelog blocking task join failed");
            Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal error reading changelog".to_string(),
            ))
        }
    }
}

/// `GET /console/api/server/update` — server version + self-update status.
pub async fn server_update() -> ApiResult {
    Ok(
        serde_json::to_value(server_update::status().await).unwrap_or_else(|_| {
            serde_json::json!({
                "current": env!("NANOBPM_VERSION"),
                "updateAvailable": false,
                "canSelfUpdate": false,
                "installMethod": "unknown",
            })
        }),
    )
}

/// `POST /console/api/extensions/install` — install a `nano-ide-ext-*` pkg from npm.
pub async fn extensions_install(pkg: String) -> ApiResult {
    match tokio::task::spawn_blocking(move || {
        extensions::install_from_npm(&pkg).map(|m| extension_json(&m))
    })
    .await
    {
        Ok(Ok(v)) => Ok(v),
        Ok(Err(e)) => Err((StatusCode::BAD_REQUEST, e)),
        Err(e) => Err((StatusCode::INTERNAL_SERVER_ERROR, e.to_string())),
    }
}

/// `POST /console/api/urban/install` — install-before-create hook (#520).
/// Idempotently ensures the Urban toolkit (`nano-ide-app-urban` pack + its
/// `urban`/`create-urban-app` deps) is present, then reports whether the CLI
/// resolves. Runs on the blocking pool (npm + fs work).
pub async fn ensure_urban_toolkit() -> Result<bool, (StatusCode, String)> {
    match tokio::task::spawn_blocking(extensions::ensure_urban_toolkit).await {
        Ok(Ok(available)) => Ok(available),
        Ok(Err(e)) => Err((StatusCode::BAD_REQUEST, e)),
        Err(e) => Err((StatusCode::INTERNAL_SERVER_ERROR, e.to_string())),
    }
}

/// `POST /console/api/extensions/remove` — uninstall an installed pack.
pub fn extensions_remove(pkg: &str) -> ApiResult {
    match extensions::remove(pkg) {
        Ok(()) => Ok(serde_json::Value::Null),
        Err(e) => Err((StatusCode::BAD_REQUEST, e)),
    }
}

/// `POST /console/api/extensions/trust` — toggle yolo / approve-always per pack.
pub fn extensions_trust(
    yolo: Option<bool>,
    approve: Option<String>,
    revoke: Option<String>,
) -> ApiResult {
    let mut t = extensions::load_trust();
    if let Some(y) = yolo {
        t.yolo = y;
    }
    if let Some(id) = approve {
        t.approved.insert(id);
    }
    if let Some(id) = revoke {
        t.approved.remove(&id);
    }
    match extensions::save_trust(&t) {
        Ok(()) => Ok(extensions_overview()),
        Err(e) => Err((StatusCode::INTERNAL_SERVER_ERROR, e.to_string())),
    }
}

/// `GET /console/api/projects/{name}` — config + file tree + run state. The
/// `runState.status` here can be `crashed`, which the generated layer maps to
/// the spec's `error` run status.
pub async fn project_detail(name: &str) -> ApiResult {
    let Some(cfg) = projects::read_config(name) else {
        return Err((StatusCode::NOT_FOUND, "no such project".to_string()));
    };
    let tree = projects::file_tree(name).unwrap_or_default();
    let sup = projects::supervisor();
    // Run/Compile readiness is language-aware: a JS/TS project runs on Node
    // (>= 22.6) — the sole JS/TS runtime (ADR 0065); a polyglot lang pack
    // (e.g. Rust) needs its own toolchain (cargo).
    let runnable = if is_node_lang(&cfg.lang) {
        sup.node_available()
    } else {
        extensions::lang_pack(&cfg.lang)
            .map(|p| extensions::toolchain_available(&p))
            .unwrap_or(false)
    };
    // When not runnable, tell the user exactly what we probed for (which binary,
    // on PATH) plus the pack's install hint — a bare "toolchain missing" leaves
    // them guessing which tool to install.
    let missing_toolchain = missing_toolchain_json(&cfg.lang, runnable);
    // Absolute on-disk location of the project, so the Console can show users
    // where their files live (header display + "copy path" in the file tree).
    // Canonicalize to resolve symlinks / relative roots; fall back to the joined
    // path if canonicalization fails (e.g. a transient FS error).
    let root_path = projects::project_dir(name).map(|p| {
        std::fs::canonicalize(&p)
            .unwrap_or(p)
            .to_string_lossy()
            .into_owned()
    });
    let app_ui = sup.app_ui(name).await;
    Ok(serde_json::json!({
        "config": projects::redacted_config(&cfg),
        "files": tree,
        "runState": sup.run_state(name).await,
        "appUi": app_ui,
        "nodeAvailable": sup.node_available(),
        // Presence of the `@nanobpm/urban` CLI (epic #514 host dry-out). The
        // Studio gates urban-app affordances on this; the binary is delivered
        // by the marketplace pack in #520. See console::urban.
        "urbanAvailable": urban::urban_available(),
        "runnable": runnable,
        "missingToolchain": missing_toolchain,
        "platforms": projects::PLATFORMS,
        "rootPath": root_path,
    }))
}

/// Describe the missing run/compile toolchain for a project's `lang` so the
/// Console banner can name the exact executable the probe looked for (and the
/// pack's install hint), instead of a generic "toolchain missing". Returns
/// `None` when the project is runnable. Pure: given `lang` + `runnable` it only
/// reads the (already-probed) lang pack manifest, so it's unit-testable without
/// a supervisor or an on-disk project.
/// Whether a lang pack id denotes the built-in JS/TS runtime. Node is the sole
/// JS/TS runtime (ADR 0065); the legacy `deno` id is kept as an alias so a
/// project config scaffolded before Deno removal still recognises its runtime.
fn is_node_lang(lang: &str) -> bool {
    lang == "node" || lang == "deno"
}

fn missing_toolchain_json(lang: &str, runnable: bool) -> Option<serde_json::Value> {
    if runnable {
        return None;
    }
    if is_node_lang(lang) {
        return Some(serde_json::json!({
            "displayName": "Node",
            "probes": ["node"],
            "installHint": "Install the Node runtime \u{2265} 22.6 (https://nodejs.org).",
            "installUrl": "https://nodejs.org/",
        }));
    }
    extensions::lang_pack(lang).map(|p| {
        let probes: Vec<&str> = p
            .toolchain
            .detect
            .first()
            .map(|b| vec![b.as_str()])
            .unwrap_or_default();
        serde_json::json!({
            "displayName": p.display_name,
            "probes": probes,
            "installHint": p.toolchain.install_hint,
            "installUrl": p.toolchain.install_url,
        })
    })
}

#[cfg(test)]
mod missing_toolchain_tests {
    use super::*;

    #[test]
    fn runnable_project_reports_no_missing_toolchain() {
        assert!(missing_toolchain_json("node", true).is_none());
        assert!(missing_toolchain_json("rust", true).is_none());
    }

    #[test]
    fn missing_node_names_the_node_runtime() {
        // Both the canonical id and the legacy `deno` alias name Node, since
        // Node is the sole JS/TS runtime (ADR 0065).
        for lang in ["node", "deno"] {
            let v = missing_toolchain_json(lang, false).expect("node payload");
            let probes: Vec<_> = v["probes"]
                .as_array()
                .unwrap()
                .iter()
                .map(|p| p.as_str().unwrap())
                .collect();
            assert_eq!(probes, ["node"]);
            assert!(v["installUrl"].as_str().unwrap().contains("nodejs.org"));
        }
    }

    #[test]
    fn unknown_lang_pack_yields_no_payload() {
        // No pack installed for this id, so there is nothing specific to name.
        assert!(missing_toolchain_json("no-such-lang", false).is_none());
    }
}

/// `DELETE /console/api/projects/{name}` — remove a project (must be stopped).
pub async fn project_delete(name: &str) -> ApiResult {
    if projects::supervisor().is_busy(name).await {
        return Err((
            StatusCode::CONFLICT,
            "stop the application (and wait for any compile) before deleting it".to_string(),
        ));
    }
    // `delete_project` synchronously retires the project's data worker (a
    // bounded blocking wait), so run it off the async executor threads.
    let owned = name.to_string();
    let res = tokio::task::spawn_blocking(move || projects::delete_project(&owned))
        .await
        .unwrap_or_else(|e| Err(std::io::Error::other(format!("delete task failed: {e}"))));
    match res {
        Ok(()) => {
            // Drop the memoised "inbox ensured" marker (#1340) so that a later
            // project reusing this name re-creates its table on a fresh
            // datasource rather than trusting a stale memo.
            triggers::forget_inbox(name);
            // Release the project's log sink thread and file (#962).
            projects::supervisor().forget(name).await;
            Ok(serde_json::Value::Null)
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            Err((StatusCode::NOT_FOUND, "no such project".to_string()))
        }
        Err(e) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("could not delete project: {e}"),
        )),
    }
}

/// `POST /console/api/projects/{name}/rename` — rename a project (must be stopped).
pub async fn project_rename(name: &str, new_name: &str) -> ApiResult {
    if projects::supervisor().is_busy(name).await {
        return Err((
            StatusCode::CONFLICT,
            "stop the application (and wait for any compile) before renaming it".to_string(),
        ));
    }
    // `rename_project` synchronously retires the project's data worker (a
    // bounded blocking wait), so run it off the async executor threads.
    let (from, to) = (name.to_string(), new_name.trim().to_string());
    let res = tokio::task::spawn_blocking(move || projects::rename_project(&from, &to))
        .await
        .unwrap_or_else(|e| Err(format!("rename task failed: {e}")));
    match res {
        Ok(cfg) => {
            // A rename moves the project (and its datasource) to a new name and
            // frees the old one. Drop the old name's memoised "inbox ensured"
            // marker (#1340): a fresh project later created under the old name
            // gets a brand-new datasource, and a stale marker would make
            // `ensure_inbox` skip the `CREATE`, so enqueue/drain fail on the
            // missing `trigger_inbox` table.
            triggers::forget_inbox(name);
            // The old name's supervisor entry and log sink are dead (#962).
            // A display-only rename keeps the same identity, so its ring,
            // subscribers and sink stay.
            if cfg.name != name {
                projects::supervisor().forget(name).await;
            }
            json_response(projects::redacted_config(&cfg))
        }
        Err(e) if e.contains("already exists") => Err((StatusCode::CONFLICT, e)),
        Err(e) if e.contains("no such") => Err((StatusCode::NOT_FOUND, e)),
        Err(e) if e.contains("invalid") => Err((StatusCode::BAD_REQUEST, e)),
        Err(e) => Err((StatusCode::INTERNAL_SERVER_ERROR, e)),
    }
}

/// `GET /console/api/projects/{name}/config` — the project config, with
/// secret env values redacted (#3085).
pub fn project_config_get(name: &str) -> ApiResult {
    match projects::read_config(name) {
        Some(cfg) => json_response(projects::redacted_config(&cfg)),
        None => Err((StatusCode::NOT_FOUND, "no such project".to_string())),
    }
}

/// `PUT /console/api/projects/{name}/config` — update the project config.
/// Secret env values are write-only (#3085): an echoed redacted value keeps
/// the stored one; the response is redacted like `GET`.
pub fn project_config_put(name: &str, mut cfg: projects::ProjectConfig) -> ApiResult {
    let Some(stored) = projects::read_config(name) else {
        return Err((StatusCode::NOT_FOUND, "no such project".to_string()));
    };
    projects::restore_redacted_secrets(&mut cfg, &stored).map_err(|e| (StatusCode::CONFLICT, e))?;
    cfg.name = name.to_string();
    cfg.updated_ms = now_ms_proj();
    match projects::write_config(name, &cfg) {
        Ok(()) => json_response(projects::redacted_config(&cfg)),
        Err(e) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("could not save config: {e}"),
        )),
    }
}

/// `GET /console/api/projects/{name}/run-configs` — list the named run
/// configurations snapshotted from the scaffolding pack and the id of the
/// active one (or `null` when none is set — in which case the resolver picks
/// the `default: true` entry, else the first).
pub fn project_run_configs_list(name: &str) -> ApiResult {
    let Some(cfg) = projects::read_config(name) else {
        return Err((StatusCode::NOT_FOUND, "no such project".to_string()));
    };
    let cfg = projects::redacted_config(&cfg);
    let (configs, active) = match cfg.toolchain.as_ref() {
        Some(tc) => (tc.run_configs.clone(), tc.active_run_config.clone()),
        None => (vec![], None),
    };
    Ok(serde_json::json!({ "runConfigs": configs, "active": active }))
}

/// `PUT /console/api/projects/{name}/active-run-config` — set which run config
/// the Run/Compile buttons should use. Body: `{ "id": "stock-rest" }`; pass
/// `null` (or omit) to clear the pin and revert to `default: true` / first.
/// Rejects unknown ids so the picker can't silently persist a typo.
pub fn project_active_run_config_put(name: &str, id: Option<String>) -> ApiResult {
    let Some(mut cfg) = projects::read_config(name) else {
        return Err((StatusCode::NOT_FOUND, "no such project".to_string()));
    };
    let Some(tc) = cfg.toolchain.as_mut() else {
        return Err((
            StatusCode::BAD_REQUEST,
            "project has no toolchain (no run configs to select)".to_string(),
        ));
    };
    if let Some(id) = id.as_deref()
        && !tc.run_configs.iter().any(|rc| rc.id == id)
    {
        return Err((
            StatusCode::BAD_REQUEST,
            format!("no run config with id '{id}'"),
        ));
    }
    tc.active_run_config = id;
    cfg.updated_ms = now_ms_proj();
    match projects::write_config(name, &cfg) {
        Ok(()) => Ok(serde_json::json!({
            "active": cfg.toolchain.as_ref().and_then(|t| t.active_run_config.clone()),
        })),
        Err(e) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("could not save config: {e}"),
        )),
    }
}

pub fn now_ms_proj() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// `GET /console/api/projects/{name}/files` — the recursive file tree.
pub fn project_files(name: &str) -> ApiResult {
    match projects::file_tree(name) {
        Some(tree) => Ok(serde_json::json!({ "files": tree })),
        None => Err((StatusCode::NOT_FOUND, "no such project".to_string())),
    }
}

/// `GET /console/api/projects/{name}/file?path=...` — read a file.
///
/// Text files are returned verbatim as `text/plain`. Binary files are *not*
/// streamed back (the editor cannot render them): instead the body is a small
/// JSON descriptor `{ absPath, size }` so the UI can show a placeholder. Every
/// response carries `X-File-Binary` (`true`/`false`) and `X-File-Size` (bytes).
///
/// `404` means the file does not exist. A file that exists but cannot be read
/// is a `500`, so a client never mistakes it for an absent one.
async fn project_file_get(Path(name): Path<String>, Query(q): Query<FilePathQuery>) -> Response {
    let path = match projects::file_api_path(&name, &q.path) {
        Ok(p) => p,
        Err(e) => return file_api_path_error(e).into_response(),
    };
    let bytes = match std::fs::read(&path) {
        Ok(b) => b,
        Err(e)
            if matches!(
                e.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
            ) =>
        {
            return (StatusCode::NOT_FOUND, "no such file").into_response();
        }
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("could not read file: {e}"),
            )
                .into_response();
        }
    };
    let size = bytes.len();
    // A file is treated as binary if it contains a NUL byte or is not valid
    // UTF-8 — the same heuristic git uses for "is this text?".
    let text = match std::str::from_utf8(&bytes) {
        Ok(s) if !s.contains('\u{0}') => Some(s.to_owned()),
        _ => None,
    };
    match text {
        Some(s) => (
            StatusCode::OK,
            [
                (
                    header::CONTENT_TYPE,
                    "text/plain; charset=utf-8".to_string(),
                ),
                (
                    axum::http::HeaderName::from_static("x-file-binary"),
                    "false".to_string(),
                ),
                (
                    axum::http::HeaderName::from_static("x-file-size"),
                    size.to_string(),
                ),
            ],
            s,
        )
            .into_response(),
        None => {
            let abs = std::fs::canonicalize(&path)
                .unwrap_or(path)
                .to_string_lossy()
                .into_owned();
            let body = serde_json::json!({ "absPath": abs, "size": size }).to_string();
            (
                StatusCode::OK,
                [
                    (header::CONTENT_TYPE, "application/json".to_string()),
                    (
                        axum::http::HeaderName::from_static("x-file-binary"),
                        "true".to_string(),
                    ),
                    (
                        axum::http::HeaderName::from_static("x-file-size"),
                        size.to_string(),
                    ),
                ],
                body,
            )
                .into_response()
        }
    }
}

/// `GET /console/api/fs/browse?path=...` — list the immediate sub-directories of
/// an absolute host path so the Import-by-reference picker (ADR 0041) can browse
/// to a checked-out Urban app instead of requiring a hand-typed absolute path.
/// With no `path`, opens on the operator's home directory.
///
async fn fs_browse(
    ConnectInfo(peer): ConnectInfo<nano_server_net::PeerAddr>,
    headers: HeaderMap,
    Query(q): Query<BrowseQuery>,
) -> Response {
    if !request_is_loopback(&peer, &headers) {
        return (
            StatusCode::FORBIDDEN,
            "filesystem browsing is available on localhost only",
        )
            .into_response();
    }
    match projects::browse_dir(q.path.as_deref()) {
        Ok(r) => Json(r).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, e).into_response(),
    }
}

/// `GET /console/api/config/terminal` — the integrated terminal's enablement
/// (`enabled`, env `locked`, whether this caller is `local`, and the `source`).
/// Ungated: it only reports state, and the pty upgrade is gated regardless.
async fn config_terminal(
    ConnectInfo(peer): ConnectInfo<nano_server_net::PeerAddr>,
    headers: HeaderMap,
) -> Response {
    let local = request_is_loopback(&peer, &headers);
    Json(terminal_settings::status_json(local)).into_response()
}

#[derive(Deserialize)]
struct TerminalToggle {
    enabled: bool,
}

/// `PUT /console/api/config/terminal` — enable/disable the terminal and persist
/// it. Loopback-gated (turning on a shell is local-operator-only); `409` when
/// `NANO_CONSOLE_TERMINAL` has locked it off.
async fn config_terminal_set(
    ConnectInfo(peer): ConnectInfo<nano_server_net::PeerAddr>,
    headers: HeaderMap,
    Json(body): Json<TerminalToggle>,
) -> Response {
    if !request_is_loopback(&peer, &headers) {
        return (
            StatusCode::FORBIDDEN,
            "the integrated terminal can only be configured on localhost",
        )
            .into_response();
    }
    match terminal_settings::gate().map(|g| g.set(body.enabled)) {
        Some(Ok(())) => Json(terminal_settings::status_json(true)).into_response(),
        Some(Err(_)) => (
            StatusCode::CONFLICT,
            "the integrated terminal is locked off by NANO_CONSOLE_TERMINAL and \
             cannot be enabled from the console",
        )
            .into_response(),
        None => (
            StatusCode::SERVICE_UNAVAILABLE,
            "terminal settings are not initialised",
        )
            .into_response(),
    }
}

// `authority_is_loopback` is shared with the gateway's remote-auth layer so
// the `Host`/`Origin` parsing can never drift.
use nano_server_net::remote_auth::{authority_is_loopback, ip_is_loopback};

/// Single source of truth for the console's "local machine only" gate. All of:
///   1. the request arrives from a loopback peer (the socket is local),
///   2. it carries a loopback `Host` header (blocks a remote page pointing a
///      victim's browser at `http://localhost:<port>` via DNS-rebinding), and
///   3. if an `Origin` header is present, it is a loopback origin.
///
/// The `Origin` check closes Cross-Site WebSocket Hijacking / cross-site fetch:
/// a page on `https://evil.example` can open `ws://localhost:<port>/…` in the
/// victim's browser, which satisfies the peer-IP and `Host` gates, but the
/// browser stamps its own (non-loopback) `Origin` on the request. Non-browser
/// clients (curl, our tooling) send no `Origin` and stay allowed. Reused by
/// every endpoint that touches the operator's machine directly (filesystem
/// browsing, the integrated terminal) so the policy can never drift.
pub fn request_is_loopback(peer: &nano_server_net::PeerAddr, headers: &HeaderMap) -> bool {
    request_is_loopback_with(peer, headers, trusted_proxies())
}

/// Headers a reverse proxy uses to speak for the original client (the one
/// shared definition, issue #2299).
pub use nano_server_net::remote_auth::FORWARDING_HEADERS;
/// Env var naming the reverse proxies whose forwarding headers are trusted
/// (issue #2299). Defined once in `nano_server_net::remote_auth`.
pub use nano_server_net::remote_auth::TRUSTED_PROXIES_ENV;
pub use nano_server_net::remote_auth::parse_trusted_proxies;
use nano_server_net::remote_auth::trusted_proxies;

/// The client a trusted proxy reports: the right-most `X-Forwarded-For` hop
/// (the one the trusted proxy itself appended; anything left of it is
/// client-supplied). `None` when absent or unparseable.
fn forwarded_client(headers: &HeaderMap) -> Option<std::net::IpAddr> {
    let last = headers.get_all("x-forwarded-for").iter().next_back()?;
    let hop = last.to_str().ok()?.rsplit(',').next()?.trim();
    hop.parse::<std::net::IpAddr>()
        .ok()
        .map(|ip| ip.to_canonical())
}

/// [`request_is_loopback`] with the trusted-proxy list passed explicitly (the
/// testable core). Forwarding headers are judged only when the socket peer is
/// a trusted proxy; from any other peer they mark the request as proxied, so
/// spoofing them can only ever make a request *less* privileged.
pub fn request_is_loopback_with(
    peer: &nano_server_net::PeerAddr,
    headers: &HeaderMap,
    trusted: &[std::net::IpAddr],
) -> bool {
    // `to_canonical` folds IPv4-mapped peers (`::ffff:127.0.0.1`, as seen on a
    // dual-stack `::` listener) to IPv4 so they are judged like `127.0.0.1`.
    let peer_ip = peer.0.ip().to_canonical();
    if FORWARDING_HEADERS.iter().any(|h| headers.contains_key(*h)) {
        if !trusted.contains(&peer_ip) {
            return false;
        }
        // RFC 7239 `Forwarded` is not parsed: fail closed rather than guess.
        if headers.contains_key("forwarded") {
            return false;
        }
        if !forwarded_client(headers).is_some_and(ip_is_loopback) {
            return false;
        }
        if let Some(real) = headers.get("x-real-ip")
            && !real
                .to_str()
                .ok()
                .and_then(|v| v.trim().parse::<std::net::IpAddr>().ok())
                .is_some_and(ip_is_loopback)
        {
            return false;
        }
        if let Some(fh) = headers.get("x-forwarded-host")
            && !fh.to_str().is_ok_and(authority_is_loopback)
        {
            return false;
        }
    } else if !ip_is_loopback(peer_ip) {
        return false;
    }
    // A request one of our own proxies forwarded (issue #2299) arrives from a
    // loopback socket but speaks for a remote caller: never local.
    if headers.contains_key(local_operator::PROXIED_HEADER) {
        return false;
    }
    let host = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !authority_is_loopback(host) {
        return false;
    }
    if let Some(origin) = headers.get(header::ORIGIN).and_then(|v| v.to_str().ok()) {
        // Strip the scheme; `null` (opaque origins) and any remote host fail
        // the loopback check and are rejected.
        let authority = origin.split_once("://").map(|(_, a)| a).unwrap_or(origin);
        if !authority_is_loopback(authority) {
            return false;
        }
    }
    true
}

#[cfg(test)]
mod loopback_gate_tests {
    use std::net::SocketAddr;

    use super::*;

    fn req(peer_ip: &str, host: &str, origin: Option<&str>) -> bool {
        let peer = nano_server_net::PeerAddr(SocketAddr::new(peer_ip.parse().unwrap(), 12345));
        let mut headers = HeaderMap::new();
        headers.insert(header::HOST, host.parse().unwrap());
        if let Some(o) = origin {
            headers.insert(header::ORIGIN, o.parse().unwrap());
        }
        request_is_loopback(&peer, &headers)
    }

    #[test]
    fn allows_loopback_peer_host_and_no_origin() {
        // Non-browser clients (curl, our own tooling) send no Origin.
        assert!(req("127.0.0.1", "localhost:8080", None));
        assert!(req("127.0.0.1", "127.0.0.1:8080", None));
        assert!(req("::1", "[::1]:8080", None));
    }

    #[test]
    fn allows_loopback_origin() {
        assert!(req(
            "127.0.0.1",
            "localhost:5173",
            Some("http://localhost:5173")
        ));
        assert!(req(
            "127.0.0.1",
            "127.0.0.1",
            Some("https://127.0.0.1:8443")
        ));
    }

    #[test]
    fn ipv4_mapped_peers_are_judged_as_ipv4() {
        // Dual-stack `::` listener: IPv4 localhost arrives IPv4-mapped.
        assert!(req("::ffff:127.0.0.1", "127.0.0.1:8080", None));
        assert!(!req("::ffff:203.0.113.7", "127.0.0.1:8080", None));
    }

    fn req_fwd(peer_ip: &str, fwd: &[(&'static str, &str)], trusted: &[&str]) -> bool {
        let peer = nano_server_net::PeerAddr(SocketAddr::new(peer_ip.parse().unwrap(), 12345));
        let mut headers = HeaderMap::new();
        headers.insert(header::HOST, "localhost:8080".parse().unwrap());
        for (k, v) in fwd {
            headers.append(axum::http::HeaderName::from_static(k), v.parse().unwrap());
        }
        let trusted = parse_trusted_proxies(&trusted.join(","));
        request_is_loopback_with(&peer, &headers, &trusted)
    }

    /// Issue #2299 review: forwarding headers are never trusted by default.
    /// Every forwarding header, even one claiming a loopback client, makes a
    /// loopback-socket request non-local (a local reverse proxy fronting
    /// remote traffic), and spoofing one from a remote peer never helps.
    #[test]
    fn spoofed_forwarding_headers_are_never_trusted_by_default() {
        for h in FORWARDING_HEADERS {
            let v = if h == "forwarded" {
                "for=127.0.0.1"
            } else {
                "127.0.0.1"
            };
            assert!(
                !req_fwd("127.0.0.1", &[(h, v)], &[]),
                "{h} from loopback, untrusted"
            );
            assert!(
                !req_fwd("203.0.113.7", &[(h, v)], &[]),
                "{h} spoofed by remote peer"
            );
            // Listing a different proxy doesn't trust this peer.
            assert!(
                !req_fwd("127.0.0.1", &[(h, v)], &["10.0.0.9"]),
                "{h} wrong proxy"
            );
        }
    }

    /// Only a configured trusted proxy's forwarding headers are read, and then
    /// the right-most `X-Forwarded-For` hop (the one that proxy appended)
    /// decides — a client-supplied loopback entry to its left cannot.
    #[test]
    fn trusted_proxy_forwarding_headers_judge_the_real_client() {
        let t = &["10.0.0.9"];
        assert!(req_fwd("10.0.0.9", &[("x-forwarded-for", "127.0.0.1")], t));
        assert!(req_fwd("::ffff:10.0.0.9", &[("x-forwarded-for", "::1")], t));
        assert!(!req_fwd(
            "10.0.0.9",
            &[("x-forwarded-for", "127.0.0.1, 203.0.113.7")],
            t
        ));
        assert!(!req_fwd(
            "10.0.0.9",
            &[
                ("x-forwarded-for", "127.0.0.1"),
                ("x-forwarded-for", "203.0.113.7")
            ],
            t
        ));
        assert!(
            !req_fwd("10.0.0.9", &[("x-forwarded-proto", "https")], t),
            "no client"
        );
        assert!(!req_fwd("10.0.0.9", &[("x-forwarded-for", "garbage")], t));
        assert!(!req_fwd(
            "10.0.0.9",
            &[
                ("x-forwarded-for", "127.0.0.1"),
                ("forwarded", "for=127.0.0.1")
            ],
            t
        ));
        assert!(!req_fwd(
            "10.0.0.9",
            &[
                ("x-forwarded-for", "127.0.0.1"),
                ("x-real-ip", "203.0.113.7")
            ],
            t
        ));
        assert!(!req_fwd(
            "10.0.0.9",
            &[
                ("x-forwarded-for", "127.0.0.1"),
                ("x-forwarded-host", "evil.example")
            ],
            t
        ));
        assert_eq!(
            parse_trusted_proxies(" 10.0.0.9 ,nope,::ffff:10.0.0.8"),
            vec![
                "10.0.0.9".parse::<std::net::IpAddr>().unwrap(),
                "10.0.0.8".parse().unwrap()
            ]
        );
    }

    #[test]
    fn rejects_non_loopback_peer() {
        assert!(!req("203.0.113.7", "localhost:8080", None));
    }

    #[test]
    fn rejects_non_loopback_host() {
        assert!(!req("127.0.0.1", "evil.example", None));
    }

    #[test]
    fn rejects_cross_site_origin_cswsh() {
        // The CSWSH case: a page on evil.example opens ws://localhost from the
        // victim's browser — peer + Host look local, but the browser stamps its
        // real Origin, which must be rejected.
        assert!(!req(
            "127.0.0.1",
            "localhost:8080",
            Some("https://evil.example")
        ));
        assert!(!req(
            "127.0.0.1",
            "localhost:8080",
            Some("http://attacker.localhost.evil.com")
        ));
        // Opaque origins (sandboxed iframe, file://) present as "null".
        assert!(!req("127.0.0.1", "localhost:8080", Some("null")));
    }
}

#[cfg(test)]
mod app_view_proxy_tests {
    use super::{
        app_view_rewrite_location, app_view_sse_unbuffered, app_view_strip_request_header,
        app_view_strip_response_header,
    };

    #[test]
    fn strips_hop_by_hop_but_forwards_accept_encoding_requests() {
        for h in [
            "host",
            "connection",
            "content-length",
            "upgrade",
            "transfer-encoding",
        ] {
            assert!(app_view_strip_request_header(h), "should strip {h}");
        }
        // Issue #2299 review: client-supplied forwarding headers never reach
        // the app, so a caller cannot spoof its address to the upstream.
        for h in super::FORWARDING_HEADERS {
            assert!(app_view_strip_request_header(h), "should strip {h}");
        }
        // accept-encoding is forwarded (relayed content-encoding stays coherent).
        for h in [
            "cookie",
            "authorization",
            "content-type",
            "accept",
            "accept-encoding",
        ] {
            assert!(!app_view_strip_request_header(h), "should forward {h}");
        }
    }

    #[test]
    fn strips_client_supplied_forwarded_prefix() {
        // Issue #1038: the proxy sets its own value; a client one never survives.
        assert!(app_view_strip_request_header("x-forwarded-prefix"));
    }

    #[test]
    fn public_prefix_is_a_safe_header_value_for_every_safe_name() {
        // Issue #1038: `name` is validated by `is_safe_name` before the prefix is
        // built, so the value can carry no header/CRLF or extra path separator.
        for name in ["acme", "my-app", "app_1", "Workforce"] {
            assert!(super::workspace::is_safe_name(name), "{name}");
            let p = super::app_view_public_prefix(name);
            assert_eq!(p, format!("/console/app-view/{name}"));
            assert!(axum::http::HeaderValue::from_str(&p).is_ok());
            assert_eq!(p.matches('/').count(), 3, "{p}");
        }
        for bad in ["a/b", "a\r\nx: y", "..", "a b", ""] {
            assert!(
                !super::workspace::is_safe_name(bad),
                "{bad:?} must be rejected"
            );
        }
    }

    #[test]
    fn sse_buffering_opt_out_is_rewritten_as_a_fixed_value() {
        use axum::http::{HeaderMap, HeaderValue, header};
        let mk = |ct: &str, xab: Option<&str>| {
            let mut h = HeaderMap::new();
            h.insert(header::CONTENT_TYPE, HeaderValue::from_str(ct).unwrap());
            if let Some(v) = xab {
                h.insert("x-accel-buffering", HeaderValue::from_str(v).unwrap());
            }
            h
        };
        assert!(app_view_sse_unbuffered(&mk(
            "text/event-stream",
            Some("no")
        )));
        assert!(app_view_sse_unbuffered(&mk(
            "Text/Event-Stream; charset=utf-8",
            Some(" NO ")
        )));
        assert!(!app_view_sse_unbuffered(&mk("text/event-stream", None)));
        assert!(!app_view_sse_unbuffered(&mk(
            "text/event-stream",
            Some("yes")
        )));
        assert!(!app_view_sse_unbuffered(&mk("text/html", Some("no"))));
    }

    #[test]
    fn strips_framing_guards_and_length_from_responses() {
        for h in [
            "x-frame-options",
            "content-security-policy",
            "content-security-policy-report-only",
            "service-worker-allowed",
            "clear-site-data",
            "x-accel-redirect",
            "x-accel-buffering",
            "x-accel-expires",
            "x-accel-limit-rate",
            "x-accel-charset",
            "content-length",
            "connection",
        ] {
            assert!(app_view_strip_response_header(h), "should strip {h}");
        }
        // content-encoding is relayed (reqwest doesn't decode; bytes still match).
        for h in [
            "content-type",
            "set-cookie",
            "location",
            "etag",
            "vary",
            "content-encoding",
        ] {
            assert!(!app_view_strip_response_header(h), "should keep {h}");
        }
    }

    #[test]
    fn rewrites_root_relative_and_loopback_absolute_locations() {
        assert_eq!(
            app_view_rewrite_location("/login", "acme", 3000),
            "/console/app-view/acme/login"
        );
        assert_eq!(
            app_view_rewrite_location("http://127.0.0.1:3000/next", "acme", 3000),
            "/console/app-view/acme/next"
        );
        assert_eq!(
            app_view_rewrite_location("http://localhost:3000/", "acme", 3000),
            "/console/app-view/acme/"
        );
        // Bare origin (no path) still lands on the namespaced root.
        assert_eq!(
            app_view_rewrite_location("http://127.0.0.1:3000", "acme", 3000),
            "/console/app-view/acme/"
        );
    }

    #[test]
    fn does_not_double_prefix_locations_already_under_the_mount() {
        // Root-relative, already prefixed (prefix-aware app honouring X-Forwarded-Prefix).
        for (input, want) in [
            (
                "/console/app-view/acme/login",
                "/console/app-view/acme/login",
            ),
            ("/console/app-view/acme", "/console/app-view/acme"),
            ("/console/app-view/acme?x=1", "/console/app-view/acme?x=1"),
            // Loopback-absolute, already prefixed.
            (
                "http://127.0.0.1:3000/console/app-view/acme/login",
                "/console/app-view/acme/login",
            ),
            (
                "http://localhost:3000/console/app-view/acme/",
                "/console/app-view/acme/",
            ),
            // Path-boundary: a sibling mount is NOT under ours, so it is prefixed.
            (
                "/console/app-view/acme2/x",
                "/console/app-view/acme/console/app-view/acme2/x",
            ),
        ] {
            assert_eq!(
                app_view_rewrite_location(input, "acme", 3000),
                want,
                "{input}"
            );
        }
    }

    #[test]
    fn passes_through_foreign_and_protocol_relative_locations() {
        // Cross-host absolute: leave alone.
        assert_eq!(
            app_view_rewrite_location("https://accounts.google.com/o", "acme", 3000),
            "https://accounts.google.com/o"
        );
        // Different loopback port: not ours, leave alone.
        assert_eq!(
            app_view_rewrite_location("http://127.0.0.1:9999/x", "acme", 3000),
            "http://127.0.0.1:9999/x"
        );
        // Protocol-relative (`//host/...`) must NOT be treated as root-relative.
        assert_eq!(
            app_view_rewrite_location("//evil.example/x", "acme", 3000),
            "//evil.example/x"
        );
    }
}

// Transparent WebSocket tunneling through the app-view proxy (ADR 0057 §3,
// issue #1054). These drive the real routes end-to-end: a WS client → the
// console proxy → a mock upstream app WS, with the global supervisor seeded to
// report the mock as the "running" app's UI port.
#[cfg(test)]
mod app_view_ws_tests {
    // Each test serializes on a std Mutex guard (`glock`) held across `.await`
    // and a few return the large tungstenite handshake error — both are benign
    // here and mirror the existing supervisor-test pattern.
    #![allow(clippy::await_holding_lock)]
    #![allow(clippy::result_large_err)]

    use std::sync::{Mutex, MutexGuard, OnceLock};

    use axum::Router;
    use axum::routing::any;
    use futures_util::{SinkExt, StreamExt};
    use tokio::net::TcpListener;
    use tokio::sync::mpsc;
    use tokio_tungstenite::tungstenite::Message as WsMessage;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    use tokio_tungstenite::tungstenite::http::HeaderValue;

    use super::{app_view_proxy, app_view_proxy_index};

    // The proxy resolves the upstream through the *global* supervisor, so these
    // tests share process-wide state. Serialize them; each still uses a distinct
    // project name so their supervisor entries never collide.
    fn glock() -> MutexGuard<'static, ()> {
        static L: OnceLock<Mutex<()>> = OnceLock::new();
        L.get_or_init(|| Mutex::new(()))
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    /// Bring up the app-view proxy routes on an ephemeral loopback port.
    async fn start_console() -> u16 {
        let app = Router::new()
            .route("/console/app-view/{name}/", any(app_view_proxy_index))
            .route("/console/app-view/{name}/{*rest}", any(app_view_proxy));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            axum::serve(
                nano_server_net::NoDelayListener(listener),
                app.into_make_service_with_connect_info::<nano_server_net::PeerAddr>(),
            )
            .await
            .unwrap();
        });
        port
    }

    /// A mock upstream app: negotiates a subprotocol (echoes the first the
    /// client offered) and echoes every data frame. When it observes the
    /// client's Close it signals `on_close` (if provided) so a test can assert
    /// browser→upstream close propagation. Returns the bound port.
    async fn start_echo_upstream(on_close: Option<mpsc::UnboundedSender<()>>) -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let on_close = on_close.clone();
                tokio::spawn(async move {
                    let callback = |req: &tokio_tungstenite::tungstenite::handshake::server::Request,
                                    mut resp: tokio_tungstenite::tungstenite::handshake::server::Response| {
                        if let Some(proto) = req
                            .headers()
                            .get("sec-websocket-protocol")
                            .and_then(|v| v.to_str().ok())
                            .and_then(|v| v.split(',').next())
                            .map(|s| s.trim().to_owned())
                            && let Ok(hv) = HeaderValue::from_str(&proto)
                        {
                            resp.headers_mut().insert("sec-websocket-protocol", hv);
                        }
                        Ok(resp)
                    };
                    let Ok(mut ws) = tokio_tungstenite::accept_hdr_async(stream, callback).await
                    else {
                        return;
                    };
                    while let Some(Ok(msg)) = ws.next().await {
                        match msg {
                            WsMessage::Text(_) | WsMessage::Binary(_) => {
                                if ws.send(msg).await.is_err() {
                                    break;
                                }
                            }
                            WsMessage::Close(_) => {
                                if let Some(tx) = &on_close {
                                    let _ = tx.send(());
                                }
                                break;
                            }
                            _ => {}
                        }
                    }
                });
            }
        });
        port
    }

    /// A mock upstream that captures the `Cookie`/`Authorization` headers it
    /// receives on the WS handshake and reports them back through `tx`, so a
    /// test can assert the tunnel forwards the browser's end-to-end auth
    /// context. Accepts the upgrade but exchanges no frames.
    #[allow(clippy::type_complexity)]
    async fn start_auth_capturing_upstream(
        tx: mpsc::UnboundedSender<(Option<String>, Option<String>, Vec<String>)>,
    ) -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let tx = tx.clone();
                tokio::spawn(async move {
                    let callback = |req: &tokio_tungstenite::tungstenite::handshake::server::Request,
                                    resp: tokio_tungstenite::tungstenite::handshake::server::Response| {
                        let get = |name: &str| {
                            req.headers()
                                .get(name)
                                .and_then(|v| v.to_str().ok())
                                .map(str::to_owned)
                        };
                        let prefixes = req
                            .headers()
                            .get_all("x-forwarded-prefix")
                            .iter()
                            .filter_map(|v| v.to_str().ok().map(str::to_owned))
                            .collect();
                        let _ = tx.send((get("cookie"), get("authorization"), prefixes));
                        Ok(resp)
                    };
                    let _ = tokio_tungstenite::accept_hdr_async(stream, callback).await;
                });
            }
        });
        port
    }

    /// A mock upstream that, on connect, sends one Text frame then closes — to
    /// assert upstream→browser close propagation.
    async fn start_closing_upstream() -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
                        return;
                    };
                    let _ = ws.send(WsMessage::text("hello")).await;
                    let _ = ws.send(WsMessage::Close(None)).await;
                });
            }
        });
        port
    }

    /// Open a browser-side WS to the console proxy for project `name`/`path`.
    async fn connect(
        console_port: u16,
        name: &str,
        path: &str,
        subprotocols: &[&str],
    ) -> Result<
        (
            tokio_tungstenite::WebSocketStream<
                tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
            >,
            tokio_tungstenite::tungstenite::handshake::client::Response,
        ),
        tokio_tungstenite::tungstenite::Error,
    > {
        let url = format!("ws://127.0.0.1:{console_port}/console/app-view/{name}/{path}");
        let mut request = url.into_client_request().unwrap();
        if !subprotocols.is_empty() {
            request.headers_mut().insert(
                "sec-websocket-protocol",
                HeaderValue::from_str(&subprotocols.join(", ")).unwrap(),
            );
        }
        tokio_tungstenite::connect_async(request).await
    }

    /// A mock app in SECURE agentic mode: accepts the upgrade, then closes
    /// with 4401 unless the query carries `token=app-secret` and the request
    /// came through our proxy (`PROXIED_HEADER`); otherwise holds it open.
    /// `GET /agentic/mode` answers `{"mode": <reported>}` (the app's runtime
    /// report, issue #2917), or 404 when `reported` is `None`.
    async fn start_secure_agentic_upstream(reported: Option<&'static str>) -> u16 {
        start_secure_agentic_upstream_with(reported, None).await
    }

    #[derive(Clone, Copy, PartialEq)]
    enum RestartAt {
        ModeProbe,
        Upgrade,
    }

    /// [`start_secure_agentic_upstream`] with an optional simulated restart.
    /// `restart` simulates the supervised app restarting (a new run on the
    /// same port) for project `.0`: during the `/agentic/mode` probe when `.1`
    /// is [`RestartAt::ModeProbe`], or on the WebSocket handshake when it is
    /// [`RestartAt::Upgrade`].
    async fn start_secure_agentic_upstream_with(
        reported: Option<&'static str>,
        restart: Option<(&'static str, RestartAt)>,
    ) -> u16 {
        use tokio::io::AsyncWriteExt;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    // Peek until the request line is complete (or the
                    // buffer fills), so a fragmented request is classified
                    // on its whole first line, not a partial read.
                    let mut head = [0u8; 64];
                    let mut n = 0;
                    for _ in 0..200 {
                        n = stream.peek(&mut head).await.unwrap_or(0);
                        if n == 0 || n == head.len() || head[..n].windows(2).any(|w| w == b"\r\n") {
                            break;
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    }
                    let is_probe = head[..n].starts_with(b"GET /agentic/mode ");
                    if let Some((project, at)) = restart
                        && (at == RestartAt::ModeProbe) == is_probe
                    {
                        super::projects::supervisor()
                            .test_force_running(project, port)
                            .await;
                    }
                    if is_probe {
                        let resp = match reported {
                            Some(m) => {
                                let body = format!(r#"{{"mode":"{m}"}}"#);
                                format!(
                                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                                    body.len()
                                )
                            }
                            None => "HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n".to_string(),
                        };
                        let _ = stream.write_all(resp.as_bytes()).await;
                        let _ = stream.shutdown().await;
                        return;
                    }
                    let ok = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
                    let ok2 = ok.clone();
                    let callback = move |req: &tokio_tungstenite::tungstenite::handshake::server::Request,
                                         resp: tokio_tungstenite::tungstenite::handshake::server::Response| {
                        let token_ok = req
                            .uri()
                            .query()
                            .is_some_and(|q| q.split('&').any(|kv| kv == "token=app-secret"));
                        let proxied = req.headers().contains_key(super::local_operator::PROXIED_HEADER);
                        ok2.store(token_ok && proxied, std::sync::atomic::Ordering::SeqCst);
                        Ok(resp)
                    };
                    let Ok(mut ws) = tokio_tungstenite::accept_hdr_async(stream, callback).await
                    else {
                        return;
                    };
                    if !ok.load(std::sync::atomic::Ordering::SeqCst) {
                        let _ = ws
                            .send(WsMessage::Close(Some(
                                tokio_tungstenite::tungstenite::protocol::CloseFrame {
                                    code: 4401.into(),
                                    reason: "unauthorized".into(),
                                },
                            )))
                            .await;
                        return;
                    }
                    while let Some(Ok(msg)) = ws.next().await {
                        if let WsMessage::Text(_) = msg
                            && ws.send(msg).await.is_err()
                        {
                            break;
                        }
                    }
                });
            }
        });
        port
    }

    /// The app-view proxy behind the gateway's real remote-peer bearer gate
    /// (production exemption) and the console's local-operator guard,
    /// served with `ConnectInfo` like the gateway.
    async fn start_gated_console() -> u16 {
        use nano_server_net::remote_auth::RemoteAuth;
        let auth = RemoteAuth {
            token: Some(std::sync::Arc::from("0123456789abcdef0123456789abcdef")),
            cluster_secret: None,
            exempt: super::local_operator::is_self_authenticating_request,
            allowed_origins: Vec::new(),
            allowed_hosts: Vec::new(),
        };
        let app = Router::new()
            .route("/console/app-view/{name}/", any(app_view_proxy_index))
            .route("/console/app-view/{name}/{*rest}", any(app_view_proxy))
            .layer(axum::middleware::from_fn(
                super::local_operator::local_operator_guard,
            ));
        let app = nano_server_net::security::gate::apply_gate(
            app,
            std::sync::Arc::new(nano_server_net::security::gate::ChainGate {
                chain: auth.chain(),
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            axum::serve(
                nano_server_net::NoDelayListener(listener),
                app.into_make_service_with_connect_info::<nano_server_net::PeerAddr>(),
            )
            .await
            .unwrap();
        });
        port
    }

    /// Point the projects root at a fresh temp dir holding one project per
    /// entry, with the given `nano.app.json` (or none). Caller holds
    /// `projects::env_lock()`.
    fn agentic_projects_root(projects: &[(&str, Option<&str>)]) -> std::path::PathBuf {
        use std::sync::atomic::{AtomicU64, Ordering as AOrd};
        static N: AtomicU64 = AtomicU64::new(0);
        let root = std::env::temp_dir().join(format!(
            "nano-agentic-mode-{}-{}",
            std::process::id(),
            N.fetch_add(1, AOrd::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&root);
        for (name, manifest) in projects {
            let dir = root.join(name);
            std::fs::create_dir_all(&dir).unwrap();
            if let Some(m) = manifest {
                std::fs::write(dir.join("nano.app.json"), m).unwrap();
            }
        }
        unsafe {
            std::env::set_var("NANOBPMN_PROJECTS_DIR", &root);
        }
        root
    }

    /// Issue #2917 review: a remote peer may reach `/agentic` only for an app
    /// that declares SECURE mode, or with valid gateway credentials. A
    /// LOCAL-mode app is refused (even with the well-known `nano-local`
    /// token), and so is an app with no mode declaration or no manifest at
    /// all. A loopback operator still reaches a LOCAL-mode app.
    #[tokio::test]
    async fn remote_agentic_upgrade_requires_a_secure_mode_declaration() {
        let _g = glock();
        let _env = super::projects::env_lock();
        let cases = [
            ("ws_agentic_local", Some(r#"{"agentic":{"mode":"local"}}"#)),
            ("ws_agentic_undeclared", Some(r#"{"name":"x"}"#)),
            ("ws_agentic_bogus", Some(r#"{"agentic":{"mode":"SECURE"}}"#)),
            ("ws_agentic_nomanifest", None),
            // Declared SECURE, but the running app reports LOCAL (a runtime
            // override) or has no `/agentic/mode` endpoint: still refused.
            (
                "ws_agentic_override",
                Some(r#"{"agentic":{"mode":"secure"}}"#),
            ),
            (
                "ws_agentic_noreport",
                Some(r#"{"agentic":{"mode":"secure"}}"#),
            ),
            (
                "ws_agentic_badreport",
                Some(r#"{"agentic":{"mode":"secure"}}"#),
            ),
        ];
        let root = agentic_projects_root(&cases);
        let console = start_gated_console().await;
        for (name, _) in cases {
            let upstream = match name {
                "ws_agentic_override" => start_secure_agentic_upstream(Some("local")).await,
                "ws_agentic_noreport" => start_secure_agentic_upstream(None).await,
                "ws_agentic_badreport" => start_secure_agentic_upstream(Some("Secure")).await,
                _ => start_echo_upstream(None).await,
            };
            super::projects::supervisor()
                .test_force_running(name, upstream)
                .await;
            for token in ["nano-local", "app-secret"] {
                let mut r = format!(
                    "ws://127.0.0.1:{console}/console/app-view/{name}/agentic?token={token}"
                )
                .into_client_request()
                .unwrap();
                r.headers_mut()
                    .insert("x-forwarded-for", HeaderValue::from_static("203.0.113.7"));
                match tokio_tungstenite::connect_async(r).await {
                    Err(tokio_tungstenite::tungstenite::Error::Http(resp)) => {
                        assert_eq!(resp.status(), 403, "{name} {token}")
                    }
                    other => panic!(
                        "{name} {token}: expected 403, got {:?}",
                        other.map(|(_, r)| r.status())
                    ),
                }
            }
            // Valid gateway credentials allow it whatever the mode; a bad
            // credential is verified by the gateway (401), never exempted.
            for (bearer, want) in [
                ("0123456789abcdef0123456789abcdef", 101u16),
                ("ffffffffffffffffffffffffffffffff", 401),
            ] {
                let mut r = format!(
                    "ws://127.0.0.1:{console}/console/app-view/{name}/agentic?token=nano-local"
                )
                .into_client_request()
                .unwrap();
                r.headers_mut()
                    .insert("x-forwarded-for", HeaderValue::from_static("203.0.113.7"));
                r.headers_mut().insert(
                    "authorization",
                    HeaderValue::from_str(&format!("Bearer {bearer}")).unwrap(),
                );
                let got = match tokio_tungstenite::connect_async(r).await {
                    Ok((mut ws, resp)) => {
                        let _ = ws.close(None).await;
                        resp.status().as_u16()
                    }
                    Err(tokio_tungstenite::tungstenite::Error::Http(resp)) => {
                        resp.status().as_u16()
                    }
                    Err(e) => panic!("{name} bearer: {e}"),
                };
                assert_eq!(got, want, "{name} bearer {bearer}");
            }
            super::projects::supervisor().test_force_stopped(name).await;
        }
        // The loopback operator is unaffected by the remote-only rule.
        let name = "ws_agentic_local";
        let upstream = start_echo_upstream(None).await;
        super::projects::supervisor()
            .test_force_running(name, upstream)
            .await;
        let (mut ws, resp) = connect(console, name, "agentic", &[]).await.unwrap();
        assert_eq!(resp.status(), 101);
        let _ = ws.close(None).await;
        super::projects::supervisor().test_force_stopped(name).await;
        let _ = std::fs::remove_dir_all(root);
    }

    /// Issue #2917: a SECURE verdict binds to the run that gave it. If the app
    /// restarts during the mode probe, or between the probe and the upstream
    /// handshake, the new run (which may be in LOCAL mode) is refused: 403.
    #[tokio::test]
    async fn remote_agentic_upgrade_is_refused_when_the_app_restarts_after_the_probe() {
        let _g = glock();
        let _env = super::projects::env_lock();
        for (name, at) in [
            ("ws_agentic_restart_probe", RestartAt::ModeProbe),
            ("ws_agentic_restart_upgrade", RestartAt::Upgrade),
        ] {
            let _root = agentic_projects_root(&[(name, Some(r#"{"agentic":{"mode":"secure"}}"#))]);
            let upstream =
                start_secure_agentic_upstream_with(Some("secure"), Some((name, at))).await;
            super::projects::supervisor()
                .test_force_running(name, upstream)
                .await;
            let console = start_gated_console().await;
            let mut r = format!(
                "ws://127.0.0.1:{console}/console/app-view/{name}/agentic?token=app-secret"
            )
            .into_client_request()
            .unwrap();
            r.headers_mut()
                .insert("x-forwarded-for", HeaderValue::from_static("203.0.113.7"));
            match tokio_tungstenite::connect_async(r).await {
                Err(tokio_tungstenite::tungstenite::Error::Http(resp)) => {
                    assert_eq!(resp.status(), 403, "{name}")
                }
                other => panic!(
                    "{name}: expected 403, got {:?}",
                    other.map(|(_, r)| r.status())
                ),
            }
            super::projects::supervisor().test_force_stopped(name).await;
        }
    }

    /// Issue #2917 end to end: a remote peer (marked by a forwarding header,
    /// as through a reverse proxy) reaches an app's `/agentic` WebSocket
    /// without gateway credentials, and the app authenticates it: the right
    /// token is held open, a wrong one gets 4401 from the app. Any other app
    /// path without gateway auth still gets 401.
    #[tokio::test]
    async fn remote_agentic_upgrade_is_authenticated_by_the_app_not_the_gateway() {
        let _g = glock();
        let _env = super::projects::env_lock();
        let name = "ws_remote_agentic";
        let _root = agentic_projects_root(&[(name, Some(r#"{"agentic":{"mode":"secure"}}"#))]);
        let upstream = start_secure_agentic_upstream(Some("secure")).await;
        super::projects::supervisor()
            .test_force_running(name, upstream)
            .await;
        let console = start_gated_console().await;
        let remote_request = |path: &str| {
            let mut r = format!("ws://127.0.0.1:{console}/console/app-view/{name}/{path}")
                .into_client_request()
                .unwrap();
            r.headers_mut()
                .insert("x-forwarded-for", HeaderValue::from_static("203.0.113.7"));
            r
        };

        // Right app secret: 101, held open, frames round-trip.
        let (mut ws, resp) =
            tokio_tungstenite::connect_async(remote_request("agentic?token=app-secret"))
                .await
                .expect("remote agentic upgrade should pass the gateway");
        assert_eq!(resp.status(), 101);
        ws.send(WsMessage::text("ping")).await.unwrap();
        let echoed = tokio::time::timeout(std::time::Duration::from_secs(5), ws.next())
            .await
            .expect("held open")
            .expect("frame")
            .expect("ok");
        assert_eq!(echoed, WsMessage::text("ping"));
        let _ = ws.close(None).await;

        // Wrong token: the gateway lets it through, the app closes with 4401.
        let (mut ws, resp) =
            tokio_tungstenite::connect_async(remote_request("agentic?token=wrong"))
                .await
                .expect("the app, not the gateway, decides");
        assert_eq!(resp.status(), 101);
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), ws.next())
            .await
            .expect("app closes")
            .expect("frame")
            .expect("ok");
        match frame {
            WsMessage::Close(Some(cf)) => assert_eq!(u16::from(cf.code), 4401),
            other => panic!("expected a 4401 close, got {other:?}"),
        }

        // No gateway auth on any other app path: 401.
        for path in ["app/api/state", "agentic/x", "agentic/../app/api/x"] {
            match tokio_tungstenite::connect_async(remote_request(path)).await {
                Err(tokio_tungstenite::tungstenite::Error::Http(r)) => {
                    assert_eq!(r.status(), 401, "{path}")
                }
                other => panic!(
                    "{path}: expected 401, got {:?}",
                    other.map(|(_, r)| r.status())
                ),
            }
        }
        super::projects::supervisor().test_force_stopped(name).await;
        let _ = std::fs::remove_dir_all(_root);
    }

    #[tokio::test]
    async fn upgrade_happy_path_round_trips_frames_and_negotiates_subprotocol() {
        let _g = glock();
        let name = "ws_happy";
        let upstream = start_echo_upstream(None).await;
        super::projects::supervisor()
            .test_force_running(name, upstream)
            .await;
        let console = start_console().await;

        let (mut ws, resp) = connect(console, name, "agentic", &["v1.nano", "other"])
            .await
            .expect("handshake should succeed");
        // The app-selected subprotocol is echoed back to the browser.
        assert_eq!(
            resp.headers()
                .get("sec-websocket-protocol")
                .and_then(|v| v.to_str().ok()),
            Some("v1.nano"),
        );

        // Text round-trips.
        ws.send(WsMessage::text("ping")).await.unwrap();
        match ws.next().await {
            Some(Ok(WsMessage::Text(t))) => assert_eq!(t.as_str(), "ping"),
            other => panic!("expected echoed text, got {other:?}"),
        }
        // Binary round-trips.
        ws.send(WsMessage::binary(vec![1u8, 2, 3])).await.unwrap();
        match ws.next().await {
            Some(Ok(WsMessage::Binary(b))) => assert_eq!(&b[..], &[1, 2, 3]),
            other => panic!("expected echoed binary, got {other:?}"),
        }

        super::projects::supervisor().test_force_stopped(name).await;
    }

    /// #2706: a tunnel opened with a console session closes both sides when
    /// that session is logged out, instead of outliving it.
    #[tokio::test]
    async fn logout_closes_a_session_bound_tunnel() {
        use nano_server_net::security::session::{SESSION_RECHECK, SessionHandle, SessionStore};
        let _g = glock();
        let name = "ws_logout";
        let (tx, mut rx) = mpsc::unbounded_channel();
        let upstream = start_echo_upstream(Some(tx)).await;
        super::projects::supervisor()
            .test_force_running(name, upstream)
            .await;
        let store = std::sync::Arc::new(SessionStore::new(std::time::Duration::from_secs(600)));
        let alice = nano_server_net::security::Principal::new(
            "alice",
            nano_server_net::security::PrincipalKind::User,
            "basic",
        );
        let n = store.create(alice, None).unwrap();
        let handle = SessionHandle::capture(store.clone(), &n.id).unwrap();
        let app = Router::new()
            .route("/console/app-view/{name}/{*rest}", any(app_view_proxy))
            .layer(axum::Extension(handle));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let console = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            axum::serve(
                nano_server_net::NoDelayListener(listener),
                app.into_make_service_with_connect_info::<nano_server_net::PeerAddr>(),
            )
            .await
            .unwrap();
        });

        let (mut ws, _) = connect(console, name, "agentic", &[]).await.unwrap();
        ws.send(WsMessage::text("ping")).await.unwrap();
        assert!(matches!(ws.next().await, Some(Ok(WsMessage::Text(_)))));
        store.remove(&n.id);
        let closed = tokio::time::timeout(SESSION_RECHECK * 3, async {
            loop {
                match ws.next().await {
                    Some(Ok(WsMessage::Close(frame))) => break frame.map(|f| f.reason.to_string()),
                    None | Some(Err(_)) => break None,
                    Some(Ok(_)) => {}
                }
            }
        })
        .await;
        assert_eq!(
            closed.ok().flatten().as_deref(),
            Some("console session ended"),
            "logout must close the browser socket"
        );
        assert!(
            tokio::time::timeout(SESSION_RECHECK, rx.recv())
                .await
                .is_ok(),
            "and the upstream app's"
        );

        super::projects::supervisor().test_force_stopped(name).await;
    }

    #[tokio::test]
    async fn upstream_close_reaches_the_browser() {
        let _g = glock();
        let name = "ws_upclose";
        let upstream = start_closing_upstream().await;
        super::projects::supervisor()
            .test_force_running(name, upstream)
            .await;
        let console = start_console().await;

        let (mut ws, _) = connect(console, name, "agentic", &[]).await.unwrap();
        // First the data frame, then a clean close propagated from upstream.
        assert!(matches!(ws.next().await, Some(Ok(WsMessage::Text(_)))));
        let mut saw_close = matches!(ws.next().await, Some(Ok(WsMessage::Close(_))) | None);
        if !saw_close {
            saw_close = matches!(ws.next().await, Some(Ok(WsMessage::Close(_))) | None);
        }
        assert!(saw_close, "upstream close should reach the browser");

        super::projects::supervisor().test_force_stopped(name).await;
    }

    #[tokio::test]
    async fn browser_close_reaches_the_upstream() {
        let _g = glock();
        let name = "ws_downclose";
        let (tx, mut rx) = mpsc::unbounded_channel();
        let upstream = start_echo_upstream(Some(tx)).await;
        super::projects::supervisor()
            .test_force_running(name, upstream)
            .await;
        let console = start_console().await;

        let (mut ws, _) = connect(console, name, "agentic", &[]).await.unwrap();
        ws.send(WsMessage::Close(None)).await.unwrap();
        // Drain so the close handshake completes.
        while ws.next().await.transpose().ok().flatten().is_some() {}

        let observed = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .ok()
            .flatten();
        assert!(
            observed.is_some(),
            "browser close should reach the upstream"
        );

        super::projects::supervisor().test_force_stopped(name).await;
    }

    #[tokio::test]
    async fn forwards_end_to_end_auth_headers_upstream() {
        let _g = glock();
        let name = "ws_auth";
        let (tx, mut rx) = mpsc::unbounded_channel();
        let upstream = start_auth_capturing_upstream(tx).await;
        super::projects::supervisor()
            .test_force_running(name, upstream)
            .await;
        let console = start_console().await;

        // A real browser sends `Cookie` automatically and cannot set
        // `Authorization` on a WS handshake; tungstenite lets us set both so we
        // can assert the tunnel forwards whatever end-to-end auth arrived.
        let url = format!("ws://127.0.0.1:{console}/console/app-view/{name}/agentic");
        let mut request = url.into_client_request().unwrap();
        // The gateway's own cookies (#2706: the console session and the login
        // binding) are a gateway credential and never reach the app.
        request.headers_mut().insert(
            "cookie",
            HeaderValue::from_static(
                "__Host-nano_session=sid; session=abc123; __Host-nano_login=bind",
            ),
        );
        request
            .headers_mut()
            .insert("authorization", HeaderValue::from_static("Bearer tok-42"));
        let (_ws, _resp) = tokio_tungstenite::connect_async(request)
            .await
            .expect("handshake should succeed");

        let (cookie, authorization, _prefixes) =
            tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
                .await
                .ok()
                .flatten()
                .expect("upstream should observe the handshake");
        assert_eq!(cookie.as_deref(), Some("session=abc123"));
        assert_eq!(authorization.as_deref(), Some("Bearer tok-42"));

        super::projects::supervisor().test_force_stopped(name).await;
    }

    /// #2706: the HTTP app-view proxy forwards app cookies but never the
    /// gateway's console session or login-binding cookie.
    #[tokio::test]
    async fn http_proxy_strips_gateway_cookies() {
        let _g = glock();
        let name = "http_cookie_strip";
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 8192];
            let mut head = Vec::new();
            while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                let n = sock.read(&mut buf).await.unwrap();
                if n == 0 {
                    break;
                }
                head.extend_from_slice(&buf[..n]);
            }
            sock.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}")
                .await
                .unwrap();
            String::from_utf8_lossy(&head).to_lowercase()
        });
        super::projects::supervisor()
            .test_force_running(name, port)
            .await;
        let console = start_console().await;
        let resp = nano_tls::reqwest_client_builder()
            .no_proxy()
            .build()
            .unwrap()
            .get(format!(
                "http://127.0.0.1:{console}/console/app-view/{name}/x"
            ))
            .header(
                "cookie",
                "__Host-nano_session=sid; app=1; __Host-nano_login=bind",
            )
            .header("cookie", "other=2")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status().as_u16(), 200);
        let head = server.await.unwrap();
        assert!(head.contains("cookie: app=1; other=2"), "{head}");
        assert!(!head.contains("nano_session"), "{head}");
        assert!(!head.contains("nano_login"), "{head}");
        super::projects::supervisor().test_force_stopped(name).await;
    }

    // Issue #1038: the WS tunnel sets X-Forwarded-Prefix to the public mount
    // and never forwards a client-supplied value.
    #[tokio::test]
    async fn ws_sets_forwarded_prefix_replacing_client_value() {
        let _g = glock();
        let name = "ws_prefix";
        let (tx, mut rx) = mpsc::unbounded_channel();
        let upstream = start_auth_capturing_upstream(tx).await;
        super::projects::supervisor()
            .test_force_running(name, upstream)
            .await;
        let console = start_console().await;

        let url = format!("ws://127.0.0.1:{console}/console/app-view/{name}/agentic");
        let mut request = url.into_client_request().unwrap();
        request
            .headers_mut()
            .insert("x-forwarded-prefix", HeaderValue::from_static("/evil"));
        let (_ws, _resp) = tokio_tungstenite::connect_async(request)
            .await
            .expect("handshake should succeed");

        let (_, _, prefixes) = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
            .await
            .ok()
            .flatten()
            .expect("upstream should observe the handshake");
        assert_eq!(prefixes, vec![format!("/console/app-view/{name}")]);

        super::projects::supervisor().test_force_stopped(name).await;
    }

    #[tokio::test]
    async fn upgrade_path_503_when_app_not_running() {
        let _g = glock();
        let console = start_console().await;
        // A name that was never marked running resolves to not-running → 503.
        match connect(console, "ws_stopped", "agentic", &[]).await {
            Err(tokio_tungstenite::tungstenite::Error::Http(resp)) => {
                assert_eq!(resp.status().as_u16(), 503);
            }
            other => panic!("expected 503 Http error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn upgrade_path_404_when_app_is_headless() {
        let _g = glock();
        let name = "ws_headless";
        // Running, but no reachable UI port (detected port 0) → headless → 404.
        super::projects::supervisor()
            .test_force_running(name, 0)
            .await;
        let console = start_console().await;
        match connect(console, name, "agentic", &[]).await {
            Err(tokio_tungstenite::tungstenite::Error::Http(resp)) => {
                assert_eq!(resp.status().as_u16(), 404);
            }
            other => panic!("expected 404 Http error, got {other:?}"),
        }
        super::projects::supervisor().test_force_stopped(name).await;
    }

    #[tokio::test]
    async fn upgrade_path_400_on_unsafe_name() {
        let _g = glock();
        let console = start_console().await;
        // `%24bad` decodes to `$bad`, which `is_safe_name` rejects → 400.
        match connect(console, "%24bad", "agentic", &[]).await {
            Err(tokio_tungstenite::tungstenite::Error::Http(resp)) => {
                assert_eq!(resp.status().as_u16(), 400);
            }
            other => panic!("expected 400 Http error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn non_websocket_upgrade_token_still_501() {
        let _g = glock();
        let name = "ws_h2c";
        // Running with a real port so the 501 is decided by the upgrade token,
        // not by a guard firing first.
        let upstream = start_echo_upstream(None).await;
        super::projects::supervisor()
            .test_force_running(name, upstream)
            .await;
        let console = start_console().await;

        // Raw HTTP GET with `Upgrade: h2c` — a non-WebSocket upgrade.
        let raw = tokio::net::TcpStream::connect(("127.0.0.1", console))
            .await
            .unwrap();
        let (mut rd, mut wr) = raw.into_split();
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let req = format!(
            "GET /console/app-view/{name}/agentic HTTP/1.1\r\n\
             Host: 127.0.0.1\r\n\
             Connection: Upgrade\r\n\
             Upgrade: h2c\r\n\
             \r\n"
        );
        wr.write_all(req.as_bytes()).await.unwrap();
        let mut buf = Vec::new();
        // Read the status line + headers.
        let mut tmp = [0u8; 1024];
        loop {
            let n = rd.read(&mut tmp).await.unwrap();
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&tmp[..n]);
            if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                break;
            }
        }
        let head = String::from_utf8_lossy(&buf);
        assert!(
            head.starts_with("HTTP/1.1 501"),
            "non-WebSocket Upgrade must still 501, got: {head:?}"
        );

        super::projects::supervisor().test_force_stopped(name).await;
    }

    #[tokio::test]
    async fn malformed_websocket_handshake_is_400() {
        let _g = glock();
        let name = "ws_malformed";
        // Real port so the status is decided by the (malformed) handshake, not
        // by a guard firing first.
        let upstream = start_echo_upstream(None).await;
        super::projects::supervisor()
            .test_force_running(name, upstream)
            .await;
        let console = start_console().await;

        // `Upgrade: websocket` but WITHOUT the mandatory `Sec-WebSocket-Key` /
        // `Sec-WebSocket-Version` headers → `WebSocketUpgrade` extraction fails,
        // so this is a malformed WS handshake, which must be a 400 (client
        // error) rather than a 501 (non-WS upgrade token).
        let raw = tokio::net::TcpStream::connect(("127.0.0.1", console))
            .await
            .unwrap();
        let (mut rd, mut wr) = raw.into_split();
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let req = format!(
            "GET /console/app-view/{name}/agentic HTTP/1.1\r\n\
             Host: 127.0.0.1\r\n\
             Connection: Upgrade\r\n\
             Upgrade: websocket\r\n\
             \r\n"
        );
        wr.write_all(req.as_bytes()).await.unwrap();
        let mut buf = Vec::new();
        let mut tmp = [0u8; 1024];
        loop {
            let n = rd.read(&mut tmp).await.unwrap();
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&tmp[..n]);
            if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                break;
            }
        }
        let head = String::from_utf8_lossy(&buf);
        assert!(
            head.starts_with("HTTP/1.1 400"),
            "malformed WebSocket handshake must be 400, got: {head:?}"
        );

        super::projects::supervisor().test_force_stopped(name).await;
    }

    // ---- Issue #1038: X-Forwarded-Prefix on the upstream request ----

    #[tokio::test]
    async fn app_view_http_sets_forwarded_prefix_replacing_client_value() {
        let _g = glock();
        let name = "fwd_prefix";
        let console = start_console().await;
        // Mock upstream echoing every x-forwarded-prefix value it received.
        let up = Router::new().route(
            "/{*rest}",
            any(|h: axum::http::HeaderMap| async move {
                h.get_all("x-forwarded-prefix")
                    .iter()
                    .map(|v| v.to_str().unwrap_or("?").to_owned())
                    .collect::<Vec<_>>()
                    .join("|")
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let up_port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            axum::serve(listener, up).await.unwrap();
        });
        super::projects::supervisor()
            .test_force_running(name, up_port)
            .await;
        let body = nano_tls::reqwest_client()
            .get(format!(
                "http://127.0.0.1:{console}/console/app-view/{name}/api/x"
            ))
            .header("x-forwarded-prefix", "/evil")
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert_eq!(body, format!("/console/app-view/{name}"));
        super::projects::supervisor().test_force_stopped(name).await;
    }

    // ---- Issue #2299: the proxies must never reach this server itself ----

    #[tokio::test]
    async fn app_view_http_refuses_self_target() {
        let _g = glock();
        let name = "self_http";
        let console = start_console().await;
        super::local_operator::register_self_port(console);
        super::projects::supervisor()
            .test_force_running(name, console)
            .await;
        let resp = nano_tls::reqwest_client()
            .get(format!(
                "http://127.0.0.1:{console}/console/app-view/{name}/"
            ))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn app_view_ws_refuses_self_target() {
        let _g = glock();
        let name = "self_ws";
        let console = start_console().await;
        super::local_operator::register_self_port(console);
        super::projects::supervisor()
            .test_force_running(name, console)
            .await;
        match connect(console, name, "agentic", &[]).await {
            Err(tokio_tungstenite::tungstenite::Error::Http(resp)) => {
                assert_eq!(resp.status(), 403);
            }
            other => panic!("expected a 403 handshake refusal, got {:?}", other.is_ok()),
        }
    }

    #[tokio::test]
    async fn gateway_proxy_refuses_self_target_and_marks_requests() {
        let app = Router::new().route(
            "/console/api/gateway-proxy/{*path}",
            any(super::gateway_proxy),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        super::local_operator::register_self_port(port);
        let client = nano_tls::reqwest_client_builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        for target in [
            format!("http://127.0.0.1:{port}"),
            format!("http://localhost:{port}"),
            format!("http://[::1]:{port}"),
            format!("http://0.0.0.0:{port}"),
        ] {
            let resp = client
                .get(format!(
                    "http://127.0.0.1:{port}/console/api/gateway-proxy/v2/topology"
                ))
                .header("x-gateway-target", &target)
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), reqwest::StatusCode::FORBIDDEN, "{target}");
        }

        // A non-loopback, non-allowlisted target is refused.
        let resp = client
            .get(format!(
                "http://127.0.0.1:{port}/console/api/gateway-proxy/v2/topology"
            ))
            .header("x-gateway-target", "http://203.0.113.9:8080")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::FORBIDDEN);

        // A loopback upstream receives the proxied marker, and redirects are
        // returned rather than followed.
        let (tx, mut rx) = mpsc::unbounded_channel();
        let upstream = Router::new().route(
            "/{*p}",
            any(move |headers: axum::http::HeaderMap| {
                let tx = tx.clone();
                async move {
                    let _ = tx.send(headers.contains_key(super::local_operator::PROXIED_HEADER));
                    (
                        axum::http::StatusCode::FOUND,
                        [(axum::http::header::LOCATION, "/elsewhere")],
                    )
                }
            }),
        );
        let ul = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let uport = ul.local_addr().unwrap().port();
        tokio::spawn(async move {
            axum::serve(ul, upstream).await.unwrap();
        });
        let resp = client
            .get(format!(
                "http://127.0.0.1:{port}/console/api/gateway-proxy/v2/topology"
            ))
            .header("x-gateway-target", format!("http://127.0.0.1:{uport}"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::FOUND);
        assert_eq!(
            resp.headers().get(reqwest::header::LOCATION).unwrap(),
            "/console/api/gateway-proxy/elsewhere"
        );
        assert_eq!(rx.recv().await, Some(true));
    }

    #[test]
    fn gateway_proxy_location_rewrite() {
        let u = |s: &str| reqwest::Url::parse(s).unwrap();
        let rw = |loc: &str, target: &str| {
            let t = u(target);
            let req = t
                .join(&format!("{}/v2/topology", t.path().trim_end_matches('/')))
                .unwrap();
            super::gateway_proxy_rewrite_location(loc, &req, &t)
        };
        let t = "http://127.0.0.1:8080";
        assert_eq!(
            rw("/v2/x?a=1", t).unwrap(),
            "/console/api/gateway-proxy/v2/x?a=1"
        );
        assert_eq!(
            rw("other", t).unwrap(),
            "/console/api/gateway-proxy/v2/other"
        );
        assert_eq!(
            rw("http://127.0.0.1:8080/v2/y", t).unwrap(),
            "/console/api/gateway-proxy/v2/y"
        );
        assert_eq!(
            rw("https://idp.example/login", t).unwrap(),
            "https://idp.example/login"
        );
        // A base-path target: in-base maps through, outside stays absolute.
        let t = "http://127.0.0.1:8080/api";
        assert_eq!(
            rw("/api/v2/z", t).unwrap(),
            "/console/api/gateway-proxy/v2/z"
        );
        assert_eq!(rw("/apix", t).unwrap(), "http://127.0.0.1:8080/apix");
    }

    #[test]
    fn gateway_proxy_allowlist() {
        let u = |s: &str| reqwest::Url::parse(s).unwrap();
        assert!(super::gateway_proxy_target_allowed(
            &u("http://localhost:8088"),
            ""
        ));
        assert!(super::gateway_proxy_target_allowed(
            &u("http://127.0.0.1:26500"),
            ""
        ));
        assert!(!super::gateway_proxy_target_allowed(
            &u("http://10.0.0.5:8080"),
            ""
        ));
        assert!(!super::gateway_proxy_target_allowed(
            &u("http://169.254.169.254"),
            ""
        ));
        assert!(super::gateway_proxy_target_allowed(
            &u("https://c8.example:443"),
            "http://other, https://c8.example"
        ));
    }
}

#[cfg(test)]
mod app_view_icon_tests {
    use std::path::Path;

    use super::{app_view_icon_content_type, app_view_icon_is_asset};

    #[test]
    fn asset_paths_vs_bundled_glyph_names() {
        // Asset paths: a separator or a file extension.
        for icon in [
            "assets/icon.svg",
            "icon.png",
            "brand/logo.webp",
            "a/b/c.ico",
        ] {
            assert!(app_view_icon_is_asset(icon), "{icon} should be an asset");
        }
        // Bundled glyph names: a bare token, no separator, no extension.
        for icon in ["workers", "docs", "explorer", "appDefault"] {
            assert!(!app_view_icon_is_asset(icon), "{icon} should be a glyph");
        }
        // Dotfiles have no extension (matches JS + Rust `Path::extension`): a
        // bare ".svg" is not treated as an asset, so client and server agree.
        assert!(
            !app_view_icon_is_asset(".svg"),
            ".svg is a dotfile, not an asset"
        );
    }

    #[test]
    fn only_allow_listed_image_types_resolve_a_content_type() {
        assert_eq!(
            app_view_icon_content_type(Path::new("a/icon.svg")),
            Some("image/svg+xml")
        );
        assert_eq!(
            app_view_icon_content_type(Path::new("ICON.PNG")),
            Some("image/png")
        );
        assert_eq!(
            app_view_icon_content_type(Path::new("logo.jpeg")),
            Some("image/jpeg")
        );
        // Non-image / dangerous extensions are refused (no content-type ⇒ 404),
        // so this route can never be used to exfiltrate a project's source.
        for p in ["worker.ts", "app.db", "secret.env", "noext", "icon.html"] {
            assert_eq!(app_view_icon_content_type(Path::new(p)), None, "{p}");
        }
    }
}

/// Maps a refused file-API path to its HTTP error (#3085).
fn file_api_path_error(e: projects::FileApiPathError) -> (StatusCode, String) {
    match e {
        projects::FileApiPathError::Invalid => {
            (StatusCode::BAD_REQUEST, "invalid path".to_string())
        }
        projects::FileApiPathError::ConfigFile => (
            StatusCode::FORBIDDEN,
            format!(
                "{} is managed through the project config API \
                 (/console/api/projects/{{name}}/config), not the file API",
                projects::CONFIG_FILE
            ),
        ),
    }
}

pub fn project_file_save(name: &str, rel: &str, body: &str) -> ApiResult {
    let path = projects::file_api_path(name, rel).map_err(file_api_path_error)?;
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    match std::fs::write(&path, body) {
        Ok(()) => {
            // Saving the manifest can repoint the project's default datasource
            // (`data.default` / `data.sources`), swapping the DB out from under
            // the memoised "inbox ensured" marker (#1340). Drop it so the next
            // `ensure_inbox` re-creates `trigger_inbox` on the fresh datasource
            // instead of skipping the `CREATE` and failing on a missing table.
            // Compare the RESOLVED path, not the raw `rel`: `safe_project_path`
            // normalises `rel` (e.g. trims leading `/`), so `/nano.app.json`
            // writes the manifest while a raw `rel == "nano.app.json"` check
            // would not fire — leaving the stale memo in place.
            let is_manifest =
                projects::project_dir(name).is_some_and(|dir| path == dir.join("nano.app.json"));
            if is_manifest {
                triggers::forget_inbox(name);
            }
            Ok(serde_json::Value::Null)
        }
        Err(e) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("could not save file: {e}"),
        )),
    }
}

/// `POST /console/api/projects/{name}/file` — create an empty file or a folder.
pub fn project_path_create(name: &str, rel: &str, dir: bool) -> ApiResult {
    let path = projects::file_api_path(name, rel).map_err(file_api_path_error)?;
    if path.exists() {
        return Err((StatusCode::CONFLICT, "that path already exists".to_string()));
    }
    let res = if dir {
        std::fs::create_dir_all(&path)
    } else {
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        // Seed a valid minimal document for known resource kinds so the file is
        // deployable/openable immediately; unknown kinds (source files) stay
        // empty as before.
        let content = projects::starter_file_content(rel).unwrap_or_default();
        std::fs::write(&path, content)
    };
    match res {
        Ok(()) => Ok(serde_json::Value::Null),
        Err(e) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("could not create: {e}"),
        )),
    }
}

#[cfg(test)]
mod inbox_memo_invalidation_tests {
    //! Regression tests for the trigger-inbox memo (#1340): the memo is keyed by
    //! project *name*, but a name does not identify a stable datasource — rename
    //! and datasource-reconfig swap the DB under a reused name. Every lifecycle
    //! transition that changes the datasource must invalidate the memo, or a
    //! fresh datasource skips the `CREATE` and fails on a missing
    //! `trigger_inbox` table.
    use super::*;

    fn temp_root() -> std::path::PathBuf {
        use std::sync::atomic::{AtomicU64, Ordering as AOrd};
        static N: AtomicU64 = AtomicU64::new(0);
        let p = std::env::temp_dir().join(format!(
            "nano-lib-inbox-{}-{}",
            std::process::id(),
            N.fetch_add(1, AOrd::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        unsafe {
            std::env::set_var("NANOBPMN_PROJECTS_DIR", &p);
        }
        p
    }

    /// Seeds project `name` with secret-named, URL-credential and plain env
    /// entries in both the project `env` and a run config's `env` (#3085).
    fn seed_secret_env(name: &str) {
        projects::create_project(name, "", "starter").unwrap();
        let mut cfg = projects::read_config(name).unwrap();
        cfg.env = [
            ("NANO_AGENTIC_SECRET", "s3cr3t-agentic"),
            ("GATEWAY_URL", "https://bob:hunter2pw@gw.test/x"),
            ("PLAIN", "plain-value"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        cfg.toolchain = Some(
            serde_json::from_value(serde_json::json!({
                "run": [], "compile": [],
                "runConfigs": [{
                    "id": "rc1", "label": "RC",
                    "env": { "API_TOKEN": "rc-tok-value", "RC_PLAIN": "rc-plain" }
                }]
            }))
            .unwrap(),
        );
        projects::write_config(name, &cfg).unwrap();
    }

    const LEAKS: [&str; 3] = ["s3cr3t-agentic", "hunter2pw", "rc-tok-value"];

    fn assert_no_leak(what: &str, body: &serde_json::Value) {
        let s = body.to_string();
        for leak in LEAKS {
            assert!(!s.contains(leak), "{what} leaks {leak}: {s}");
        }
        assert!(!s.contains("bob:"), "{what} leaks URL userinfo: {s}");
    }

    #[allow(clippy::await_holding_lock)]
    #[tokio::test]
    async fn project_config_echo_sites_redact_env_secrets() {
        let _g = projects::env_lock();
        let _root = temp_root();
        seed_secret_env("sec");

        let got = project_config_get("sec").unwrap();
        assert_no_leak("GET config", &got);
        assert_eq!(got["env"]["NANO_AGENTIC_SECRET"], "***");
        assert_eq!(got["env"]["PLAIN"], "plain-value", "non-secret verbatim");
        assert_eq!(
            got["toolchain"]["runConfigs"][0]["env"]["RC_PLAIN"],
            "rc-plain"
        );

        assert_no_leak("project detail", &project_detail("sec").await.unwrap());
        assert_no_leak("run-configs", &project_run_configs_list("sec").unwrap());

        // GET → PUT round trip: the response is redacted and disk keeps secrets.
        let cfg: projects::ProjectConfig = serde_json::from_value(got).unwrap();
        assert_no_leak("PUT config", &project_config_put("sec", cfg).unwrap());
        let disk = projects::read_config("sec").unwrap();
        assert_eq!(disk.env["NANO_AGENTIC_SECRET"], "s3cr3t-agentic");
        assert_eq!(disk.env["GATEWAY_URL"], "https://bob:hunter2pw@gw.test/x");
        assert_eq!(disk.env["PLAIN"], "plain-value");
        let rc = &disk.toolchain.as_ref().unwrap().run_configs[0];
        assert_eq!(rc.env["API_TOKEN"], "rc-tok-value");

        // A new value replaces; a missing key deletes; a placeholder for an
        // unknown key is not stored.
        let mut cfg: projects::ProjectConfig =
            serde_json::from_value(project_config_get("sec").unwrap()).unwrap();
        cfg.env
            .insert("NANO_AGENTIC_SECRET".into(), "rotated".into());
        cfg.env.remove("PLAIN");
        cfg.env.insert("NEW_SECRET".into(), "***".into());
        project_config_put("sec", cfg).unwrap();
        let disk = projects::read_config("sec").unwrap();
        assert_eq!(disk.env["NANO_AGENTIC_SECRET"], "rotated");
        assert!(!disk.env.contains_key("PLAIN"));
        assert!(!disk.env.contains_key("NEW_SECRET"));

        // The export download ships the redacted config too.
        let zip = projects::export_zip("sec", projects::ExportOptions::default()).unwrap();
        let zip = String::from_utf8_lossy(&zip);
        assert!(!zip.contains("rotated") && !zip.contains("hunter2pw"));
    }

    #[test]
    fn file_api_refuses_the_project_config_file() {
        let _g = projects::env_lock();
        let _root = temp_root();
        seed_secret_env("fapi");
        for rel in [
            "nanobpm.project.json",
            "/nanobpm.project.json",
            "NANOBPM.project.JSON",
        ] {
            assert_eq!(
                project_file_save("fapi", rel, "{}").unwrap_err().0,
                StatusCode::FORBIDDEN,
                "{rel}"
            );
            assert_eq!(
                project_path_delete("fapi", rel).unwrap_err().0,
                StatusCode::FORBIDDEN
            );
            assert_eq!(
                project_path_create("fapi", rel, false).unwrap_err().0,
                StatusCode::FORBIDDEN
            );
        }
        assert_eq!(
            projects::read_config("fapi").unwrap().env["NANO_AGENTIC_SECRET"],
            "s3cr3t-agentic",
            "the refused writes left the config intact"
        );
        // Other files still work.
        project_file_save("fapi", "README.md", "hi").unwrap();
    }

    /// #3085: an in-project symlink alias (file or directory) of the config
    /// resolves to the config file and is refused like the real name.
    #[cfg(unix)]
    #[test]
    fn file_api_refuses_symlink_aliases_of_the_project_config() {
        let _g = projects::env_lock();
        let _root = temp_root();
        seed_secret_env("falias");
        let dir = projects::project_dir("falias").unwrap();
        std::os::unix::fs::symlink(dir.join(projects::CONFIG_FILE), dir.join("alias.json"))
            .unwrap();
        std::os::unix::fs::symlink(&dir, dir.join("d")).unwrap();
        for rel in [
            "alias.json",
            "d/nanobpm.project.json",
            "d/NANOBPM.project.JSON",
        ] {
            assert_eq!(
                projects::file_api_path("falias", rel),
                Err(projects::FileApiPathError::ConfigFile),
                "{rel}"
            );
            assert_eq!(
                project_file_save("falias", rel, "{}").unwrap_err().0,
                StatusCode::FORBIDDEN,
                "{rel}"
            );
        }
        assert_eq!(
            projects::read_config("falias").unwrap().env["NANO_AGENTIC_SECRET"],
            "s3cr3t-agentic"
        );
        project_file_save("falias", "d/README.md", "ok").unwrap();
    }

    /// #3085: a config stored under different casing (case-insensitive
    /// filesystems) is still redacted in the ZIP export.
    #[test]
    fn export_redacts_differently_cased_config_entry() {
        let mut entries = vec![(
            "ecase/NANOBPM.project.JSON".to_string(),
            b"{\"env\":{\"NANO_AGENTIC_SECRET\":\"plain\"}}".to_vec(),
        )];
        projects::redact_exported_config_for_test("ecase", &mut entries);
        assert!(!String::from_utf8_lossy(&entries[0].1).contains("plain"));
    }

    /// #3085: template-update checkpoint copies of the config are denied to
    /// the file API and redacted (from their own bytes) in the export.
    #[allow(clippy::await_holding_lock)]
    #[tokio::test]
    async fn checkpoint_config_copies_are_protected() {
        let _g = projects::env_lock();
        let _root = temp_root();
        seed_secret_env("fckpt");
        let dir = projects::project_dir("fckpt").unwrap();
        let ck = dir.join(".nano/checkpoints/1/nanobpm.project.json");
        std::fs::create_dir_all(ck.parent().unwrap()).unwrap();
        std::fs::copy(dir.join("nanobpm.project.json"), &ck).unwrap();
        let resp = project_file_get(
            Path("fckpt".to_string()),
            Query(FilePathQuery {
                path: ".nano/checkpoints/1/nanobpm.project.json".to_string(),
            }),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
        let mut entries = vec![(
            "fckpt/.nano/checkpoints/1/nanobpm.project.json".to_string(),
            std::fs::read(&ck).unwrap(),
        )];
        projects::redact_exported_config_for_test("fckpt", &mut entries);
        let out = String::from_utf8_lossy(&entries[0].1);
        assert!(!out.contains("s3cr3t-agentic"), "{out}");
        assert!(out.contains("NANO_AGENTIC_SECRET"), "{out}");
    }

    #[allow(clippy::await_holding_lock)]
    #[tokio::test]
    async fn file_api_read_of_project_config_is_forbidden() {
        let _g = projects::env_lock();
        let _root = temp_root();
        seed_secret_env("fget");
        let resp = project_file_get(
            Path("fget".to_string()),
            Query(FilePathQuery {
                path: "nanobpm.project.json".to_string(),
            }),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    }

    /// A client reads 404 as "the project has no such file" (the console then
    /// skips its OpenAPI check), so a file that exists but cannot be read must
    /// answer with another status. A directory stands in for the unreadable
    /// file: opening it for reading fails even for root.
    #[allow(clippy::await_holding_lock)]
    #[tokio::test]
    async fn file_api_read_answers_404_only_for_an_absent_file() {
        let _g = projects::env_lock();
        let _root = temp_root();
        projects::create_project("fread", "", "starter").unwrap();
        let dir = projects::project_dir("fread").unwrap();
        std::fs::write(dir.join("plain.txt"), "x").unwrap();
        std::fs::create_dir_all(dir.join("unreadable.json")).unwrap();
        for (path, expected) in [
            ("plain.txt", StatusCode::OK),
            ("missing.json", StatusCode::NOT_FOUND),
            ("plain.txt/child.json", StatusCode::NOT_FOUND),
            ("unreadable.json", StatusCode::INTERNAL_SERVER_ERROR),
        ] {
            let resp = project_file_get(
                Path("fread".to_string()),
                Query(FilePathQuery {
                    path: path.to_string(),
                }),
            )
            .await;
            assert_eq!(resp.status(), expected, "{path}");
        }
    }

    // Holds the std env-lock across `.await` (`project_rename` reads the
    // process-global NANOBPMN_PROJECTS_DIR): benign — the await cannot re-enter
    // this lock, and the lock exists precisely to serialize the shared env for
    // in-process `cargo test` (nextest process-isolates these tests anyway).
    #[allow(clippy::await_holding_lock)]
    #[tokio::test]
    async fn rename_invalidates_the_old_names_inbox_memo() {
        // Mutates the process-global `NANOBPMN_PROJECTS_DIR`: hold the
        // crate-wide guard for the test's full lifetime so no other suite's
        // root switch can redirect `project_dir` mid-test.
        let _g = projects::env_lock();
        let _root = temp_root();
        projects::create_project("renameme", "", "starter").unwrap();
        // Simulate a previously-ensured inbox under the old name.
        triggers::ensure_inbox_memo_for_test("renameme");
        assert!(triggers::inbox_is_memoised("renameme"));

        project_rename("renameme", "renamed").await.unwrap();
        assert!(
            !triggers::inbox_is_memoised("renameme"),
            "renaming a project drops the old name's inbox memo so a fresh \
             project reusing the name re-creates its table"
        );
    }

    #[test]
    fn saving_the_manifest_invalidates_the_inbox_memo() {
        // Mutates the process-global `NANOBPMN_PROJECTS_DIR`: hold the
        // crate-wide guard for the test's full lifetime so no other suite's
        // root switch can redirect `project_dir` mid-test.
        let _g = projects::env_lock();
        let _root = temp_root();
        projects::create_project("cfgsave", "", "starter").unwrap();
        triggers::ensure_inbox_memo_for_test("cfgsave");
        assert!(triggers::inbox_is_memoised("cfgsave"));

        // A `nano.app.json` save can repoint the default datasource.
        project_file_save("cfgsave", "nano.app.json", "{ \"data\": {} }").unwrap();
        assert!(
            !triggers::inbox_is_memoised("cfgsave"),
            "saving nano.app.json drops the inbox memo so the next ensure \
             re-creates the table on the fresh datasource"
        );

        // An unrelated file save must NOT invalidate the memo.
        triggers::ensure_inbox_memo_for_test("cfgsave");
        project_file_save("cfgsave", "README.md", "hi").unwrap();
        assert!(
            triggers::inbox_is_memoised("cfgsave"),
            "a non-manifest save leaves the inbox memo intact"
        );

        // The guard keys on the RESOLVED path, not the raw query param:
        // `safe_project_path` trims leading `/`, so these all write the same
        // manifest file and must each invalidate the memo. A raw
        // `rel == "nano.app.json"` check would miss them (adversarial finding).
        for rel in ["/nano.app.json", "//nano.app.json"] {
            triggers::ensure_inbox_memo_for_test("cfgsave");
            project_file_save("cfgsave", rel, "{ \"data\": {} }").unwrap();
            assert!(
                !triggers::inbox_is_memoised("cfgsave"),
                "saving the manifest via {rel:?} (normalised to nano.app.json) \
                 still drops the inbox memo"
            );
        }

        // A DIFFERENT file that merely ends in the manifest name is not the
        // project manifest and must NOT invalidate the memo.
        triggers::ensure_inbox_memo_for_test("cfgsave");
        project_file_save("cfgsave", "sub/nano.app.json", "{}").unwrap();
        assert!(
            triggers::inbox_is_memoised("cfgsave"),
            "a nested nano.app.json is not the project manifest: memo stays"
        );
    }
}

/// Maps a datasource gateway error to an HTTP status + message.
fn data_error(e: projects::DataError) -> (StatusCode, String) {
    use projects::DataError::*;
    match e {
        NoProject => (StatusCode::NOT_FOUND, "no such project".to_string()),
        NoRuntime => (
            StatusCode::SERVICE_UNAVAILABLE,
            "No JavaScript runtime found for the Data panel. Install Node >= 22.6 \
             (the npm launcher provides one), or from https://nodejs.org."
                .to_string(),
        ),
        // A bad SQL statement / unknown source / missing manifest is the
        // maker's input, not a server fault.
        Op(m) => (StatusCode::BAD_REQUEST, m),
        Gateway(m) => (StatusCode::INTERNAL_SERVER_ERROR, m),
        // Back-pressure (#1329): all gateway slots busy and the queue full.
        Busy(m) => (StatusCode::SERVICE_UNAVAILABLE, m),
    }
}

/// If `err` is datasource-gateway back-pressure ([`projects::DataError::Busy`]),
/// the `Retry-After` seconds to send with the `503`; `None` for every other
/// error (including the non-transient no-runtime `503`) (#1837).
pub fn data_busy_retry_after(err: &(StatusCode, String)) -> Option<i32> {
    (err.0 == StatusCode::SERVICE_UNAVAILABLE
        && err.1.starts_with(projects::DATA_GATEWAY_BUSY_PREFIX))
    .then_some(projects::DATA_GATEWAY_BUSY_RETRY_AFTER_SECS)
}

#[cfg(test)]
mod data_busy_tests {
    use super::*;

    /// #1837: the real `Busy` error (as produced by the limiter's message
    /// format) is recognized; the other 503 (no runtime) is not.
    #[test]
    fn busy_is_recognized_only_for_gateway_back_pressure() {
        let busy = data_error(projects::DataError::Busy(format!(
            "{} 1 ops running and 0 queued; retry shortly",
            projects::DATA_GATEWAY_BUSY_PREFIX
        )));
        assert_eq!(
            data_busy_retry_after(&busy),
            Some(projects::DATA_GATEWAY_BUSY_RETRY_AFTER_SECS)
        );
        assert_eq!(
            data_busy_retry_after(&data_error(projects::DataError::NoRuntime)),
            None
        );
        assert_eq!(
            data_busy_retry_after(&data_error(projects::DataError::Op("bad".into()))),
            None
        );
    }
}

/// Run one datasource op and surface it as an `ApiResult`.
async fn project_data_op(name: &str, request: serde_json::Value) -> ApiResult {
    projects::run_data_op(name, request)
        .await
        .map_err(data_error)
}

/// True if `sql` is a schema-changing (DDL) statement, so the domain types must
/// be regenerated. A cheap leading-keyword sniff — enough to avoid regenerating
/// on every row INSERT/UPDATE/DELETE while catching CREATE/ALTER/DROP TABLE.
fn sql_is_ddl(sql: &str) -> bool {
    let s = sql.trim_start().to_ascii_uppercase();
    s.starts_with("CREATE ") || s.starts_with("ALTER ") || s.starts_with("DROP ")
}

/// Which regeneration path a project takes, decided purely from its shape and
/// toolkit availability so the routing invariant is unit-testable in isolation.
#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
enum RegenPath {
    /// Urban-shaped app: `urban gen` is the sole, authoritative deriver.
    UrbanGen,
    /// Urban-shaped app whose toolkit is unavailable — skip and let the Studio
    /// surface the install prompt (#524). Crucially **not** the embedded path:
    /// ADR 0053 forbids a second deriver for an Urban app.
    SkipUrbanUnavailable,
    /// Legacy-shaped app (no `nano.app.json`): the console's embedded emitter.
    Embedded,
}

/// The ADR-0053 "one deriver" routing rule, factored out as a pure function: an
/// Urban-shaped app derives **only** through `urban gen` and never falls back to
/// the embedded emitter — regardless of toolkit availability — so the console can
/// never run a second, divergent deriver against it.
fn regen_path(is_urban: bool, urban_available: bool) -> RegenPath {
    match (is_urban, urban_available) {
        (true, true) => RegenPath::UrbanGen,
        (true, false) => RegenPath::SkipUrbanUnavailable,
        (false, _) => RegenPath::Embedded,
    }
}

/// Best-effort regeneration of a project's derived type artifacts after a
/// structural change, so typed workers track the current shape (ADR 0029 §4.1/§6).
/// The path depends on the project shape: an **Urban-shaped app** (`nano.app.json`)
/// delegates to `urban gen` (the sole, authoritative deriver of the full
/// `nano-generated/*` artifact set — no embedded fallback, #514 dry-out); a
/// legacy-shaped project regenerates `domain-rows.d.ts` from the default
/// datasource's live schema via the embedded emitter. Failure is logged, never
/// surfaced — the maker's operation already succeeded and the types are an
/// authoring-time contract only.
pub async fn regenerate_domain_types(name: &str) {
    // #514 dry-out (ADR 0052/0053/0054): an Urban-shaped app (`nano.app.json`)
    // delegates artifact generation to the shared `@nanobpm/urban` toolkit
    // (`urban gen`) — the manifest is the single contract and urban is the *one*
    // deriver. `urban gen` is **authoritative**: there is no embedded fallback,
    // because the embedded emitter writes the legacy vendored-runtime shape, so
    // falling back to it would re-introduce the very parallel implementation ADR
    // 0053 exists to eliminate (a second deriver producing a divergent artifact
    // set). Regeneration is a best-effort, authoring-time convenience (the
    // artifacts are always regenerable), so skipping on an unreachable toolkit is
    // safe — the Studio already surfaces an install prompt (#524).
    //
    // #776: resolve the toolkit availability **project-scoped** so an app whose
    // `@nanobpm/urban` lives only in its own `node_modules/.bin/urban` still
    // routes to `UrbanGen` (the host-global `urban_available()` never saw the
    // project-local install), while the ADR-0053 no-embedded-fallback routing
    // is preserved. Resolve the project directory once and reuse it for the
    // Urban-shape check and the availability probe, so we don't repeat
    // `project_dir`/`read_project_ref` I/O (or drift if the ref changes between
    // the two calls).
    let (is_urban, urban_available) = projects::project_dir(name)
        .map(|d| {
            (
                d.join("nano.app.json").is_file(),
                urban::urban_available_for(&d),
            )
        })
        .unwrap_or((false, false));
    match regen_path(is_urban, urban_available) {
        RegenPath::UrbanGen => {
            if let Err(msg) = projects::gen_via_urban(name).await {
                tracing::debug!(project = name, error = %msg, "urban gen failed");
            }
        }
        RegenPath::SkipUrbanUnavailable => {
            tracing::debug!(
                project = name,
                "urban gen skipped: urban CLI unavailable (Studio surfaces the install prompt)"
            );
        }
        // Legacy-shaped projects keep the embedded emitter until they are migrated
        // to the Urban shape (#522 follow-ups).
        RegenPath::Embedded => {
            if let Err((_, msg)) =
                project_data_op(name, serde_json::json!({ "op": "domaintypes" })).await
            {
                tracing::debug!(project = name, "domain-rows.d.ts regen skipped: {msg}");
            }
        }
    }
}

#[cfg(test)]
mod regen_path_tests {
    use super::{RegenPath, regen_path};

    /// The ADR-0053 invariant, as a truth table: an Urban-shaped app derives only
    /// through `urban gen` and **never** routes to the embedded emitter — even
    /// when the toolkit is unavailable it skips rather than falling back, so the
    /// console can never run a second deriver against an Urban app.
    #[test]
    fn urban_app_never_routes_to_embedded() {
        assert_eq!(regen_path(true, true), RegenPath::UrbanGen);
        assert_eq!(regen_path(true, false), RegenPath::SkipUrbanUnavailable);
        // The load-bearing assertion: neither Urban branch is `Embedded`.
        assert_ne!(regen_path(true, true), RegenPath::Embedded);
        assert_ne!(regen_path(true, false), RegenPath::Embedded);
    }

    /// A legacy-shaped project (no `nano.app.json`) always uses the embedded
    /// emitter, independent of whether the Urban toolkit happens to be installed.
    #[test]
    fn legacy_app_always_uses_embedded() {
        assert_eq!(regen_path(false, true), RegenPath::Embedded);
        assert_eq!(regen_path(false, false), RegenPath::Embedded);
    }
}

/// Whether a saved project file is a process model that carries the worker/message
/// I/O + custom-header contract the `domaintypes` op derives (ADR 0033 §3). The
/// scan surface is the project's resolved `models.processes` globs (manifest
/// override, else the convention default `resources/**/*.bpmn`), and this
/// trigger delegates to the SAME resolver as `envelope_scan::scan_project`
/// (`is_process_model_path`), so a model the scan reads always retriggers and a
/// file it cannot read never does. A save of the manifest (`nano.app.json`)
/// also retriggers: it can change `models.processes` itself, so the set of
/// models the derived types come from may have changed even though no model did.
pub fn is_model_resource(name: &str, rel: &str) -> bool {
    projects::project_dir(name).is_some_and(|dir| is_model_resource_in(&dir, rel))
}

/// [`is_model_resource`] against an explicit project directory.
pub fn is_model_resource_in(project_dir: &std::path::Path, rel: &str) -> bool {
    rel.trim_start_matches('/') == envelope_scan::MANIFEST_FILE
        || envelope_scan::is_process_model_path(project_dir, rel)
}

/// Whether a saved project file is a code-first workflow *source* — a `.ts`
/// directly under `workflows/` — whose save should (re)generate the on-disk BPMN
/// model(s) with diagram layout (ADR 0048). This is the code-first inverse of
/// [`is_model_resource`]: there the authored `.bpmn` is the source of truth and a
/// save re-derives the typed SDK; here the workflow *code* is the source of truth
/// and a save re-generates the `resources/processes/*.bpmn` the SDK derives from.
/// Matched precisely (a `.ts` in `workflows/`, not nested, not the project root)
/// so an unrelated `.ts` save never triggers a workflow-codegen round-trip.
pub fn is_workflow_source(rel: &str) -> bool {
    let path = std::path::Path::new(rel.trim_start_matches('/'));
    path.extension()
        .is_some_and(|e| e.eq_ignore_ascii_case("ts"))
        && path.parent() == Some(std::path::Path::new("workflows"))
}

/// Best-effort regeneration of a code-first project's on-disk BPMN models (with
/// diagram layout) after a `workflows/*.ts` save (ADR 0048). On success the
/// generated `.bpmn` land on the model-first scan surface, so we then refresh the
/// derived domain/worker types from them — mirroring the `is_model_resource`
/// path. Failure is logged, never surfaced: the save already succeeded and the
/// models are a derived, always-regenerable artifact.
pub async fn regenerate_workflow_models(name: &str) {
    match projects::generate_models(name).await {
        Ok(ids) if !ids.is_empty() => {
            tracing::debug!(
                project = name,
                count = ids.len(),
                "regenerated workflow models"
            );
            // The generated `.bpmn` now feed the envelope/domaintypes derivation.
            regenerate_domain_types(name).await;
        }
        Ok(_) => {}
        Err(msg) => tracing::debug!(project = name, "workflow model regen skipped: {msg}"),
    }
}

/// `GET /console/api/projects/{name}/data/sources` — the datasources the App
/// manifest declares (resolved driver/url) plus the default source name.
pub async fn project_data_sources(name: &str) -> ApiResult {
    project_data_op(name, serde_json::json!({ "op": "sources" })).await
}

/// `GET /console/api/projects/{name}/data/{source}/schema` — tables/columns/indexes.
pub async fn project_data_schema(name: &str, source: &str) -> ApiResult {
    project_data_op(
        name,
        serde_json::json!({ "op": "schema", "source": source }),
    )
    .await
}

/// `POST /console/api/projects/{name}/data/{source}/query` — run a row-returning
/// statement, returning `{ columns, rows }`.
pub async fn project_data_query(
    name: &str,
    source: &str,
    sql: &str,
    params: Vec<serde_json::Value>,
) -> ApiResult {
    project_data_op(
        name,
        serde_json::json!({ "op": "query", "source": source, "sql": sql, "params": params }),
    )
    .await
}

/// `POST /console/api/projects/{name}/data/{source}/exec` — run a non-row
/// statement (INSERT/UPDATE/DELETE/DDL), returning `{ changed, lastInsertId? }`.
pub async fn project_data_exec(
    name: &str,
    source: &str,
    sql: &str,
    params: Vec<serde_json::Value>,
) -> ApiResult {
    let res = project_data_op(
        name,
        serde_json::json!({ "op": "exec", "source": source, "sql": sql, "params": params }),
    )
    .await;
    // A bare `CREATE/ALTER/DROP TABLE` can arrive through exec; refresh the
    // domain types so workers track the new shape (ADR 0029 §4.1/§6).
    if res.is_ok() && sql_is_ddl(sql) {
        regenerate_domain_types(name).await;
    }
    res
}

/// `POST /console/api/projects/{name}/data/{source}/script` — run several
/// statements atomically in one transaction (the structure editor's table
/// rebuild). Returns `{ changed }`.
pub async fn project_data_script(name: &str, source: &str, statements: Vec<String>) -> ApiResult {
    let res = project_data_op(
        name,
        serde_json::json!({ "op": "script", "source": source, "statements": statements }),
    )
    .await;
    // The structure editor's table rebuild runs through `script`, so this is the
    // primary schema-change trigger — refresh the domain types (ADR 0029 §4.1/§6).
    if res.is_ok() {
        regenerate_domain_types(name).await;
    }
    res
}

/// `GET /console/api/projects/{name}/data/{source}/migrations` — the ordered
/// migration files with applied status.
pub async fn project_data_migrations(name: &str, source: &str) -> ApiResult {
    project_data_op(
        name,
        serde_json::json!({ "op": "migrations", "source": source }),
    )
    .await
}

/// `POST /console/api/projects/{name}/data/{source}/migrate` — apply pending
/// migrations, returning the names applied.
pub async fn project_data_migrate(name: &str, source: &str) -> ApiResult {
    let res = project_data_op(
        name,
        serde_json::json!({ "op": "migrate", "source": source }),
    )
    .await;
    // Migrations are DDL by nature — refresh the domain types (ADR 0029 §4.1/§6).
    if res.is_ok() {
        regenerate_domain_types(name).await;
    }
    res
}

/// `POST /console/api/projects/{name}/data/{source}/domaintypes` — the maker's
/// explicit "regenerate now" affordance (ADR 0029 §4.1/§6).
///
/// For a **legacy** project this reifies `source`'s live schema into
/// `nano-generated/domain-rows.d.ts` through the embedded gateway, returning
/// `{ path, text, tables }`.
///
/// For an **Urban-shaped app** (#522 slice b) persisting derivation is
/// `urban gen`'s job — the one authoritative deriver (ADR 0053) — not a second
/// `urban data domaintypes` emit. So we run `urban gen` (which writes the full
/// `nano-generated/*` artifact set from the manifest + models), then read back the
/// `{ text, tables, shapeDiagnostics, migrated }` for the panel via a read-only
/// `urban data` introspection (`write:false`, no second write) and report the
/// path `urban gen` persisted. The editor's cached SDK typings are invalidated
/// client-side either way.
pub async fn project_data_domaintypes(name: &str, source: &str) -> ApiResult {
    // Route to the one deriver (`urban gen`) only when the app is Urban-shaped
    // *and* its toolkit resolves *and* that toolkit actually carries the `data`
    // op. During the transition — before the marketplace pack ships a `urban`
    // carrying the `data`/`gen` ops — an Urban app whose toolkit is unresolved
    // (or too old for `data`) keeps the embedded write path so "Regenerate types"
    // still works; slice c removes this fallback once the pack guarantees urban.
    //
    // The `data`-capability gate matters here, not just `urban_available_for`:
    // the branch runs `urban gen` (persist) and then reads back through
    // `urban data` introspection. An `urban` that has `gen` but predates `data`
    // would otherwise persist via `urban gen` yet fall back to the *embedded*
    // introspection inside `run_data_op` — re-introducing a Node dependency
    // and contradicting this doc comment. Gating the whole branch on
    // `urban_supports_data` keeps it atomic (all-urban or all-embedded), mirroring
    // the capability gate in `run_data_op`.
    let urban_ready = match projects::project_dir(name) {
        Some(d) if d.join("nano.app.json").is_file() => match urban::find_urban_for(&d) {
            Some(u) => urban::urban_supports_data(&u).await,
            None => false,
        },
        _ => false,
    };
    if urban_ready {
        // Persist via the one deriver. This branch is gated on the toolkit
        // resolving *and* carrying the `data` op, so the toolkit *is* present — a
        // failure here is a real `urban gen` error (invalid manifest/models,
        // toolkit error output), not a dependency outage, so map it to
        // `500 INTERNAL_SERVER_ERROR`
        // rather than `503`. There is no `503 SERVICE_UNAVAILABLE` path here: an
        // unresolved (or too-old-for-`data`) toolkit doesn't error out — the
        // `urban_ready == false` branch falls back to the embedded write path
        // above — so clients never see a transient-outage status for a genuine
        // gen failure.
        projects::gen_via_urban(name)
            .await
            .map_err(|m| (StatusCode::INTERNAL_SERVER_ERROR, m))?;
        // Read-only introspection for the response contract. `write:false` never
        // writes files or migrates the DB, so this is a pure fetch of the emitted
        // text + table count (routed through `urban data`), and the full derived
        // maps are scanned server-side in `run_data_op` (no maps supplied here).
        let mut res = project_data_op(
            name,
            serde_json::json!({ "op": "domaintypes", "source": source, "write": false }),
        )
        .await?;
        // `urban gen` did persist the artifacts, so report the real written path
        // (the `write:false` fetch returns `path: null`).
        if let Some(obj) = res.as_object_mut() {
            obj.insert(
                "path".to_string(),
                serde_json::json!(format!("{}/domain-rows.d.ts", projects::GEN_DIR)),
            );
        }
        return Ok(res);
    }
    project_data_op(
        name,
        serde_json::json!({ "op": "domaintypes", "source": source }),
    )
    .await
}

/// `POST /console/api/projects/{name}/data/{source}/domaintypes/preview` — resolve
/// the composed shapes the modeller is editing (sent in the body) for the shape
/// composer's live field preview + inline diagnostics (ADR 0040 §9/§10). It avoids
/// the saved-model scan (the caller-supplied `derivedShapes` win over the disk scan
/// in `run_data_op`) and, with `write:false`, does not materialise the `domaintypes`
/// outputs (`domain-rows.d.ts` + the worker/message bindings) — so it never
/// regenerates the typed SDK the maker consumes. (It still runs through
/// `run_data_op`, which ensures the `nano-generated/` SDK scaffolding exists.)
pub async fn project_data_preview_domaintypes(
    name: &str,
    source: &str,
    shapes: serde_json::Value,
    meta: Option<serde_json::Value>,
) -> ApiResult {
    let mut request = serde_json::json!({
        "op": "domaintypes",
        "source": source,
        "write": false,
        "derivedShapes": shapes,
        // The preview only needs `text` + `shapeDiagnostics` (both independent
        // of worker/message/start IO), so supply empty lists: with all derived
        // maps present, `run_data_op` skips the `resources/processes/*.bpmn` scan
        // entirely on this debounced, latency-sensitive path.
        "derivedWorkers": [],
        "derivedMessages": [],
        "derivedStarts": [],
    });
    // The composer edits model-level metadata alongside shapes, so preview the
    // in-editor `nano:meta` too (ADR 0040 §5) — it feeds the resolved fuse/accessor
    // the same way `derivedShapes` do. Injected only when the caller supplied it: an
    // omitted `meta` leaves `derivedMeta` absent so `run_data_op` falls back to the
    // saved-model scan (an explicit `meta: []` still previews an emptied list).
    if let Some(meta) = meta {
        request["derivedMeta"] = meta;
    }
    project_data_op(name, request).await
}

// --- triggers (ADR 0025) --------------------------------------------------

fn trigger_error(e: triggers::TriggerError) -> (StatusCode, String) {
    use triggers::TriggerError::*;
    match e {
        // A datasource failure carries its own HTTP mapping (no source, missing
        // manifest, bad SQL → 400/404/503).
        Data(d) => data_error(d),
        // An unknown trigger / bad manifest is the maker's input.
        Manifest(m) => (StatusCode::BAD_REQUEST, m),
        Feel(m) => (StatusCode::BAD_REQUEST, m),
        Apply(m) => (StatusCode::INTERNAL_SERVER_ERROR, m),
        Unauthorized(m) => (StatusCode::UNAUTHORIZED, m),
    }
}

/// `POST /console/api/projects/{name}/triggers/enqueue` — the manual/synthetic
/// source (ADR 0025 phase 1): persist an event into the durable inbox, returning
/// `{ enqueued, id? }`. A repeated idempotency key is a no-op (`enqueued=false`).
pub async fn project_trigger_enqueue(
    name: &str,
    trigger_id: &str,
    idempotency_key: Option<String>,
    body: serde_json::Value,
) -> ApiResult {
    triggers::check_enqueue_target(name, trigger_id).map_err(trigger_error)?;
    triggers::enqueue(name, trigger_id, idempotency_key.as_deref(), &body)
        .await
        .map(|o| serde_json::to_value(o).unwrap_or_default())
        .map_err(trigger_error)
}

/// `POST /console/api/projects/{name}/hooks/{triggerId}` — the webhook ingress
/// (ADR 0025 phase 2). Persists the event into the durable inbox and acks after
/// persist (§2): `202 Accepted` when a new row was enqueued, `200 OK` on a
/// duplicate idempotency key. Auth (when the trigger declares it) comes from an
/// `X-Webhook-Token` header or `Authorization: Bearer <token>`; the optional
/// `Idempotency-Key` header supplies the dedup key.
async fn project_hook(
    Path((name, trigger_id)): Path<(String, String)>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let token = headers
        .get("x-webhook-token")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
        .or_else(|| {
            headers
                .get(header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.strip_prefix("Bearer "))
                .map(str::to_string)
        });
    let idem = headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    // Accept any body: parse JSON, else wrap the raw text so nothing is lost.
    let event: serde_json::Value = if body.is_empty() {
        serde_json::json!({})
    } else {
        serde_json::from_slice(&body)
            .unwrap_or_else(|_| serde_json::json!({ "raw": String::from_utf8_lossy(&body) }))
    };
    match triggers::webhook_ingest(
        &name,
        &trigger_id,
        token.as_deref(),
        idem.as_deref(),
        &event,
    )
    .await
    {
        Ok(outcome) => {
            let code = if outcome.enqueued {
                StatusCode::ACCEPTED
            } else {
                StatusCode::OK
            };
            (
                code,
                Json(serde_json::to_value(&outcome).unwrap_or_default()),
            )
                .into_response()
        }
        Err(e) => {
            let (code, msg) = trigger_error(e);
            (code, msg).into_response()
        }
    }
}

/// `GET /console/api/projects/{name}/triggers/inbox` — inbox counts by state
/// plus the most recently updated rows.
pub async fn project_trigger_inbox(name: &str) -> ApiResult {
    triggers::inbox_status(name)
        .await
        .map(|s| serde_json::to_value(s).unwrap_or_default())
        .map_err(trigger_error)
}

/// `GET /console/api/projects/{name}/triggers` — the manifest's declared
/// triggers resolved against the source registry (ADR 0025 phase 2), for the
/// Triggers panel + source picker.
pub async fn project_triggers(name: &str) -> ApiResult {
    triggers::triggers_overview(name)
        .await
        .map_err(trigger_error)
}

pub async fn project_trigger_add(
    name: &str,
    id: &str,
    kind: &str,
    config: &std::collections::BTreeMap<String, String>,
    connection: Option<&str>,
    action: &serde_json::Value,
) -> ApiResult {
    triggers::add_trigger(name, id, kind, config, connection, action).map_err(trigger_error)?;
    triggers::triggers_overview(name)
        .await
        .map_err(trigger_error)
}

/// `GET /console/api/projects/{name}/connectors` — enabled connectors + registry.
pub fn project_connectors(name: &str) -> ApiResult {
    connectors::connectors_overview(name).map_err(trigger_error)
}

/// `POST /console/api/projects/{name}/connectors` — enable a connector, then
/// return the refreshed overview.
pub fn project_connector_add(
    name: &str,
    task_type: &str,
    connection: Option<&str>,
    config: &std::collections::BTreeMap<String, String>,
) -> ApiResult {
    connectors::add_connector(name, task_type, connection, config).map_err(trigger_error)?;
    connectors::connectors_overview(name).map_err(trigger_error)
}

/// `DELETE /console/api/projects/{name}/file?path=...` — remove a file or folder.
pub fn project_path_delete(name: &str, rel: &str) -> ApiResult {
    let path = projects::file_api_path(name, rel).map_err(file_api_path_error)?;
    let res = if path.is_dir() {
        std::fs::remove_dir_all(&path)
    } else {
        std::fs::remove_file(&path)
    };
    match res {
        Ok(()) => Ok(serde_json::Value::Null),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            Err((StatusCode::NOT_FOUND, "no such path".to_string()))
        }
        Err(e) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("could not delete: {e}"),
        )),
    }
}

/// `POST /console/api/projects/{name}/run` — deploy + start the application.
pub async fn project_run(name: &str) -> ApiResult {
    let sup = projects::supervisor();
    match sup.run(name).await {
        Ok(()) => json_response(sup.run_state(name).await),
        Err(e) => Err((StatusCode::BAD_REQUEST, e)),
    }
}

/// `POST /console/api/projects/{name}/stop` — stop the application.
pub async fn project_stop(name: &str) -> ApiResult {
    let sup = projects::supervisor();
    match sup.stop(name).await {
        Ok(()) => json_response(sup.run_state(name).await),
        Err(e) => Err((StatusCode::BAD_REQUEST, e)),
    }
}

/// `POST /console/api/projects/{name}/compile` — compile the project (host or
/// cross-compile). Runs in the background; progress streams over the log SSE.
pub fn project_compile(name: &str, targets: Vec<String>) -> ApiResult {
    if projects::read_config(name).is_none() {
        return Err((StatusCode::NOT_FOUND, "no such project".to_string()));
    }
    let name = name.to_string();
    tokio::spawn(async move {
        let _ = projects::supervisor().compile(&name, &targets).await;
    });
    Ok(serde_json::json!({ "started": true }))
}

/// Query for `project_export`: include compiled `dist/` binaries (default off,
/// since they are large and platform-specific).
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExportQuery {
    #[serde(default)]
    dist: bool,
    /// Include dotfiles (issue #2299: excluded by default).
    #[serde(default)]
    dotfiles: bool,
}

/// `GET /console/api/projects/{name}/derived-models` — derive the executable
/// BPMN from a code-first workflow project's `workflows/*.ts` (ADR 0045) and
/// return `[{id, kind, xml}]` for the console's read-only viewer. Degrades
/// gracefully: derivation problems surface as an error status, not a panic.
async fn project_derived_models(Path(name): Path<String>) -> Response {
    match projects::derive_models(&name).await {
        Ok(models) => (StatusCode::OK, Json(models)).into_response(),
        Err(e) if e.contains("no such") || e.contains("invalid project") => {
            (StatusCode::NOT_FOUND, e).into_response()
        }
        Err(e) => (StatusCode::BAD_REQUEST, e).into_response(),
    }
}

/// `GET /console/api/projects/{name}/export[?dist=true]` — download the project
/// as a zip. Source-only by default; pass `dist=true` to bundle compiled
/// binaries from `dist/`.
async fn project_export(Path(name): Path<String>, Query(q): Query<ExportQuery>) -> Response {
    // Export hook: refresh the generated domain types so the downloaded zip
    // ships source that types against the current schema + manifest `types`
    // registry (ADR 0029 §6). Best-effort — a failure never blocks the export.
    regenerate_domain_types(&name).await;
    match projects::export_zip(
        &name,
        projects::ExportOptions {
            include_dist: q.dist,
            include_dotfiles: q.dotfiles,
        },
    ) {
        Ok(zip) => (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, "application/zip".to_string()),
                (
                    header::CONTENT_DISPOSITION,
                    format!(
                        "attachment; filename=\"{}\"",
                        projects::export_filename(&name)
                    ),
                ),
            ],
            zip,
        )
            .into_response(),
        Err(e) if e.contains("no such") => (StatusCode::NOT_FOUND, e).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, e).into_response(),
    }
}

/// SSE state for a project's run/compile log stream.
enum ProjLogState {
    History(
        std::vec::IntoIter<projects::LogLine>,
        broadcast::Receiver<projects::LogLine>,
    ),
    Live(broadcast::Receiver<projects::LogLine>),
}

/// `GET /console/api/projects/{name}/logs` — SSE stream of run/compile output.
async fn project_logs(
    Path(name): Path<String>,
    session: Option<axum::Extension<nano_server_net::security::session::SessionHandle>>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, log_tail::TooManyLogTails> {
    let permit = log_tail::admit()?;
    let sup = projects::supervisor();
    let history = sup.log_history(&name).await;
    let rx = sup.subscribe(&name).await;
    let stream = unfold(
        ProjLogState::History(history.into_iter(), rx),
        |st| async move {
            match st {
                ProjLogState::History(mut it, rx) => match it.next() {
                    Some(line) => Some((Ok(proj_log_event(&line)), ProjLogState::History(it, rx))),
                    None => proj_recv_live(rx).await,
                },
                ProjLogState::Live(rx) => proj_recv_live(rx).await,
            }
        },
    );
    let stream = log_tail::bound(stream, permit, log_tail::MAX_LIFETIME);
    Ok(Sse::new(session_bound(stream, session)).keep_alive(KeepAlive::default()))
}

fn proj_log_event(line: &projects::LogLine) -> Event {
    let data = serde_json::to_string(line).unwrap_or_else(|_| "{}".to_string());
    Event::default().event("log").data(data)
}

async fn proj_recv_live(
    mut rx: broadcast::Receiver<projects::LogLine>,
) -> Option<(Result<Event, Infallible>, ProjLogState)> {
    loop {
        match rx.recv().await {
            Ok(line) => return Some((Ok(proj_log_event(&line)), ProjLogState::Live(rx))),
            Err(broadcast::error::RecvError::Lagged(_)) => continue,
            Err(broadcast::error::RecvError::Closed) => return None,
        }
    }
}

#[cfg(test)]
mod prom_scrape_tests {
    use super::*;

    /// A minimal but representative slice of a real `/metrics` exposition,
    /// exercising bare gauges, protocol-labelled counters, histogram sum/count,
    /// multi-label sums, and the jemalloc/ceiling label lookups.
    const SAMPLE: &str = r#"
# HELP nanobpm_creates_total Process instance creates by protocol (rest|stream).
# TYPE nanobpm_creates_total counter
nanobpm_creates_total{protocol="rest"} 10
nanobpm_creates_total{protocol="stream"} 90
nanobpm_job_completions_total{protocol="rest"} 5
nanobpm_job_completions_total{protocol="stream"} 45
nanobpm_stream_connections_active 4
nanobpm_commit_inflight 2
nanobpm_journal_commits_total 1000
nanobpm_journal_writes_total 2000
nanobpm_journal_bytes_total 3000
nanobpm_stream_credit_stalls_total 7
nanobpm_journal_fsync_seconds_sum 2
nanobpm_journal_fsync_seconds_count 100
nanobpm_commit_wait_seconds_sum 0.5
nanobpm_commit_wait_seconds_count 50
nanobpm_journal_commit_batch_size_sum 400
nanobpm_journal_commit_batch_size_count 100
nanobpm_stream_frame_processing_seconds_sum 1
nanobpm_stream_frame_processing_seconds_count 200
nanobpm_journal_writer_busy_seconds 30
nanobpm_journal_writer_idle_seconds 10
nanobpm_jemalloc_bytes{kind="allocated"} 111
nanobpm_jemalloc_bytes{kind="resident"} 999
nanobpm_ceiling_active{ceiling="throughput"} 1
nanobpm_ceiling_active{ceiling="memory"} 0
nanobpm_ceiling_active{ceiling="exporter"} 1
nanobpm_ceiling_active{ceiling="flow_control"} 0
nanobpm_sla_mode{mode="latency"} 0
nanobpm_sla_mode{mode="admission"} 1
nanobpm_exporter_fill_permille 640
nanobpm_pending_create_queue 3
nanobpm_active_backlog 42
nanobpm_admission_limit{limit="backlog"} 500
nanobpm_admission_limit{limit="create_queue"} 900
nanobpm_admission_shed_total{reason="active_backlog"} 4
nanobpm_admission_shed_total{reason="create_queue"} 6
"#;

    #[test]
    fn reconstructs_metrics_dto_from_prometheus_text() {
        let m = metrics_dto_from_prometheus(SAMPLE);

        assert_eq!(m.creates_rest, 10);
        assert_eq!(m.creates_stream, 90);
        assert_eq!(m.creates_total, 100);
        assert_eq!(m.completions_rest, 5);
        assert_eq!(m.completions_stream, 45);
        assert_eq!(m.completions_total, 50);

        assert_eq!(m.connections_active, 4);
        assert_eq!(m.commit_inflight, 2);
        assert_eq!(m.commits_total, 1000);
        assert_eq!(m.writes_total, 2000);
        assert_eq!(m.bytes_total, 3000);
        assert_eq!(m.credit_stalls_total, 7);

        // 2s / 100 * 1000 = 20 ms; 0.5s / 50 * 1000 = 10 ms.
        assert!((m.fsync_mean_ms - 20.0).abs() < 1e-9);
        assert!((m.commit_wait_mean_ms - 10.0).abs() < 1e-9);
        // 400 / 100 = 4.0 mean batch; 1s / 200 * 1000 = 5 ms frame.
        assert!((m.commit_batch_mean - 4.0).abs() < 1e-9);
        assert!((m.frame_processing_mean_ms - 5.0).abs() < 1e-9);
        // busy 30 / (30 + 10) = 0.75.
        assert!((m.writer_busy_ratio - 0.75).abs() < 1e-9);

        assert_eq!(m.resident_bytes, Some(999));
        assert!(m.ceiling_throughput);
        assert!(!m.ceiling_memory);
        assert!(m.ceiling_exporter);
        assert!(!m.ceiling_flow_control);
        assert_eq!(m.exporter_fill_permille, 640);
        assert_eq!(m.sla_mode, "admission");
        assert_eq!(m.pending_create_queue, 3);
        assert_eq!(m.active_backlog, 42);
        // No nanobpm_active_instances in this (pre-0035) sample, so it falls
        // back to the active_backlog proxy.
        assert_eq!(m.active_instances, 42);
        assert_eq!(m.admission_backlog_limit, 500);
        assert_eq!(m.admission_create_queue_limit, 900);
        // Summed across both shed reasons.
        assert_eq!(m.admission_shed_total, 10);

        // No recovery gauges in this (pre-0035) sample — steady-state default.
        assert!(!m.recovery.recovering);
        assert_eq!(m.recovery.owned, 0);
    }

    /// A node exporting the ADR 0035 scrape-computed gauges reports full
    /// fidelity: the true active COUNT and per-partition recovery, not proxies.
    #[test]
    fn full_fidelity_reads_promoted_gauges() {
        let sample = r#"
nanobpm_active_backlog 42
nanobpm_active_instances 37
nanobpm_partition_owned 4
nanobpm_partition_reclaimed 2
nanobpm_partition_catching_up 2
nanobpm_partition_handing_off 0
"#;
        let m = metrics_dto_from_prometheus(sample);
        // True COUNT wins over the active_backlog proxy.
        assert_eq!(m.active_instances, 37);
        assert!(m.recovery.recovering, "catching_up > 0 => recovering");
        assert_eq!(m.recovery.owned, 4);
        assert_eq!(m.recovery.reclaimed, 2);
        assert_eq!(m.recovery.catching_up, 2);
        assert_eq!(m.recovery.detail, "reclaiming 2/4 partitions");
    }

    /// The incumbent (handing-off) side, including the optional lag gauge.
    #[test]
    fn full_fidelity_handoff_side() {
        let sample = r#"
nanobpm_partition_owned 0
nanobpm_partition_reclaimed 0
nanobpm_partition_catching_up 0
nanobpm_partition_handing_off 3
nanobpm_handoff_lag_entries 1200
"#;
        let m = metrics_dto_from_prometheus(sample);
        assert!(!m.recovery.recovering);
        assert_eq!(m.recovery.handing_off, 3);
        assert_eq!(m.recovery.handoff_lag_entries, Some(1200));
        assert_eq!(m.recovery.detail, "handing back 3 (lag 1200)");
    }

    #[test]
    fn missing_series_default_to_zero_not_panic() {
        let m = metrics_dto_from_prometheus("nanobpm_commit_inflight 1\n");
        assert_eq!(m.commit_inflight, 1);
        assert_eq!(m.creates_total, 0);
        assert_eq!(m.resident_bytes, None);
        assert_eq!(m.fsync_mean_ms, 0.0);
        assert!(!m.ceiling_throughput);
        assert_eq!(m.sla_mode, "latency");
    }
}

#[cfg(test)]
mod asset_encoding_tests {
    use super::*;

    #[test]
    fn is_model_resource_matches_bpmn_only() {
        // Default convention (no manifest): `resources/**/*.bpmn`, case-insensitive.
        let dir = std::env::temp_dir().join(format!("nano-model-res-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let m = |rel: &str| is_model_resource_in(&dir, rel);
        assert!(m("resources/processes/order.bpmn"));
        assert!(m("resources/processes/order.BPMN"));
        assert!(m("/resources/processes/order.bpmn"));
        assert!(m("resources/order.bpmn")); // root of resources/
        assert!(m("resources/processes/sub/order.bpmn")); // nested
        assert!(!m("order.bpmn")); // outside resources/
        assert!(!m("workers/charge/worker.ts"));
        assert!(!m("resources/forms/f.form"));
        // The manifest drives the scan surface, so saving it retriggers regen.
        assert!(m("nano.app.json"));
        assert!(m("/nano.app.json"));
        assert!(!m("sub/nano.app.json"));
        assert!(!m("README"));
        // A custom `models.processes` glob replaces the default.
        std::fs::write(
            dir.join("nano.app.json"),
            r#"{"models":{"processes":["models/*.bpmn"]}}"#,
        )
        .unwrap();
        assert!(m("models/order.bpmn"));
        assert!(!m("resources/processes/order.bpmn"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn is_workflow_source_matches_workflows_ts_only() {
        // The code-first trigger surface: a `.ts` directly under `workflows/`.
        assert!(is_workflow_source("workflows/pr-review.ts"));
        assert!(is_workflow_source("workflows/order.TS")); // case-insensitive
        assert!(is_workflow_source("/workflows/pr-review.ts")); // leading-slash tolerated
        // Anything outside `workflows/*.ts` must not trigger a workflow-codegen round-trip.
        assert!(!is_workflow_source("pr-review.ts")); // project root
        assert!(!is_workflow_source("workflows/sub/pr-review.ts")); // nested
        assert!(!is_workflow_source("scripts/approve.ts"));
        assert!(!is_workflow_source("main.ts"));
        assert!(!is_workflow_source("workflows/pr-review.js")); // not TS
        assert!(!is_workflow_source("workflows/README")); // no extension
        assert!(!is_workflow_source("resources/processes/order.bpmn"));
    }

    fn accept(value: &str) -> AcceptedEncodings {
        let mut headers = HeaderMap::new();
        if !value.is_empty() {
            headers.insert(header::ACCEPT_ENCODING, value.parse().unwrap());
        }
        accepted_encodings(&headers)
    }

    #[test]
    fn parses_brotli_and_gzip_from_accept_encoding() {
        let both = accept("br, gzip");
        assert!(both.br && both.gzip);

        let gz = accept("gzip");
        assert!(!gz.br && gz.gzip);

        let br = accept("br");
        assert!(br.br && !br.gzip);
    }

    #[test]
    fn tolerates_whitespace_quality_values_and_order() {
        // q-values are stripped to the token; ordering and spacing don't matter.
        let enc = accept("gzip;q=0.8,  br;q=1.0, deflate");
        assert!(enc.br && enc.gzip);
    }

    #[test]
    fn absent_or_unknown_encoding_accepts_nothing() {
        let none = accept("");
        assert!(!none.br && !none.gzip);

        let other = accept("deflate, zstd");
        assert!(!other.br && !other.gzip);
    }

    #[test]
    fn request_base_url_prefers_forwarded_proto_and_host() {
        let mut h = HeaderMap::new();
        h.insert(header::HOST, "nano.example.test".parse().unwrap());
        // No forwarded proto → http (the console is typically plain-http/local).
        assert_eq!(request_base_url(&h, false), "http://nano.example.test");
        // A proxy's X-Forwarded-Proto https wins so the printed URLs are reachable.
        h.insert("x-forwarded-proto", "https, http".parse().unwrap());
        assert_eq!(request_base_url(&h, false), "https://nano.example.test");
    }

    #[test]
    fn request_base_url_rejects_non_http_forwarded_scheme() {
        let mut h = HeaderMap::new();
        h.insert(header::HOST, "nano.example.test".parse().unwrap());
        // A bogus/hostile scheme must not leak into emitted links — fall back to http.
        h.insert("x-forwarded-proto", "javascript".parse().unwrap());
        assert_eq!(request_base_url(&h, false), "http://nano.example.test");
        // http is accepted and canonicalised.
        h.insert("x-forwarded-proto", "HTTP".parse().unwrap());
        assert_eq!(request_base_url(&h, false), "http://nano.example.test");
    }

    #[test]
    fn request_base_url_uses_https_for_native_tls_requests() {
        let mut h = HeaderMap::new();
        h.insert(header::HOST, "nano.example.test".parse().unwrap());
        assert_eq!(request_base_url(&h, true), "https://nano.example.test");
    }

    #[test]
    fn arrived_over_native_tls_only_for_remote_peers_on_the_tls_listener() {
        let ext = |marker: bool, ip: &str| {
            let mut e = axum::http::Extensions::new();
            if marker {
                e.insert(nano_server_net::NativeTlsListener);
            }
            e.insert(ConnectInfo(nano_server_net::PeerAddr(
                std::net::SocketAddr::new(ip.parse().unwrap(), 1),
            )));
            e
        };
        assert!(arrived_over_native_tls(&ext(true, "203.0.113.7")));
        // Loopback (incl. IPv4-mapped) may be plaintext: keep http.
        assert!(!arrived_over_native_tls(&ext(true, "127.0.0.1")));
        assert!(!arrived_over_native_tls(&ext(true, "::ffff:127.0.0.1")));
        // Plain listener (no marker): never https by inference.
        assert!(!arrived_over_native_tls(&ext(false, "203.0.113.7")));
    }

    #[test]
    fn request_base_url_falls_back_to_localhost() {
        // No Host header at all (e.g. a bare HTTP/1.0 probe) still yields a URL.
        assert_eq!(
            request_base_url(&HeaderMap::new(), false),
            "http://localhost"
        );
    }

    #[tokio::test]
    async fn agent_endpoint_serves_markdown_brief() {
        use axum::body::to_bytes;
        let mut h = HeaderMap::new();
        h.insert(header::HOST, "node.local:9000".parse().unwrap());
        let resp = agent_brief_md(axum::http::Extensions::new(), h).await;
        assert_eq!(
            resp.headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("text/markdown; charset=utf-8")
        );
        let body = to_bytes(resp.into_body(), 1 << 20).await.unwrap();
        let text = String::from_utf8(body.to_vec()).unwrap();
        // The request's host threads into the actionable import URL.
        assert!(text.contains("http://node.local:9000/console/api/projects/import"));
        assert!(text.contains("## Link it in"));
    }

    #[tokio::test]
    async fn agent_endpoint_is_uncacheable_and_varies_on_encoding() {
        let mut h = HeaderMap::new();
        h.insert(header::HOST, "node.local".parse().unwrap());
        // Uncompressed branch (no Accept-Encoding) still carries both headers, so a
        // proxy neither caches a per-host body nor mixes up encoding variants.
        let resp = agent_brief_md(axum::http::Extensions::new(), h).await;
        assert_eq!(
            resp.headers()
                .get(header::CACHE_CONTROL)
                .and_then(|v| v.to_str().ok()),
            Some("no-store")
        );
        assert_eq!(
            resp.headers()
                .get(header::VARY)
                .and_then(|v| v.to_str().ok()),
            Some("Accept-Encoding")
        );
        assert!(resp.headers().get(header::CONTENT_ENCODING).is_none());
    }

    #[tokio::test]
    async fn agent_endpoint_gzips_when_requested() {
        let mut h = HeaderMap::new();
        h.insert(header::HOST, "node.local".parse().unwrap());
        h.insert(header::ACCEPT_ENCODING, "gzip".parse().unwrap());
        let resp = agent_brief_md(axum::http::Extensions::new(), h).await;
        assert_eq!(
            resp.headers()
                .get(header::CONTENT_ENCODING)
                .and_then(|v| v.to_str().ok()),
            Some("gzip")
        );
    }
}

#[cfg(test)]
mod standalone_worker_scaffold_tests {
    //! A standalone (Workers-tab) worker is scaffolded **outside** any RAD
    //! project: its directory is `<workspace>/workers/<name>/`, and the only SDK
    //! the supervisor materialises is `<workspace>/nano-generated/worker-sdk.ts`.
    //! The scaffold's `node.json` import map therefore has to resolve
    //! `@nanobpm/worker` to *that* file — pointing it at a RAD-project-only
    //! `workers.ts` leaves the freshly created worker unresolvable, so it dies at
    //! module load before it can connect (the "it scaffolded but never ran"
    //! failure mode).
    use std::path::{Component, Path, PathBuf};

    use super::{WORKER_NODE_JSON, worker_scaffold_ts};

    /// Lexical `..`/`.` collapse (the dirs need not exist), mirroring how Node
    /// resolves a relative import specifier.
    fn normalize(p: &Path) -> PathBuf {
        let mut out = PathBuf::new();
        for c in p.components() {
            match c {
                Component::ParentDir => {
                    out.pop();
                }
                Component::CurDir => {}
                other => out.push(other.as_os_str()),
            }
        }
        out
    }

    #[test]
    fn worker_scaffold_import_map_resolves_against_a_real_standalone_worker_dir() {
        let sdk = "worker-sdk.ts";
        let root = Path::new("/tmp/nanobpm-workspace");
        let worker = root.join("workers").join("echo");
        let import_map: serde_json::Value = serde_json::from_str(WORKER_NODE_JSON)
            .expect("the scaffolded node.json must be valid JSON");
        let target = import_map["imports"]["@nanobpm/worker"]
            .as_str()
            .expect("@nanobpm/worker alias");
        // Resolve the relative specifier the way Node does: from the worker dir.
        let resolved = normalize(&worker.join(target));
        assert_eq!(
            resolved,
            root.join("nano-generated").join(sdk),
            "@nanobpm/worker must resolve to the SDK the supervisor actually writes"
        );
        assert!(
            !target.ends_with("workers.ts"),
            "workers.ts is written only inside a RAD project; a standalone worker \
             would fail module resolution (got {target})"
        );
    }

    #[test]
    fn worker_scaffold_imports_the_worker_sdk_specifier_it_maps() {
        let ts = worker_scaffold_ts("my-job");
        assert!(
            ts.contains(r#"from "@nanobpm/worker""#),
            "the scaffold must import the bare specifier the import map defines"
        );
    }
}

#[cfg(test)]
mod console_metrics_fallback_tests {
    use super::console_metrics_unavailable;

    #[test]
    fn guarded_and_console_less_peers_fall_back_to_prometheus() {
        assert!(console_metrics_unavailable(403));
        assert!(console_metrics_unavailable(404));
        assert!(console_metrics_unavailable(401));
        for s in [200u16, 500, 502, 503] {
            assert!(!console_metrics_unavailable(s), "{s}");
        }
    }
}

#[cfg(test)]
mod peer_probe_credential_tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// Serves one HTTP request on a loopback port and returns the raw request
    /// head it received.
    async fn capture_one() -> (String, tokio::task::JoinHandle<String>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let handle = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = vec![0u8; 8192];
            let mut head = Vec::new();
            while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                let n = sock.read(&mut buf).await.unwrap();
                if n == 0 {
                    break;
                }
                head.extend_from_slice(&buf[..n]);
            }
            sock.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}")
                .await
                .unwrap();
            String::from_utf8_lossy(&head).to_lowercase()
        });
        (base, handle)
    }

    #[tokio::test]
    async fn peer_probes_present_the_cluster_secret_not_an_api_credential() {
        let (base, server) = capture_one().await;
        let (status, _) = super::peer_http_get_as(
            &base,
            "/v2/topology",
            Some((
                nano_server_net::secret::CLUSTER_SECRET_HEADER,
                "probe-secret".to_string(),
            )),
        )
        .await
        .unwrap();
        assert_eq!(status.as_u16(), 200);
        let head = server.await.unwrap();
        assert!(
            head.contains("x-nano-cluster-secret: probe-secret"),
            "{head}"
        );
        assert!(!head.contains("authorization:"), "{head}");
    }

    #[tokio::test]
    async fn peer_probes_without_a_cluster_secret_send_no_credential() {
        let (base, server) = capture_one().await;
        super::peer_http_get_as(&base, "/metrics", None)
            .await
            .unwrap();
        let head = server.await.unwrap();
        assert!(!head.contains("authorization:"), "{head}");
        assert!(!head.contains("x-nano-cluster-secret"), "{head}");
    }

    #[tokio::test]
    async fn token_only_cluster_probes_fall_back_to_the_api_bearer() {
        let cred = super::select_peer_probe_credential(None, Some("Bearer tok".to_string()));
        let (base, server) = capture_one().await;
        super::peer_http_get_as(&base, "/metrics", cred)
            .await
            .unwrap();
        let head = server.await.unwrap();
        assert!(head.contains("authorization: bearer tok"), "{head}");
        assert!(!head.contains("x-nano-cluster-secret"), "{head}");
    }

    /// Serves `statuses.len()` sequential requests, answering each with the
    /// given status, and returns every request head received.
    async fn capture_seq(statuses: Vec<u16>) -> (String, tokio::task::JoinHandle<Vec<String>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let handle = tokio::spawn(async move {
            let mut heads = Vec::new();
            for code in statuses {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 8192];
                let mut head = Vec::new();
                while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                    let n = sock.read(&mut buf).await.unwrap();
                    if n == 0 {
                        break;
                    }
                    head.extend_from_slice(&buf[..n]);
                }
                let resp = format!(
                    "HTTP/1.1 {code} X\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{{}}"
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
                heads.push(String::from_utf8_lossy(&head).to_lowercase());
            }
            heads
        });
        (base, handle)
    }

    fn secret() -> Option<(&'static str, String)> {
        Some((
            nano_server_net::secret::CLUSTER_SECRET_HEADER,
            "s".to_string(),
        ))
    }

    #[tokio::test]
    async fn old_peer_rejecting_the_cluster_secret_is_retried_with_the_bearer() {
        for path in ["/v2/topology", "/console/api/metrics", "/metrics"] {
            let (base, server) = capture_seq(vec![401, 200]).await;
            let (status, _) = super::peer_http_get_with_fallback(
                &base,
                path,
                secret(),
                Some("Bearer tok".to_string()),
            )
            .await
            .unwrap();
            assert_eq!(status.as_u16(), 200, "{path}");
            let heads = server.await.unwrap();
            assert!(heads[0].contains("x-nano-cluster-secret: s"), "{heads:?}");
            assert!(heads[1].contains("authorization: bearer tok"), "{heads:?}");
            assert!(!heads[1].contains("x-nano-cluster-secret"), "{heads:?}");
        }
    }

    #[tokio::test]
    async fn no_retry_without_a_bearer_or_on_non_401() {
        let (base, server) = capture_seq(vec![401]).await;
        let (status, _) = super::peer_http_get_with_fallback(&base, "/metrics", secret(), None)
            .await
            .unwrap();
        assert_eq!(status.as_u16(), 401);
        assert_eq!(server.await.unwrap().len(), 1);

        let (base, server) = capture_seq(vec![403]).await;
        let (status, _) = super::peer_http_get_with_fallback(
            &base,
            "/metrics",
            secret(),
            Some("Bearer tok".to_string()),
        )
        .await
        .unwrap();
        assert_eq!(status.as_u16(), 403);
        assert_eq!(server.await.unwrap().len(), 1);
    }

    #[test]
    fn cluster_secret_wins_over_the_api_bearer() {
        let cred = super::select_peer_probe_credential(
            Some((
                nano_server_net::secret::CLUSTER_SECRET_HEADER,
                "s".to_string(),
            )),
            Some("Bearer tok".to_string()),
        );
        assert_eq!(
            cred,
            Some((
                nano_server_net::secret::CLUSTER_SECRET_HEADER,
                "s".to_string()
            ))
        );
        assert_eq!(super::select_peer_probe_credential(None, None), None);
    }

    /// #2575 / #2674: under cluster TLS a peer is probed on its internal
    /// cluster listener (derived port), in auto mode over the cluster TLS, so
    /// the secret the probe carries never leaves in the clear nor reaches the
    /// public port; an `https://` peer in auto mode presents the same
    /// secret-derived listener, so it gets the auto client identity too.
    #[test]
    fn unenforced_auto_mode_falls_back_to_the_plaintext_probe() {
        // #3045: an `off` peer serves no TLS internal listener, so an
        // unenforced auto-mode node probes it on its URL as given.
        assert_eq!(
            super::plaintext_probe_fallback("http://h:8080", true),
            Some(super::ProbeBase {
                url: "http://h:8080".to_string(),
                auto_tls: false,
            })
        );
        // Enforced (or off/explicit TLS): never fall back to plaintext.
        assert_eq!(
            super::plaintext_probe_fallback("http://h:8080", false),
            None
        );
    }

    #[test]
    fn cluster_tls_probes_the_internal_listener() {
        for (url, auto, tls, want_url, want_auto) in [
            (
                "http://10.0.0.2:8080",
                true,
                true,
                "https://10.0.0.2:9080",
                true,
            ),
            ("http://node-a", true, true, "https://node-a:1080", true),
            (
                "http://node-a/base",
                true,
                true,
                "https://node-a:1080",
                true,
            ),
            ("https://n1:8443", true, true, "https://n1:9443", true),
            ("HTTPS://n1:8443", true, true, "HTTPS://n1:9443", true),
            (
                "HTTP://10.0.0.2:8080",
                true,
                true,
                "https://10.0.0.2:9080",
                true,
            ),
            ("Https://n1:8443", true, true, "Https://n1:9443", true),
            ("https://n1:8443", false, true, "https://n1:9443", false),
            ("http://h:8080", false, true, "https://h:9080", false),
            (
                "http://10.0.0.2:8080",
                false,
                false,
                "http://10.0.0.2:8080",
                false,
            ),
            ("https://n1:8443", false, false, "https://n1:8443", false),
        ] {
            assert_eq!(
                super::probe_base_url(url, auto, tls),
                Some(super::ProbeBase {
                    url: want_url.to_string(),
                    auto_tls: want_auto
                }),
                "{url} auto={auto} tls={tls}"
            );
        }
        assert_eq!(super::probe_base_url("http://h:65000", true, true), None);
    }
}

#[cfg(test)]
mod session_bound_sse_tests {
    use nano_server_net::security::session::{SESSION_RECHECK, SessionHandle, SessionStore};

    use super::*;

    fn session() -> (Arc<SessionStore>, String, SessionHandle) {
        let store = Arc::new(SessionStore::new(Duration::from_secs(600)));
        let alice = nano_server_net::security::Principal::new(
            "alice",
            nano_server_net::security::PrincipalKind::User,
            "basic",
        );
        let n = store.create(alice, None).unwrap();
        let h = SessionHandle::capture(store.clone(), &n.id).unwrap();
        (store, n.id, h)
    }

    /// #2706: logout ends a session-bound SSE stream that would otherwise
    /// deliver forever.
    #[tokio::test]
    async fn logout_ends_a_session_bound_stream() {
        let (store, id, h) = session();
        let mut s = Box::pin(session_bound(
            futures_util::stream::repeat(1u8).then(|x| async move {
                tokio::time::sleep(Duration::from_millis(50)).await;
                x
            }),
            Some(axum::Extension(h)),
        ));
        assert_eq!(s.next().await, Some(1));
        store.remove(&id);
        let ended = tokio::time::timeout(SESSION_RECHECK * 3, async {
            while s.next().await.is_some() {}
        })
        .await;
        assert!(ended.is_ok(), "stream must end after logout");
    }

    /// A sink whose peer has stopped reading: never ready.
    struct Stalled;
    impl<T> futures_util::Sink<T> for Stalled {
        type Error = ();
        fn poll_ready(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), ()>> {
            std::task::Poll::Pending
        }
        fn start_send(self: std::pin::Pin<&mut Self>, _: T) -> Result<(), ()> {
            Ok(())
        }
        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), ()>> {
            std::task::Poll::Pending
        }
        fn poll_close(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), ()>> {
            std::task::Poll::Pending
        }
    }

    /// #2706: revocation tears a WS tunnel down even when both peers have
    /// stopped reading (forwarding sends, the close frame and the final
    /// closes all block).
    #[tokio::test]
    async fn ws_tunnel_revocation_is_bounded_when_peers_stop_reading() {
        type T = tokio_tungstenite::tungstenite::Message;
        let browser_rx =
            futures_util::stream::repeat_with(|| Ok::<_, ()>(Message::Text("b".into())));
        let upstream_rx = futures_util::stream::repeat_with(|| Ok::<_, ()>(T::Text("u".into())));
        let done = tokio::time::timeout(
            WS_CLOSE_GRACE * 5,
            ws_bridge_halves(
                Stalled,
                browser_rx,
                Stalled,
                upstream_rx,
                tokio::time::sleep(Duration::from_millis(20)),
            ),
        )
        .await;
        assert!(
            done.is_ok(),
            "revoked tunnel must shut down despite stalled peers"
        );
    }

    /// A stream admitted without a session is not cut off.
    #[tokio::test]
    async fn sessionless_stream_is_unaffected() {
        let mut s = Box::pin(session_bound(futures_util::stream::iter([1u8, 2]), None));
        assert_eq!(s.next().await, Some(1));
        assert_eq!(s.next().await, Some(2));
        assert_eq!(s.next().await, None);
    }

    /// Class guard: every long-lived streaming response (SSE or a streamed
    /// body) in any source file of this crate is session-bound.
    #[test]
    fn every_streaming_response_is_session_bound() {
        let sources: &[(&str, &str)] = &[
            ("lib.rs", include_str!("lib.rs")),
            ("agent_brief.rs", include_str!("agent_brief.rs")),
            ("app_log.rs", include_str!("app_log.rs")),
            ("cache_policy.rs", include_str!("cache_policy.rs")),
            ("config.rs", include_str!("config.rs")),
            ("connectors.rs", include_str!("connectors.rs")),
            ("extensions.rs", include_str!("extensions.rs")),
            ("history.rs", include_str!("history.rs")),
            ("log_tail.rs", include_str!("log_tail.rs")),
            ("local_operator.rs", include_str!("local_operator.rs")),
            ("projects.rs", include_str!("projects.rs")),
            ("pty.rs", include_str!("pty.rs")),
            ("server_update.rs", include_str!("server_update.rs")),
            ("standalone.rs", include_str!("standalone.rs")),
            ("terminal_settings.rs", include_str!("terminal_settings.rs")),
            ("trigger_sources.rs", include_str!("trigger_sources.rs")),
            ("triggers.rs", include_str!("triggers.rs")),
            ("urban.rs", include_str!("urban.rs")),
            ("worker_export.rs", include_str!("worker_export.rs")),
            ("workers.rs", include_str!("workers.rs")),
            ("workspace.rs", include_str!("workspace.rs")),
        ];
        // The list above must cover every top-level source file.
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        for e in std::fs::read_dir(&dir).unwrap() {
            let n = e.unwrap().file_name().into_string().unwrap();
            if n.ends_with(".rs") {
                assert!(
                    sources.iter().any(|(f, _)| *f == n),
                    "{n} is not scanned by this guard"
                );
            }
        }
        let needles = [concat!("Sse::", "new("), concat!("Body::", "from_stream(")];
        for (file, src) in sources {
            for (i, line) in src.lines().enumerate() {
                if needles.iter().any(|n| line.contains(n)) {
                    assert!(
                        line.contains("session_bound("),
                        "{file}:{}: streaming response not wrapped in session_bound",
                        i + 1
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod log_tail_guard_tests {
    /// #3822: every log-tail SSE route admits through `log_tail::admit` and is
    /// bounded by `log_tail::bound`, so a new `/logs` route cannot ship unbounded.
    #[test]
    fn every_log_route_is_bounded() {
        let src = include_str!("lib.rs");
        let needle = concat!("/logs\"", ", get(");
        let routes = src.matches(needle).count();
        assert!(routes >= 2, "expected the worker and project log routes");
        assert_eq!(
            src.matches(concat!("log_tail::", "admit()?")).count(),
            routes
        );
        assert_eq!(
            src.matches(concat!("log_tail::", "bound(stream")).count(),
            routes
        );
    }
}

#[cfg(test)]
mod probed_run_tests {
    use super::same_app_run;

    /// Issue #2917: a mode verdict binds only to the identical run; a restart
    /// (new pid or start time) or an unknown identity never matches.
    #[test]
    fn same_app_run_requires_identical_known_runs() {
        assert!(same_app_run(Some((7, 100)), Some((7, 100))));
        assert!(!same_app_run(Some((7, 100)), Some((8, 100))));
        assert!(!same_app_run(Some((7, 100)), Some((7, 101))));
        assert!(!same_app_run(None, Some((7, 100))));
        assert!(!same_app_run(Some((7, 100)), None));
        assert!(!same_app_run(None, None));
    }
}
