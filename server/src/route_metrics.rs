//! Per-route HTTP request count and duration metrics for `/metrics` (#3103).
//!
//! A `Router::layer` middleware records, for every routed request, the
//! method, the **route template** (axum's [`MatchedPath`], e.g.
//! `/v2/process-instances/search` or `/v2/jobs/{jobKey}/completion` — never
//! the raw URI, so cardinality is bounded by the route table) and the status
//! class (`2xx` … `5xx`). [`render`] emits them as a Prometheus counter
//! (`nanobpm_http_requests_total`) and histogram
//! (`nanobpm_http_request_duration_seconds`). Requests no route matched are
//! folded into one `route="unmatched"` series.
//!
//! The same middleware logs every request slower than the slow-request
//! threshold (#3664) as one `WARN` line with its route template, method,
//! status, duration and caller (peer address and `User-Agent`), so a hot path
//! is attributable to a route and a client without a profiler. The threshold
//! is `NANOBPM_SLOW_REQUEST_MS` (default 1000 ms; `0` disables the log).

use std::{
    collections::BTreeMap,
    sync::{Mutex, OnceLock},
    time::Instant,
};

use axum::{
    extract::{MatchedPath, Request},
    middleware::Next,
    response::Response,
};

/// Histogram upper bounds in seconds (`+Inf` is implicit).
const BUCKETS: [f64; 12] = [
    0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 10.0,
];

/// `(method, route template, status class)`.
type SeriesKey = (String, String, &'static str);

#[derive(Default, Clone)]
struct Series {
    count: u64,
    sum_seconds: f64,
    /// Non-cumulative per-bucket counts; index `BUCKETS.len()` is `+Inf`.
    buckets: [u64; BUCKETS.len() + 1],
}

impl Series {
    fn observe(&mut self, seconds: f64) {
        self.count = self.count.saturating_add(1);
        self.sum_seconds += seconds;
        let slot = BUCKETS
            .iter()
            .position(|b| seconds <= *b)
            .unwrap_or(BUCKETS.len());
        self.buckets[slot] = self.buckets[slot].saturating_add(1);
    }
}

/// A set of per-route series. The process-wide instance backs the middleware;
/// tests build their own.
#[derive(Default)]
pub struct RouteMetrics {
    series: Mutex<BTreeMap<SeriesKey, Series>>,
}

fn status_class(status: u16) -> &'static str {
    match status / 100 {
        1 => "1xx",
        2 => "2xx",
        3 => "3xx",
        4 => "4xx",
        _ => "5xx",
    }
}

impl RouteMetrics {
    /// Records one request.
    pub fn observe(&self, method: &str, route: &str, status: u16, seconds: f64) {
        let key = (method.to_string(), route.to_string(), status_class(status));
        self.series
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(key)
            .or_default()
            .observe(seconds);
    }

    /// The Prometheus text exposition of every recorded series (HELP/TYPE
    /// headers always present, so the families are discoverable before the
    /// first request).
    pub fn render(&self) -> String {
        use std::fmt::Write as _;
        let snapshot: Vec<(SeriesKey, Series)> = self
            .series
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let mut out = String::from(
            "# HELP nanobpm_http_requests_total HTTP requests served, by method, \
             route template and status class.\n\
             # TYPE nanobpm_http_requests_total counter\n",
        );
        for ((method, route, class), s) in &snapshot {
            let _ = writeln!(
                out,
                "nanobpm_http_requests_total{{method=\"{method}\",route=\"{}\",status=\"{class}\"}} {}",
                escape(route),
                s.count
            );
        }
        out.push_str(
            "# HELP nanobpm_http_request_duration_seconds HTTP request duration \
             (handler and inner middleware), by method, route template and \
             status class.\n\
             # TYPE nanobpm_http_request_duration_seconds histogram\n",
        );
        for ((method, route, class), s) in &snapshot {
            let labels = format!(
                "method=\"{method}\",route=\"{}\",status=\"{class}\"",
                escape(route)
            );
            let mut cumulative = 0u64;
            for (i, bound) in BUCKETS.iter().enumerate() {
                cumulative = cumulative.saturating_add(s.buckets[i]);
                let _ = writeln!(
                    out,
                    "nanobpm_http_request_duration_seconds_bucket{{{labels},le=\"{bound}\"}} {cumulative}"
                );
            }
            let _ = writeln!(
                out,
                "nanobpm_http_request_duration_seconds_bucket{{{labels},le=\"+Inf\"}} {}",
                s.count
            );
            let _ = writeln!(
                out,
                "nanobpm_http_request_duration_seconds_sum{{{labels}}} {}",
                s.sum_seconds
            );
            let _ = writeln!(
                out,
                "nanobpm_http_request_duration_seconds_count{{{labels}}} {}",
                s.count
            );
        }
        out
    }
}

/// Escapes a Prometheus label value.
fn escape(v: &str) -> String {
    v.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

/// The bounded method label: the standard methods by name, every extension
/// method folded into `OTHER`, so a client cannot mint unbounded series.
fn method_label(m: &axum::http::Method) -> &'static str {
    use axum::http::Method;
    match *m {
        Method::GET => "GET",
        Method::POST => "POST",
        Method::PUT => "PUT",
        Method::DELETE => "DELETE",
        Method::PATCH => "PATCH",
        Method::HEAD => "HEAD",
        Method::OPTIONS => "OPTIONS",
        Method::CONNECT => "CONNECT",
        Method::TRACE => "TRACE",
        _ => "OTHER",
    }
}

/// The process-wide registry the middleware records into.
pub fn global() -> &'static RouteMetrics {
    static GLOBAL: OnceLock<RouteMetrics> = OnceLock::new();
    GLOBAL.get_or_init(RouteMetrics::default)
}

/// [`global`]'s exposition, appended to `/metrics`.
pub fn render() -> String {
    global().render()
}

/// Default slow-request threshold in milliseconds.
const DEFAULT_SLOW_REQUEST_MS: u64 = 1000;

/// Parses `NANOBPM_SLOW_REQUEST_MS`: `None` (or an unparsable value) is the
/// default; `0` disables slow-request logging (returns `None`).
fn parse_slow_request_threshold(raw: Option<&str>) -> Option<std::time::Duration> {
    let ms = raw
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_SLOW_REQUEST_MS);
    (ms > 0).then(|| std::time::Duration::from_millis(ms))
}

/// The process-wide slow-request threshold, read once from the environment.
fn slow_request_threshold() -> Option<std::time::Duration> {
    static T: OnceLock<Option<std::time::Duration>> = OnceLock::new();
    *T.get_or_init(|| {
        parse_slow_request_threshold(std::env::var("NANOBPM_SLOW_REQUEST_MS").ok().as_deref())
    })
}

/// Whether a request that took `elapsed` is logged as slow.
fn is_slow(elapsed: std::time::Duration, threshold: Option<std::time::Duration>) -> bool {
    threshold.is_some_and(|t| elapsed >= t)
}

/// The caller of a request: the peer address (when the listener registered
/// `ConnectInfo`) and the `User-Agent` (truncated, so a client cannot write an
/// unbounded log line).
fn caller_of(req: &Request) -> (String, String) {
    let peer = req
        .extensions()
        .get::<axum::extract::ConnectInfo<crate::PeerAddr>>()
        .map_or_else(|| "unknown".to_string(), |c| c.0.0.to_string());
    let agent: String = req
        .headers()
        .get(axum::http::header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("unknown")
        .chars()
        .take(128)
        .collect();
    (peer, agent)
}

/// The `Router::layer` middleware: times the request, records it under its
/// route template and logs it when it is slower than the slow-request
/// threshold.
pub async fn layer(req: Request, next: Next) -> Response {
    timed(req, next, slow_request_threshold()).await
}

/// [`layer`] with an explicit slow-request threshold (the test seam: tests
/// pass the threshold instead of mutating the cached process environment).
async fn timed(req: Request, next: Next, threshold: Option<std::time::Duration>) -> Response {
    let method = method_label(req.method()).to_string();
    let route = req
        .extensions()
        .get::<MatchedPath>()
        .map_or_else(|| "unmatched".to_string(), |m| m.as_str().to_string());
    let (peer, user_agent) = caller_of(&req);
    let started = Instant::now();
    let resp = next.run(req).await;
    let elapsed = started.elapsed();
    let status = resp.status().as_u16();
    global().observe(&method, &route, status, elapsed.as_secs_f64());
    if is_slow(elapsed, threshold) {
        tracing::warn!(
            target: "nanobpm::slow_request",
            method = %method,
            route = %route,
            status,
            duration_ms = elapsed.as_millis() as u64,
            peer = %peer,
            user_agent = %user_agent,
            "slow request"
        );
    }
    resp
}

#[cfg(test)]
mod tests {
    use axum::{Router, body::Body, routing::get};
    use tower::ServiceExt as _;

    use super::*;

    #[test]
    fn extension_methods_fold_into_other() {
        use axum::http::Method;
        assert_eq!(method_label(&Method::POST), "POST");
        for raw in ["FOO", "BAR", "PROPFIND"] {
            let m = Method::from_bytes(raw.as_bytes()).unwrap();
            assert_eq!(method_label(&m), "OTHER");
        }
    }

    #[test]
    fn slow_request_threshold_parses_default_override_and_off() {
        use std::time::Duration;
        assert_eq!(
            parse_slow_request_threshold(None),
            Some(Duration::from_millis(DEFAULT_SLOW_REQUEST_MS))
        );
        assert_eq!(
            parse_slow_request_threshold(Some(" 250 ")),
            Some(Duration::from_millis(250))
        );
        assert_eq!(parse_slow_request_threshold(Some("0")), None);
        assert_eq!(
            parse_slow_request_threshold(Some("bogus")),
            Some(Duration::from_millis(DEFAULT_SLOW_REQUEST_MS))
        );
        let t = Some(Duration::from_millis(100));
        assert!(is_slow(Duration::from_millis(100), t));
        assert!(!is_slow(Duration::from_millis(99), t));
        assert!(!is_slow(Duration::from_secs(3600), None));
    }

    #[test]
    fn caller_reads_peer_and_truncates_user_agent() {
        let mut req = axum::http::Request::get("/x")
            .header("user-agent", "a".repeat(500))
            .body(Body::empty())
            .unwrap_or_default();
        assert_eq!(caller_of(&req).0, "unknown");
        assert_eq!(caller_of(&req).1.len(), 128);
        let addr: std::net::SocketAddr = "127.0.0.1:9".parse().unwrap();
        req.extensions_mut()
            .insert(axum::extract::ConnectInfo(crate::PeerAddr(addr)));
        assert_eq!(caller_of(&req).0, "127.0.0.1:9");
    }

    #[test]
    fn renders_counts_and_cumulative_buckets() {
        let m = RouteMetrics::default();
        m.observe("POST", "/v2/process-instances/search", 200, 0.0004);
        m.observe("POST", "/v2/process-instances/search", 200, 0.3);
        m.observe("POST", "/v2/process-instances/search", 503, 0.002);
        let out = m.render();
        assert!(out.contains(
            "nanobpm_http_requests_total{method=\"POST\",route=\"/v2/process-instances/search\",status=\"2xx\"} 2\n"
        ));
        assert!(out.contains(
            "nanobpm_http_requests_total{method=\"POST\",route=\"/v2/process-instances/search\",status=\"5xx\"} 1\n"
        ));
        let labels = "method=\"POST\",route=\"/v2/process-instances/search\",status=\"2xx\"";
        assert!(out.contains(&format!(
            "nanobpm_http_request_duration_seconds_bucket{{{labels},le=\"0.001\"}} 1\n"
        )));
        assert!(out.contains(&format!(
            "nanobpm_http_request_duration_seconds_bucket{{{labels},le=\"0.25\"}} 1\n"
        )));
        assert!(out.contains(&format!(
            "nanobpm_http_request_duration_seconds_bucket{{{labels},le=\"0.5\"}} 2\n"
        )));
        assert!(out.contains(&format!(
            "nanobpm_http_request_duration_seconds_bucket{{{labels},le=\"+Inf\"}} 2\n"
        )));
        assert!(out.contains(&format!(
            "nanobpm_http_request_duration_seconds_count{{{labels}}} 2\n"
        )));
        assert!(out.contains("# TYPE nanobpm_http_request_duration_seconds histogram\n"));
    }

    /// The middleware labels a request by its route TEMPLATE, not the raw
    /// path, so per-key URIs cannot blow up the series cardinality.
    #[tokio::test]
    async fn middleware_records_the_route_template() {
        let app: Router = Router::new()
            .route("/v2/route-metrics-test/{key}", get(|| async { "ok" }))
            .layer(axum::middleware::from_fn(layer));
        for key in ["1", "2"] {
            let resp = app
                .clone()
                .oneshot(
                    axum::http::Request::get(format!("/v2/route-metrics-test/{key}"))
                        .body(Body::empty())
                        .unwrap_or_default(),
                )
                .await;
            let Ok(resp) = resp;
            assert_eq!(resp.status().as_u16(), 200);
        }
        assert!(render().contains(
            "nanobpm_http_requests_total{method=\"GET\",route=\"/v2/route-metrics-test/{key}\",status=\"2xx\"} 2\n"
        ));
    }

    /// One captured event: its level and `field -> value` map.
    type Captured = (tracing::Level, BTreeMap<String, String>);

    /// Captured `nanobpm::slow_request` events.
    #[derive(Clone, Default)]
    struct Capture(std::sync::Arc<Mutex<Vec<Captured>>>);

    struct FieldVisitor<'a>(&'a mut BTreeMap<String, String>);

    impl tracing::field::Visit for FieldVisitor<'_> {
        fn record_debug(&mut self, f: &tracing::field::Field, v: &dyn std::fmt::Debug) {
            self.0.insert(f.name().to_string(), format!("{v:?}"));
        }
        fn record_str(&mut self, f: &tracing::field::Field, v: &str) {
            self.0.insert(f.name().to_string(), v.to_string());
        }
    }

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Capture {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            if event.metadata().target() != "nanobpm::slow_request" {
                return;
            }
            let mut fields = BTreeMap::new();
            event.record(&mut FieldVisitor(&mut fields));
            self.0
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push((*event.metadata().level(), fields));
        }
    }

    /// Serves one request through the middleware with `threshold` and
    /// returns the slow-request events it emitted.
    async fn slow_events(threshold: Option<std::time::Duration>) -> Vec<Captured> {
        use tracing_subscriber::layer::SubscriberExt as _;
        let capture = Capture::default();
        let _guard =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
        let app: Router = Router::new()
            .route("/v2/slow-test/{key}", get(|| async { "ok" }))
            .layer(axum::middleware::from_fn(move |req, next| {
                timed(req, next, threshold)
            }));
        let Ok(resp) = app
            .oneshot(
                axum::http::Request::get("/v2/slow-test/7")
                    .header("user-agent", "probe/1.0")
                    .body(Body::empty())
                    .unwrap_or_default(),
            )
            .await;
        assert_eq!(resp.status().as_u16(), 200);
        capture.0.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn slow_request_logs_exactly_one_warn_with_fields() {
        let events = slow_events(Some(std::time::Duration::ZERO)).await;
        assert_eq!(events.len(), 1, "{events:?}");
        let (level, f) = &events[0];
        assert_eq!(*level, tracing::Level::WARN);
        assert_eq!(f["method"], "GET");
        assert_eq!(f["route"], "/v2/slow-test/{key}");
        assert_eq!(f["status"], "200");
        assert!(f["duration_ms"].parse::<u64>().is_ok());
        assert_eq!(f["peer"], "unknown");
        assert_eq!(f["user_agent"], "probe/1.0");
        assert_eq!(f["message"], "slow request");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn fast_request_logs_nothing() {
        let events = slow_events(Some(std::time::Duration::from_secs(3600))).await;
        assert!(events.is_empty(), "{events:?}");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn disabled_threshold_logs_nothing() {
        let events = slow_events(None).await;
        assert!(events.is_empty(), "{events:?}");
    }
}
