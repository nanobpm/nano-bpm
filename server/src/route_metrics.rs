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

/// The `Router::layer` middleware: times the request and records it under its
/// route template.
pub async fn layer(req: Request, next: Next) -> Response {
    let method = method_label(req.method()).to_string();
    let route = req
        .extensions()
        .get::<MatchedPath>()
        .map_or_else(|| "unmatched".to_string(), |m| m.as_str().to_string());
    let started = Instant::now();
    let resp = next.run(req).await;
    global().observe(
        &method,
        &route,
        resp.status().as_u16(),
        started.elapsed().as_secs_f64(),
    );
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
}
