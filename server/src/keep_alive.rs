//! Advertise the gateway's HTTP/1.1 keep-alive window to clients (#3170).
//!
//! The gateway (hyper via `axum::serve`) keeps an idle HTTP/1.1 connection open
//! indefinitely, but without a `Keep-Alive` response header a client has to
//! guess how long that is safe. Node's `fetch` (undici) — what the c8ctl nano
//! worker fleet and the `@camunda8` SDK use — then falls back to a **4 s** idle
//! timeout and actively closes every pooled socket that sat idle longer. The
//! fleet is bursty (a reconcile wave every 30 s, a long poll per job type), so
//! each burst re-dials fresh sockets and each lull closes them client-side. On
//! loopback every active close parks the *client's* ephemeral port in TIME_WAIT
//! for 2×MSL (~30 s on macOS), and a sustained churn exhausted the whole
//! 16,384-port range (`EADDRNOTAVAIL` for every outbound connect on the host).
//!
//! Sending `Keep-Alive: timeout=N` lets undici (and any other client honouring
//! the hint) keep idle sockets for ~N s, so they survive the gap between bursts
//! and are reused instead of churned. `N` is chosen larger than every periodic
//! cadence the fleet runs (long-poll windows, the 30 s reconcile), so a steady
//! fleet holds a stable socket set.
//!
//! The header is HTTP/1.x-only: in HTTP/2 connection-specific headers are
//! forbidden (RFC 9113 §8.2.2), and a `101 Switching Protocols` upgrade or a
//! response already carrying `Connection: close` / `Keep-Alive` is left as is.

use axum::{extract::Request, middleware::Next, response::Response};
use http::{HeaderValue, StatusCode, Version, header};

/// Idle keep-alive window advertised to clients, in seconds. Must exceed the
/// fleet's periodic cadences (job long-poll windows and the 30 s worker
/// reconcile) so an idle-between-bursts socket is reused, not closed.
pub(crate) const KEEP_ALIVE_TIMEOUT_SECS: u64 = 75;

/// The fleet's worker reconcile cadence (c8ctl-plugin-nano supervisor default).
const WORKER_RECONCILE_SECS: u64 = 30;

// Compile-time guard: the advertised window must outlast the fleet's periodic
// cadences, or sockets idle between bursts are closed and re-dialled again.
const _: () = {
    assert!(KEEP_ALIVE_TIMEOUT_SECS > WORKER_RECONCILE_SECS);
    assert!(KEEP_ALIVE_TIMEOUT_SECS * 1000 > crate::DEFAULT_REQUEST_TIMEOUT_MS);
};

/// The `Keep-Alive` header value derived from [`KEEP_ALIVE_TIMEOUT_SECS`].
fn keep_alive_value() -> HeaderValue {
    HeaderValue::from_str(&format!("timeout={KEEP_ALIVE_TIMEOUT_SECS}"))
        .unwrap_or_else(|_| HeaderValue::from_static("timeout=75"))
}

/// Whether `headers` carry the `Connection` token `token` (comma-separated,
/// case-insensitive, RFC 9110 §7.6.1).
fn has_connection_token(headers: &http::HeaderMap, token: &str) -> bool {
    headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .any(|v| v.split(',').any(|t| t.trim().eq_ignore_ascii_case(token)))
}

/// Whether the request asks for a persistent connection (RFC 9112 §9.3):
/// HTTP/1.1 persists unless it sends `Connection: close`; HTTP/1.0 persists
/// only with an explicit `Connection: keep-alive`; anything else never gets
/// the hint.
fn request_persists(version: Version, headers: &http::HeaderMap) -> bool {
    if has_connection_token(headers, "close") {
        return false;
    }
    match version {
        Version::HTTP_11 => true,
        Version::HTTP_10 => has_connection_token(headers, "keep-alive"),
        _ => false,
    }
}

/// Whether a response to a request of `version` should get the hint.
fn wants_hint(version: Version, response: &Response) -> bool {
    if !matches!(version, Version::HTTP_11 | Version::HTTP_10) {
        return false;
    }
    if response.status() == StatusCode::SWITCHING_PROTOCOLS {
        return false;
    }
    let headers = response.headers();
    if headers.contains_key("keep-alive") {
        return false;
    }
    !has_connection_token(headers, "close")
}

/// `Router::layer` middleware adding `Keep-Alive: timeout=N` to HTTP/1.x
/// responses.
pub(crate) async fn layer(req: Request, next: Next) -> Response {
    let version = req.version();
    let persists = request_persists(version, req.headers());
    let mut response = next.run(req).await;
    if persists && wants_hint(version, &response) {
        response.headers_mut().insert(
            http::HeaderName::from_static("keep-alive"),
            keep_alive_value(),
        );
    }
    response
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use axum::{Router, routing::get};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;

    /// Serve `app` on an ephemeral loopback port, return its address.
    async fn spawn(app: Router) -> std::net::SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });
        addr
    }

    fn app() -> Router {
        Router::new()
            .route("/ok", get(|| async { "ok" }))
            .route(
                "/close",
                get(|| async { ([(header::CONNECTION, "close")], "bye") }),
            )
            .layer(axum::middleware::from_fn(layer))
    }

    /// Read one full response (headers + `content-length` body) off `s`.
    async fn read_response(s: &mut tokio::net::TcpStream) -> String {
        let mut buf = Vec::new();
        let mut chunk = [0u8; 1024];
        loop {
            let n = tokio::time::timeout(Duration::from_secs(5), s.read(&mut chunk))
                .await
                .unwrap()
                .unwrap();
            assert!(n > 0, "server closed the connection");
            buf.extend_from_slice(&chunk[..n]);
            let text = String::from_utf8_lossy(&buf).to_string();
            if let Some(end) = text.find("\r\n\r\n") {
                let head = text[..end].to_ascii_lowercase();
                let len = head
                    .lines()
                    .find_map(|l| l.strip_prefix("content-length:"))
                    .map(|v| v.trim().parse::<usize>().unwrap())
                    .unwrap_or(0);
                if buf.len() >= end + 4 + len {
                    return text;
                }
            }
        }
    }

    /// The defect class (#3170): a client without a server keep-alive hint
    /// closes idle sockets after its own short default and churns ephemeral
    /// ports. Every HTTP/1.1 response must advertise the window, and the
    /// connection must actually stay reusable for sequential requests.
    #[tokio::test]
    async fn http11_responses_advertise_keep_alive_and_reuse_the_connection() {
        let addr = spawn(app()).await;
        let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
        for _ in 0..3 {
            s.write_all(b"GET /ok HTTP/1.1\r\nHost: localhost\r\n\r\n")
                .await
                .unwrap();
            let resp = read_response(&mut s).await.to_ascii_lowercase();
            assert!(resp.starts_with("http/1.1 200"), "{resp}");
            assert!(
                resp.contains(&format!(
                    "\r\nkeep-alive: timeout={KEEP_ALIVE_TIMEOUT_SECS}\r\n"
                )),
                "missing keep-alive hint: {resp}"
            );
        }
    }

    #[tokio::test]
    async fn a_closing_response_gets_no_hint() {
        let addr = spawn(app()).await;
        let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
        s.write_all(b"GET /close HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        let resp = read_response(&mut s).await.to_ascii_lowercase();
        assert!(!resp.contains("keep-alive:"), "{resp}");
    }

    /// One request on a fresh socket; returns the lowercased response.
    async fn one_shot(req: &[u8]) -> String {
        let addr = spawn(app()).await;
        let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
        s.write_all(req).await.unwrap();
        read_response(&mut s).await.to_ascii_lowercase()
    }

    /// A request that requires the connection to close (RFC 9112 §9.3) must
    /// not be told the socket persists.
    #[tokio::test]
    async fn closing_requests_get_no_hint() {
        for req in [
            &b"GET /ok HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"[..],
            &b"GET /ok HTTP/1.1\r\nHost: localhost\r\nConnection: foo, Close\r\n\r\n"[..],
            &b"GET /ok HTTP/1.0\r\nHost: localhost\r\n\r\n"[..],
            &b"GET /ok HTTP/1.0\r\nHost: localhost\r\nConnection: keep-alive, close\r\n\r\n"[..],
        ] {
            let resp = one_shot(req).await;
            assert!(resp.contains(" 200 "), "{resp}");
            assert!(!resp.contains("keep-alive: timeout"), "{resp}");
        }
    }

    #[tokio::test]
    async fn http10_explicit_keep_alive_gets_the_hint() {
        let resp =
            one_shot(b"GET /ok HTTP/1.0\r\nHost: localhost\r\nConnection: Keep-Alive\r\n\r\n")
                .await;
        assert!(
            resp.contains(&format!("keep-alive: timeout={KEEP_ALIVE_TIMEOUT_SECS}")),
            "{resp}"
        );
    }

    #[test]
    fn request_persistence_follows_rfc9112() {
        let mut h = http::HeaderMap::new();
        assert!(request_persists(Version::HTTP_11, &h));
        assert!(!request_persists(Version::HTTP_10, &h));
        assert!(!request_persists(Version::HTTP_2, &h));
        h.insert(header::CONNECTION, HeaderValue::from_static("keep-alive"));
        assert!(request_persists(Version::HTTP_10, &h));
        h.insert(header::CONNECTION, HeaderValue::from_static("close"));
        assert!(!request_persists(Version::HTTP_11, &h));
    }

    #[test]
    fn http2_and_upgrades_get_no_hint() {
        let ok = Response::new(axum::body::Body::empty());
        assert!(wants_hint(Version::HTTP_11, &ok));
        assert!(!wants_hint(Version::HTTP_2, &ok));
        let mut upgrade = Response::new(axum::body::Body::empty());
        *upgrade.status_mut() = StatusCode::SWITCHING_PROTOCOLS;
        assert!(!wants_hint(Version::HTTP_11, &upgrade));
    }

    #[test]
    fn header_value_matches_the_window() {
        assert_eq!(
            keep_alive_value().to_str().unwrap(),
            format!("timeout={KEEP_ALIVE_TIMEOUT_SECS}")
        );
    }
}
