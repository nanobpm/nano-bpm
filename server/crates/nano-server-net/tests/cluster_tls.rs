//! End-to-end checks of the intra-cluster TLS listener (issue #2302): a peer
//! with a certificate from the cluster CA is served; a peer with no
//! certificate, a certificate from another CA, or plaintext is refused before
//! any HTTP reaches the router.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use nano_server_net::cluster_tls::{ClusterTlsPaths, TlsListener, client_config, server_config};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/cluster-tls")
        .join(name)
}

fn paths(cert: &str, key: &str) -> ClusterTlsPaths {
    ClusterTlsPaths {
        cert: Some(fixture(&format!("{cert}.pem"))),
        key: Some(fixture(&format!("{key}.key"))),
        ca: Some(fixture("ca.pem")),
    }
}

async fn serve(server: ClusterTlsPaths) -> std::net::SocketAddr {
    let config = server_config(&server).unwrap().unwrap();
    let tcp = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let listener = TlsListener::new(tcp, config).unwrap();
    let addr = axum::serve::Listener::local_addr(&listener).unwrap();
    let app = axum::Router::new().route("/cluster", axum::routing::get(|| async { "peer-ok" }));
    tokio::spawn(async move { axum::serve(listener, app).await });
    addr
}

/// Upper bound on every network wait in these tests (issue #2422): a handshake
/// or read that never completes fails the test instead of hanging the suite.
const IO_BOUND: Duration = Duration::from_secs(10);

/// Runs `fut` within [`IO_BOUND`], failing the test on a hang.
async fn bounded<F: std::future::Future>(fut: F) -> F::Output {
    tokio::time::timeout(IO_BOUND, fut)
        .await
        .expect("network wait exceeded IO_BOUND")
}

/// Sends one HTTP request over TLS with `client`; returns the response text, or
/// `None` when the TLS session was refused.
async fn request(addr: std::net::SocketAddr, client: Arc<rustls::ClientConfig>) -> Option<String> {
    bounded(request_unbounded(addr, client)).await
}

async fn request_unbounded(
    addr: std::net::SocketAddr,
    client: Arc<rustls::ClientConfig>,
) -> Option<String> {
    let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
    let mut tls = tokio_rustls::TlsConnector::from(client)
        .connect(name, tcp)
        .await
        .ok()?;
    tls.write_all(b"GET /cluster HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .ok()?;
    let mut out = Vec::new();
    tls.read_to_end(&mut out).await.ok()?;
    Some(String::from_utf8_lossy(&out).into_owned())
}

#[tokio::test]
async fn mutual_tls_peer_from_cluster_ca_is_served() {
    let addr = serve(paths("node", "node")).await;
    let client = client_config(&paths("client", "client")).unwrap();
    let body = request(addr, client).await.expect("TLS session");
    assert!(
        body.contains("200 OK") && body.contains("peer-ok"),
        "{body}"
    );
}

#[tokio::test]
async fn peer_without_client_certificate_is_refused() {
    let addr = serve(paths("node", "node")).await;
    let client = client_config(&ClusterTlsPaths {
        ca: Some(fixture("ca.pem")),
        ..Default::default()
    })
    .unwrap();
    let got = request(addr, client).await;
    assert!(
        got.as_deref().is_none_or(|b| !b.contains("peer-ok")),
        "{got:?}"
    );
}

#[tokio::test]
async fn peer_with_certificate_from_another_ca_is_refused() {
    let addr = serve(paths("node", "node")).await;
    let client = client_config(&paths("rogue", "rogue")).unwrap();
    let got = request(addr, client).await;
    assert!(
        got.as_deref().is_none_or(|b| !b.contains("peer-ok")),
        "{got:?}"
    );
}

#[tokio::test]
async fn plaintext_request_is_refused() {
    let addr = serve(paths("node", "node")).await;
    let mut tcp = bounded(tokio::net::TcpStream::connect(addr)).await.unwrap();
    bounded(
        tcp.write_all(b"GET /cluster HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"),
    )
    .await
    .unwrap();
    let mut out = Vec::new();
    let _ = bounded(tcp.read_to_end(&mut out)).await;
    assert!(!String::from_utf8_lossy(&out).contains("peer-ok"));
}
