//! Post-quantum key exchange on peer TLS (issue #2451): two cluster nodes
//! negotiate the hybrid `X25519MLKEM768`; `require` refuses a classical-only
//! peer; a classical-only peer still connects to a `prefer` node.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use nano_server_net::cluster_tls::{
    ClusterTlsPaths, client_config_with_mode, server_config_with_mode,
};
use nano_tls::{NamedGroup, PqMode};

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/cluster-tls")
        .join(name)
}

fn paths(name: &str) -> ClusterTlsPaths {
    ClusterTlsPaths {
        cert: Some(fixture(&format!("{name}.pem"))),
        key: Some(fixture(&format!("{name}.key"))),
        ca: Some(fixture("ca.pem")),
    }
}

/// Handshakes a `client`-mode peer against a `server`-mode node and returns
/// the group each side negotiated, or `None` when the handshake was refused.
async fn handshake(server: PqMode, client: PqMode) -> Option<(NamedGroup, NamedGroup)> {
    let server_cfg = server_config_with_mode(&paths("node"), server)
        .unwrap()
        .unwrap();
    let client_cfg = client_config_with_mode(&paths("client"), client).unwrap();
    let tcp = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = tcp.local_addr().unwrap();
    let accept = tokio::spawn(async move {
        let (stream, _) = tcp.accept().await.unwrap();
        let tls = tokio_rustls::TlsAcceptor::from(server_cfg)
            .accept(stream)
            .await
            .ok()?;
        tls.get_ref()
            .1
            .negotiated_key_exchange_group()
            .map(|g| g.name())
    });
    let connect = async {
        let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
        let tls = tokio_rustls::TlsConnector::from(Arc::<rustls::ClientConfig>::clone(&client_cfg))
            .connect(name, stream)
            .await
            .ok()?;
        tls.get_ref()
            .1
            .negotiated_key_exchange_group()
            .map(|g| g.name())
    };
    let (client_group, server_group) = tokio::time::timeout(Duration::from_secs(10), async {
        let c = connect.await;
        (c, accept.await.unwrap())
    })
    .await
    .expect("handshake exceeded its bound");
    Some((client_group?, server_group?))
}

#[tokio::test]
async fn two_cluster_nodes_negotiate_the_hybrid_ml_kem_group() {
    let groups = handshake(PqMode::Prefer, PqMode::Prefer).await;
    assert_eq!(
        groups,
        Some((NamedGroup::X25519MLKEM768, NamedGroup::X25519MLKEM768))
    );
}

#[tokio::test]
async fn require_negotiates_the_hybrid_with_a_prefer_peer() {
    let groups = handshake(PqMode::Require, PqMode::Prefer).await;
    assert_eq!(
        groups,
        Some((NamedGroup::X25519MLKEM768, NamedGroup::X25519MLKEM768))
    );
}

#[tokio::test]
async fn require_refuses_a_classical_only_peer() {
    assert_eq!(handshake(PqMode::Require, PqMode::Off).await, None);
    assert_eq!(handshake(PqMode::Off, PqMode::Require).await, None);
}

#[tokio::test]
async fn prefer_falls_back_to_classical_for_a_classical_only_peer() {
    let (client, server) = handshake(PqMode::Prefer, PqMode::Off).await.unwrap();
    assert_eq!(client, server);
    assert_ne!(client, NamedGroup::X25519MLKEM768);
}
