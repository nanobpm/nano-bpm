//! The public HTTPS listener never passes the cluster admission gate
//! (PR https://github.com/nanobpm/nano-bpm/pull/2659 review): ordinary HTTPS
//! clients are not cluster peers, so a peer-only gate and the per-source
//! handshake rate limit installed for `/cluster` must not refuse them.
//!
//! Its own test binary: the gate is process-wide, so installing a restrictive
//! one here must not leak into other tests.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

use std::sync::Arc;
use std::time::Duration;

use nano_server_net::cluster_link::{Admission, install_admission};
use nano_server_net::cluster_tls::{ClusterTlsPaths, TlsListener};
use rcgen::{BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, KeyPair};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

#[tokio::test]
async fn public_https_ignores_peer_only_gate_and_handshake_rate() {
    // A peer-only gate admitting just a TEST-NET address, at one handshake
    // per source: 127.0.0.1 is neither a peer nor within the rate.
    assert!(install_admission(Admission::peers_only(
        &["https://192.0.2.1:9000".to_string()],
        Vec::new(),
        1,
        1,
    )));

    let dir = tempfile::tempdir().unwrap();
    let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca_key = KeyPair::generate_for(&rcgen::PKCS_ECDSA_P384_SHA384).unwrap();
    let ca = ca_params.self_signed(&ca_key).unwrap();
    let ca_path = dir.path().join("ca.pem");
    std::fs::write(&ca_path, ca.pem()).unwrap();
    let mut params = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    let key = KeyPair::generate_for(&rcgen::PKCS_ECDSA_P384_SHA384).unwrap();
    let issuer = rcgen::Issuer::from_ca_cert_der(ca.der(), &ca_key).unwrap();
    let cert = params.signed_by(&key, &issuer).unwrap();
    let (cert_path, key_path) = (dir.path().join("s.pem"), dir.path().join("s.key"));
    std::fs::write(&cert_path, cert.pem()).unwrap();
    std::fs::write(&key_path, key.serialize_pem()).unwrap();

    let section = nano_server_net::security::config::ServerTlsSection {
        cert: Some(cert_path),
        key: Some(key_path),
        ..Default::default()
    };
    let server = nano_server_net::public_tls::server_config(
        &section,
        &nano_server_net::security::WatchedFileFactory::default(),
    )
    .unwrap()
    .unwrap();
    let mut client = (*nano_server_net::cluster_tls::client_config_with_mode(
        &ClusterTlsPaths {
            cert: None,
            key: None,
            ca: Some(ca_path),
        },
        nano_tls::PqMode::Prefer,
    )
    .unwrap())
    .clone();
    client.resumption = rustls::client::Resumption::disabled();
    let client = Arc::new(client);

    let tcp = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut listener = TlsListener::with_loopback_plaintext(tcp, server).unwrap();
    let addr = axum::serve::Listener::local_addr(&listener).unwrap();

    // Several full handshakes: beyond the burst of one.
    for _ in 0..3 {
        let connect = tokio::spawn({
            let client = Arc::clone(&client);
            async move {
                let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
                let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
                let mut tls = tokio_rustls::TlsConnector::from(client)
                    .connect(name, stream)
                    .await
                    .expect("public HTTPS handshake must not pass the cluster gate");
                tls.write_all(b"x").await.unwrap();
                tls
            }
        });
        let (mut served, _) = tokio::time::timeout(
            Duration::from_secs(10),
            axum::serve::Listener::accept(&mut listener),
        )
        .await
        .expect("public HTTPS connection must be yielded despite the peer-only gate");
        let mut b = [0u8; 1];
        served.read_exact(&mut b).await.unwrap();
        assert_eq!(&b, b"x");
        drop(connect.await.unwrap());
    }
}
