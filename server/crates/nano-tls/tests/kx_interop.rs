//! Interop guard for issue #2581: a Nano TLS server built from
//! [`nano_tls::provider_for`] refuses a client that offers only P-256
//! (`secp256r1`) key exchange, and still accepts X25519-only and
//! secp384r1-only clients under `prefer` and `off`.
//!
//! The handshake runs fully in memory (no sockets). The fixtures in
//! `tests/fixtures/` are a throwaway P-384 test CA and a `localhost` leaf
//! signed by it (DER); they carry no secret value.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

use std::sync::Arc;

use nano_tls::{NamedGroup, PqMode, provider_for};
use rustls::crypto::aws_lc_rs;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};
use rustls::{ClientConfig, ClientConnection, RootCertStore, ServerConfig, ServerConnection};

const CA: &[u8] = include_bytes!("fixtures/ca.der");
const LEAF: &[u8] = include_bytes!("fixtures/leaf.der");
const LEAF_KEY: &[u8] = include_bytes!("fixtures/leaf.key.der");

fn server(mode: PqMode) -> ServerConnection {
    let config = ServerConfig::builder_with_provider(Arc::new(provider_for(mode)))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from(LEAF.to_vec())],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(LEAF_KEY.to_vec())),
        )
        .unwrap();
    ServerConnection::new(Arc::new(config)).unwrap()
}

/// A client offering only `group`, independent of Nano's policy.
fn client_offering_only(group: NamedGroup) -> ClientConnection {
    let mut provider = aws_lc_rs::default_provider();
    provider.kx_groups.retain(|g| g.name() == group);
    assert_eq!(provider.kx_groups.len(), 1, "provider lacks {group:?}");
    let mut roots = RootCertStore::empty();
    roots.add(CertificateDer::from(CA.to_vec())).unwrap();
    let config = ClientConfig::builder_with_provider(Arc::new(provider))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    ClientConnection::new(Arc::new(config), ServerName::try_from("localhost").unwrap()).unwrap()
}

/// Pumps the handshake in memory. Returns the negotiated group, or the first
/// TLS error either side raised.
fn handshake(
    mut client: ClientConnection,
    mut server: ServerConnection,
) -> Result<NamedGroup, rustls::Error> {
    for _ in 0..32 {
        if !client.is_handshaking() && !server.is_handshaking() {
            let group = client.negotiated_key_exchange_group().map(|g| g.name());
            return group.ok_or(rustls::Error::General("no group".into()));
        }
        let mut buf = Vec::new();
        while client.wants_write() {
            client.write_tls(&mut buf).unwrap();
        }
        let mut rd = &buf[..];
        while !rd.is_empty() {
            server.read_tls(&mut rd).unwrap();
        }
        let server_state = server.process_new_packets();
        let mut buf = Vec::new();
        while server.wants_write() {
            server.write_tls(&mut buf).unwrap();
        }
        server_state?;
        let mut rd = &buf[..];
        while !rd.is_empty() {
            client.read_tls(&mut rd).unwrap();
        }
        client.process_new_packets()?;
    }
    Err(rustls::Error::General("handshake did not finish".into()))
}

#[test]
fn p256_only_client_is_refused_in_every_mode() {
    for mode in [PqMode::Prefer, PqMode::Require, PqMode::Off] {
        let result = handshake(client_offering_only(NamedGroup::secp256r1), server(mode));
        assert!(
            matches!(result, Err(rustls::Error::PeerIncompatible(_))),
            "{}: P-256-only client was not refused for key exchange: {result:?}",
            mode.as_str()
        );
    }
}

#[test]
fn x25519_and_p384_only_clients_connect_under_prefer_and_off() {
    for mode in [PqMode::Prefer, PqMode::Off] {
        for group in [NamedGroup::X25519, NamedGroup::secp384r1] {
            let got = handshake(client_offering_only(group), server(mode));
            assert_eq!(
                got,
                Ok(group),
                "{} with {group:?}-only client",
                mode.as_str()
            );
        }
    }
}

#[test]
fn hybrid_client_negotiates_the_hybrid_under_prefer() {
    let got = handshake(
        client_offering_only(NamedGroup::X25519MLKEM768),
        server(PqMode::Prefer),
    );
    assert_eq!(got, Ok(NamedGroup::X25519MLKEM768));
}
