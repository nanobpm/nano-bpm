//! Post-quantum peer TLS.
//!
//! * Key exchange (issue #2451): two cluster nodes negotiate the hybrid
//!   `X25519MLKEM768`; `require` refuses a classical-only peer; a
//!   classical-only peer still connects to a `prefer` node.
//! * Signatures (issue #2454): auto mode authenticates with ECDSA P-384 by
//!   default (so a rolling upgrade from the previous release needs no
//!   configuration) and with ML-DSA-65 when opted in, end to end over the
//!   `/cluster` listener; files mode loads rcgen-issued ML-DSA material; the
//!   side-channel hardening (signature cap, pre-handshake admission, hedged
//!   signing, CA key never signing handshakes) holds.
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

// ---------------------------------------------------------------------------
// ML-DSA signatures (issue #2454).
// ---------------------------------------------------------------------------

use nano_server_net::cluster_ca::{self, SigAlg};
use nano_server_net::cluster_link::{self, Admission, LinkSecurity};
use nano_server_net::cluster_tls::{AutoOptions, AutoTls, ServedStream, TlsListener};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

fn node(secret: &[u8], label: &str, alg: SigAlg, cap: u64) -> AutoTls {
    node_with(secret, label, alg, cap, false)
}

fn node_with(secret: &[u8], label: &str, alg: SigAlg, cap: u64, trust_legacy: bool) -> AutoTls {
    AutoTls::from_secret_with(
        secret,
        label,
        AutoOptions {
            alg,
            max_signatures: cap,
            trust_legacy,
            enforce: true,
        },
    )
    .unwrap()
}

/// A running `/cluster` TLS listener for `server` behind `admission`.
async fn cluster_listener(
    server: Arc<rustls::ServerConfig>,
    admission: Admission,
) -> (std::net::SocketAddr, TlsListener) {
    let tcp = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = tcp.local_addr().unwrap();
    let listener = TlsListener::with_admission(tcp, server, Arc::new(admission)).unwrap();
    (addr, listener)
}

/// An established, echoing link from `client` to the listener at `addr`;
/// returns the client stream and what the client saw negotiated.
async fn dial(
    addr: std::net::SocketAddr,
    client: Arc<rustls::ClientConfig>,
) -> Option<(
    tokio_rustls::client::TlsStream<tokio::net::TcpStream>,
    LinkSecurity,
)> {
    let stream = tokio::net::TcpStream::connect(addr).await.ok()?;
    let name = rustls::pki_types::ServerName::try_from("10.0.0.7").unwrap();
    let tls = tokio::time::timeout(
        Duration::from_secs(10),
        tokio_rustls::TlsConnector::from(client).connect(name, stream),
    )
    .await
    .ok()?
    .ok()?;
    let sec = cluster_link::describe(tls.get_ref().1);
    Some((tls, sec))
}

/// Accepts one connection on `listener` and echoes one byte on it in the
/// background; returns what the server saw negotiated.
async fn accept_echo(listener: &mut TlsListener) -> LinkSecurity {
    use axum::serve::Listener as _;
    let (served, _) = tokio::time::timeout(Duration::from_secs(10), listener.accept())
        .await
        .expect("listener accepted no link");
    let ServedStream::Tls(mut tls) = served else {
        panic!("a cluster link was served as plaintext");
    };
    let sec = cluster_link::describe(tls.get_ref().1);
    tokio::spawn(async move {
        let mut b = [0u8; 1];
        while tls.read_exact(&mut b).await.is_ok() {
            if tls.write_all(&b).await.is_err() {
                break;
            }
        }
    });
    sec
}

async fn echo(tls: &mut tokio_rustls::client::TlsStream<tokio::net::TcpStream>) -> bool {
    let mut b = [0u8; 1];
    tls.write_all(b"x").await.is_ok() && tls.read_exact(&mut b).await.is_ok() && b == *b"x"
}

/// The guard: with `NANOBPMN_CLUSTER_TLS_SIG=mldsa65` auto mode signs with
/// ML-DSA-65 and exchanges keys with the hybrid ML-KEM group, end to end over
/// the `/cluster` listener, in both directions of mutual TLS. A dependency or
/// refactor that silently downgrades either fails here.
#[tokio::test]
async fn auto_mode_mutual_handshake_is_ml_dsa_65_end_to_end() {
    let a = node(b"pq-secret", "0", SigAlg::MlDsa65, 1000);
    let b = node(b"pq-secret", "1", SigAlg::MlDsa65, 1000);
    assert_eq!(a.alg(), SigAlg::MlDsa65, "opted-in signature algorithm");
    let (addr, mut listener) = cluster_listener(
        a.server_config(PqMode::Prefer).unwrap(),
        Admission::default(),
    )
    .await;
    let (dialled, accepted) = tokio::join!(
        dial(addr, b.client_config(PqMode::Prefer).unwrap()),
        accept_echo(&mut listener)
    );
    let (mut tls, client_saw) = dialled.expect("peers with one secret link");
    assert!(echo(&mut tls).await);
    // The client saw the server's ML-DSA-65 CertificateVerify, the server the
    // client's; both negotiated the hybrid group.
    for sec in [&client_saw, &accepted] {
        assert_eq!(sec.peer_signature, "ML_DSA_65", "{sec:?}");
        assert_eq!(sec.key_exchange, "X25519MLKEM768", "{sec:?}");
    }
    let metrics = cluster_link::prometheus_text();
    assert!(
        metrics.contains("peer_signature=\"ML_DSA_65\",key_exchange=\"X25519MLKEM768\""),
        "{metrics}"
    );
}

/// Two nodes derive the same ML-DSA CA from one secret (so they link), and a
/// node holding another secret is refused in both directions.
#[tokio::test]
async fn derivation_is_shared_across_nodes_and_other_secret_is_refused() {
    let a = cluster_ca::derive_ca(b"pq-secret", SigAlg::MlDsa65).unwrap();
    let b = cluster_ca::derive_ca(b"pq-secret", SigAlg::MlDsa65).unwrap();
    assert_eq!(a.spki_der(), b.spki_der());
    let node_a = node(b"pq-secret", "0", SigAlg::MlDsa65, 1000);
    let stranger = node(b"other-secret", "9", SigAlg::MlDsa65, 1000);
    let (addr, mut listener) = cluster_listener(
        node_a.server_config(PqMode::Prefer).unwrap(),
        Admission::default(),
    )
    .await;
    let mut accepting = Box::pin(accept_echo(&mut listener));
    let dialled = tokio::select! {
        d = dial(addr, stranger.client_config(PqMode::Prefer).unwrap()) => d,
        _ = &mut accepting => panic!("a stranger's link was accepted"),
    };
    // The client may finish its half before the server rejects its
    // certificate; the link must not carry data either way.
    if let Some((mut tls, _)) = dialled {
        assert!(!echo(&mut tls).await, "a stranger's link carried data");
    }
    let (addr2, _l2) = cluster_listener(
        stranger.server_config(PqMode::Prefer).unwrap(),
        Admission::default(),
    )
    .await;
    assert!(
        dial(addr2, node_a.client_config(PqMode::Prefer).unwrap())
            .await
            .is_none(),
        "a server with another secret is refused by the uplink"
    );
}

/// Rolling upgrade: an `mldsa65` node with
/// `NANOBPMN_CLUSTER_TLS_TRUST_LEGACY=true` links with an `ecdsa-p384` node,
/// each side verifying the other's own algorithm.
#[tokio::test]
async fn ecdsa_p384_fallback_links_with_a_trust_legacy_ml_dsa_node() {
    let pq = node_with(b"pq-secret", "0", SigAlg::MlDsa65, 1000, true);
    let classic = node(b"pq-secret", "1", SigAlg::EcdsaP384, 1000);
    assert_eq!(
        cluster_ca::cert_sig_alg(&classic.current_leaf()).unwrap(),
        Some(SigAlg::EcdsaP384)
    );
    let (addr, mut listener) = cluster_listener(
        classic.server_config(PqMode::Prefer).unwrap(),
        Admission::default(),
    )
    .await;
    let (dialled, accepted) = tokio::join!(
        dial(addr, pq.client_config(PqMode::Prefer).unwrap()),
        accept_echo(&mut listener)
    );
    let (mut tls, client_saw) = dialled.expect("mixed-algorithm peers link");
    assert!(echo(&mut tls).await);
    assert_eq!(client_saw.peer_signature, "ECDSA_NISTP384_SHA384");
    assert_eq!(accepted.peer_signature, "ML_DSA_65");
}

/// Without `NANOBPMN_CLUSTER_TLS_TRUST_LEGACY`, an `mldsa65` node trusts
/// only ML-DSA-65 CAs: a P-384 peer is refused in both directions, while an
/// `ecdsa-p384` node still trusts both.
#[tokio::test]
async fn ml_dsa_node_refuses_a_p384_peer_without_trust_legacy() {
    let pq = node(b"pq-secret", "0", SigAlg::MlDsa65, 1000);
    let classic = node(b"pq-secret", "1", SigAlg::EcdsaP384, 1000);
    // mldsa65 client dialling a P-384 server.
    let (addr, mut listener) = cluster_listener(
        classic.server_config(PqMode::Prefer).unwrap(),
        Admission::default(),
    )
    .await;
    let dialled = tokio::select! {
        d = dial(addr, pq.client_config(PqMode::Prefer).unwrap()) => d,
        _ = accept_echo(&mut listener) => panic!("server accepted an untrusted link"),
    };
    assert!(dialled.is_none(), "a P-384 server must be refused");
    // P-384 client dialling an mldsa65 server.
    let (addr, mut listener) = cluster_listener(
        pq.server_config(PqMode::Prefer).unwrap(),
        Admission::default(),
    )
    .await;
    let client = classic.client_config(PqMode::Prefer).unwrap();
    let linked = tokio::select! {
        linked = async {
            match dial(addr, client).await {
                Some((mut tls, _)) => echo(&mut tls).await,
                None => false,
            }
        } => linked,
        _ = accept_echo(&mut listener) => panic!("server accepted an untrusted link"),
    };
    assert!(!linked, "a P-384 client must be refused");
    // The P-384 node's trust is unchanged: it still trusts the ML-DSA CA.
    assert_eq!(classic.trusted_ca_spkis().len(), 2);
    assert_eq!(pq.trusted_ca_spkis().len(), 1);
    assert_eq!(
        node_with(b"pq-secret", "2", SigAlg::MlDsa65, 1000, true)
            .trusted_ca_spkis()
            .len(),
        2
    );
}

/// Files mode with rcgen-issued ML-DSA-65 material: a CA and two leaves
/// written as PEM load and complete a mutual handshake.
#[tokio::test]
async fn files_mode_loads_rcgen_ml_dsa_material() {
    use rcgen::{
        BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
        PKCS_ML_DSA_65,
    };
    let dir = tempfile::tempdir().unwrap();
    let ca_key = KeyPair::generate_for(&PKCS_ML_DSA_65).unwrap();
    let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let issuer = Issuer::new(ca_params, ca_key);
    std::fs::write(dir.path().join("ca.pem"), ca_cert.pem()).unwrap();
    let leaf = |name: &str| {
        let mut p = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
        p.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ];
        let key = KeyPair::generate_for(&PKCS_ML_DSA_65).unwrap();
        let cert = p.signed_by(&key, &issuer).unwrap();
        std::fs::write(dir.path().join(format!("{name}.pem")), cert.pem()).unwrap();
        std::fs::write(dir.path().join(format!("{name}.key")), key.serialize_pem()).unwrap();
        ClusterTlsPaths {
            cert: Some(dir.path().join(format!("{name}.pem"))),
            key: Some(dir.path().join(format!("{name}.key"))),
            ca: Some(dir.path().join("ca.pem")),
        }
    };
    let (server, client) = (leaf("node"), leaf("client"));
    nano_server_net::cluster_tls::check_file_material(&server, time_now()).unwrap();
    let server_cfg = server_config_with_mode(&server, PqMode::Prefer)
        .unwrap()
        .unwrap();
    let client_cfg = client_config_with_mode(&client, PqMode::Prefer).unwrap();
    let (addr, mut listener) = cluster_listener(server_cfg, Admission::default()).await;
    let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
    let (dialled, accepted) = tokio::join!(
        tokio_rustls::TlsConnector::from(client_cfg).connect(name, stream),
        accept_echo(&mut listener)
    );
    let mut tls = dialled.expect("files-mode ML-DSA peers link");
    assert_eq!(
        cluster_link::describe(tls.get_ref().1).peer_signature,
        "ML_DSA_65"
    );
    assert_eq!(accepted.peer_signature, "ML_DSA_65");
    let mut b = [0u8; 1];
    tls.write_all(b"y").await.unwrap();
    tls.read_exact(&mut b).await.unwrap();
    assert_eq!(&b, b"y");
}

fn time_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
}

/// The leaf certificate the server presented on a client link.
fn server_leaf(
    tls: &tokio_rustls::client::TlsStream<tokio::net::TcpStream>,
) -> rustls::pki_types::CertificateDer<'static> {
    tls.get_ref().1.peer_certificates().unwrap()[0].clone()
}

/// #2746: crossing the signature cap in auto mode makes new handshakes
/// present a freshly issued leaf, peers accept it (they trust the derived
/// CA), and links established on the old leaf stay up.
#[tokio::test]
async fn the_signature_cap_rotates_the_leaf_and_links_survive() {
    let server = node(b"pq-secret", "0", SigAlg::MlDsa65, 3);
    let client = node(b"pq-secret", "1", SigAlg::MlDsa65, 1000);
    let first_leaf = server.current_leaf();
    let (addr, mut listener) = cluster_listener(
        server.server_config(PqMode::Prefer).unwrap(),
        Admission::default(),
    )
    .await;
    let mut links = Vec::new();
    for _ in 0..7 {
        let (d, _) = tokio::join!(
            dial(addr, client.client_config(PqMode::Prefer).unwrap()),
            accept_echo(&mut listener)
        );
        links.push(d.expect("the peer accepts every leaf").0);
    }
    let presented: Vec<_> = links.iter().map(server_leaf).collect();
    assert!(presented[..3].iter().all(|c| *c == first_leaf));
    assert!(presented[3..6].iter().all(|c| *c == presented[3]));
    assert_ne!(presented[3], first_leaf, "a new leaf after the cap");
    assert_ne!(presented[6], presented[3], "and again at the next cap");
    assert_eq!(server.cap_rotations(), 2);
    assert_eq!(server.leaf_issuances(), 3);
    assert_eq!(server.current_leaf_signatures(), 1);
    for tls in &mut links {
        assert!(echo(tls).await, "established links survive the rotation");
    }
    let metrics = cluster_link::prometheus_text();
    assert!(
        metrics.contains("nanobpm_cluster_tls_leaf_rotations_total "),
        "{metrics}"
    );
}

/// #2746: N unauthenticated handshakes (a client whose certificate this node
/// does not trust) make the CA sign at most once per `cap` handshakes, and no
/// leaf signs past its cap.
#[tokio::test]
async fn unauthenticated_handshakes_make_the_ca_sign_once_per_cap() {
    for alg in cluster_ca::ALL_SIG_ALGS {
        let cap = 2;
        let server = node(b"pq-secret", "0", alg, cap);
        let stranger = node(b"other-secret", "1", alg, 1000);
        let (addr, _listener) = cluster_listener(
            server.server_config(PqMode::Prefer).unwrap(),
            Admission::default(),
        )
        .await;
        let n = 10;
        for _ in 0..n {
            assert!(
                dial(addr, stranger.client_config(PqMode::Prefer).unwrap())
                    .await
                    .is_none(),
                "an untrusted client linked"
            );
        }
        assert_eq!(
            server.leaf_issuances(),
            1 + (n - 1) / cap,
            "{alg:?}: the CA signed once per cap"
        );
        assert_eq!(server.current_leaf_signatures(), cap, "{alg:?}");
    }
}

/// #2746: a partition heal makes peers reconnect at once; under the default
/// admission every reconnect succeeds on the first attempt.
#[tokio::test]
async fn a_reconnect_storm_after_a_partition_heal_links_first_time() {
    let server = AutoTls::from_secret(b"pq-secret", "0").unwrap();
    let client = AutoTls::from_secret(b"pq-secret", "1").unwrap();
    let (addr, mut listener) = cluster_listener(
        server.server_config(PqMode::Prefer).unwrap(),
        Admission::from_lookup(&[], |_| None).unwrap(),
    )
    .await;
    let n = 12;
    let dials =
        futures_join_all((0..n).map(|_| dial(addr, client.client_config(PqMode::Prefer).unwrap())));
    let accepts = async {
        for _ in 0..n {
            accept_echo(&mut listener).await;
        }
    };
    let (links, ()) = tokio::join!(dials, accepts);
    for (i, l) in links.into_iter().enumerate() {
        assert!(l.is_some(), "reconnect {i} refused");
    }
}

async fn futures_join_all<F>(futs: impl Iterator<Item = F>) -> Vec<F::Output>
where
    F: std::future::Future + Send + 'static,
    F::Output: Send + 'static,
{
    let handles: Vec<_> = futs.map(tokio::spawn).collect();
    let mut out = Vec::new();
    for h in handles {
        out.push(h.await.unwrap());
    }
    out
}

/// #2454 item 9: a source that is not a configured peer is closed before the
/// TLS handshake, so it never makes this node sign.
#[tokio::test]
async fn a_non_peer_address_never_triggers_a_signature() {
    let server = AutoTls::from_secret(b"pq-secret", "0").unwrap();
    let client = AutoTls::from_secret(b"pq-secret", "1").unwrap();
    // The only peer is 10.9.9.9; this test dials from 127.0.0.1.
    let gate = Admission::peers_only(
        &["http://10.9.9.9:8080".to_string()],
        Vec::new(),
        1000,
        1000,
    );
    let (addr, _listener) =
        cluster_listener(server.server_config(PqMode::Prefer).unwrap(), gate).await;
    for _ in 0..5 {
        assert!(
            dial(addr, client.client_config(PqMode::Prefer).unwrap())
                .await
                .is_none(),
            "a non-peer completed a handshake"
        );
    }
    assert_eq!(server.current_leaf_signatures(), 0, "no signature was made");
    // The same source, once allowed, links (the refusal was the gate's).
    let allowed = Admission::peers_only(
        &["http://10.9.9.9:8080".to_string()],
        vec!["127.0.0.1".parse().unwrap()],
        1000,
        1000,
    );
    let (addr, mut listener) =
        cluster_listener(server.server_config(PqMode::Prefer).unwrap(), allowed).await;
    let (d, _) = tokio::join!(
        dial(addr, client.client_config(PqMode::Prefer).unwrap()),
        accept_echo(&mut listener)
    );
    assert!(d.is_some());
    assert_eq!(server.current_leaf_signatures(), 1);
}

/// #2454 item 9: handshakes beyond the per-source rate are refused before
/// the handshake, without a signature.
#[tokio::test]
async fn handshakes_beyond_the_source_rate_are_refused_unsigned() {
    let server = AutoTls::from_secret(b"pq-secret", "0").unwrap();
    let client = AutoTls::from_secret(b"pq-secret", "1").unwrap();
    let (addr, mut listener) = cluster_listener(
        server.server_config(PqMode::Prefer).unwrap(),
        Admission::rate_limit_only(0, 2), // no refill: the burst alone decides
    )
    .await;
    for _ in 0..2 {
        let (d, _) = tokio::join!(
            dial(addr, client.client_config(PqMode::Prefer).unwrap()),
            accept_echo(&mut listener)
        );
        assert!(d.is_some());
    }
    assert!(
        dial(addr, client.client_config(PqMode::Prefer).unwrap())
            .await
            .is_none(),
        "the burst is exhausted"
    );
    assert_eq!(server.current_leaf_signatures(), 2);
}

/// #2454 item 11: across first issue and scheduled rotations, the handshake
/// key is never a derived CA key.
#[tokio::test]
async fn the_ca_key_never_signs_handshakes() {
    for alg in cluster_ca::ALL_SIG_ALGS {
        let n = node(b"pq-secret", "0", alg, 1);
        let client = node(b"pq-secret", "1", alg, 1000);
        let (addr, mut listener) = cluster_listener(
            n.server_config(PqMode::Prefer).unwrap(),
            Admission::default(),
        )
        .await;
        for _ in 0..3 {
            let leaf_spki = cluster_ca::cert_spki_der(&n.current_leaf()).unwrap();
            assert!(!n.trusted_ca_spkis().contains(&leaf_spki), "{alg:?}");
            let (d, _) = tokio::join!(
                dial(addr, client.client_config(PqMode::Prefer).unwrap()),
                accept_echo(&mut listener)
            );
            assert!(d.is_some());
            n.rotate_now(time::OffsetDateTime::now_utc()).unwrap();
        }
        assert_eq!(n.leaf_issuances(), 4, "{alg:?}");
    }
}

// ---------------------------------------------------------------------------
// Mixed-version interop with the previous, ECDSA-only release (#2454).
// ---------------------------------------------------------------------------

/// A node of the previous release, rebuilt from its wire contract: it trusts
/// only the P-384 CA derived under `nanobpm/cluster-ca/v1` (the derivation is
/// pinned unchanged by `cluster_ca`'s `derivation_known_answer`), presents a
/// P-384 leaf issued by it, and can verify ECDSA P-384 signatures only (no
/// ML-DSA).
struct PreviousRelease {
    server: Arc<rustls::ServerConfig>,
    client: Arc<rustls::ClientConfig>,
}

fn previous_release(secret: &[u8]) -> PreviousRelease {
    let ca = cluster_ca::derive_ca(secret, SigAlg::EcdsaP384).unwrap();
    let leaf = cluster_ca::auto_leaf(&ca, "previous", time::OffsetDateTime::now_utc()).unwrap();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(ca.cert_der()).unwrap();
    let roots = Arc::new(roots);
    let mut provider = nano_tls::provider_for(PqMode::Prefer);
    let mapping: Vec<_> = provider
        .signature_verification_algorithms
        .mapping
        .iter()
        .filter(|(s, _)| *s == rustls::SignatureScheme::ECDSA_NISTP384_SHA384)
        .cloned()
        .collect();
    provider.signature_verification_algorithms.mapping = Box::leak(mapping.into_boxed_slice());
    let provider = Arc::new(provider);
    let chain = vec![leaf.cert.clone(), ca.cert_der()];
    let client_verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
        Arc::clone(&roots),
        Arc::clone(&provider),
    )
    .build()
    .unwrap();
    let server = rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_client_cert_verifier(client_verifier)
        .with_single_cert(chain.clone(), leaf.key.clone_key())
        .unwrap();
    let server_verifier =
        rustls::client::WebPkiServerVerifier::builder_with_provider(roots, Arc::clone(&provider))
            .build()
            .unwrap();
    let client = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_webpki_verifier(server_verifier)
        .with_client_auth_cert(chain, leaf.key)
        .unwrap();
    PreviousRelease {
        server: Arc::new(server),
        client: Arc::new(client),
    }
}

/// Dials `addr` naming the auto-mode identity, as an auto-mode uplink does.
async fn dial_auto_name(
    addr: std::net::SocketAddr,
    client: Arc<rustls::ClientConfig>,
) -> Option<tokio_rustls::client::TlsStream<tokio::net::TcpStream>> {
    let stream = tokio::net::TcpStream::connect(addr).await.ok()?;
    let name = rustls::pki_types::ServerName::try_from(cluster_ca::AUTO_SERVER_NAME).unwrap();
    tokio::time::timeout(
        Duration::from_secs(10),
        tokio_rustls::TlsConnector::from(client).connect(name, stream),
    )
    .await
    .ok()?
    .ok()
}

/// A node of this version with `NANOBPMN_CLUSTER_TLS_SIG=ecdsa-p384` and a
/// node of the ECDSA-only release form a cluster: each dials the other and
/// both directions authenticate with ECDSA P-384. Since #2745 the default is
/// `mldsa65`, so this is the escape hatch for a cluster still on that release.
#[tokio::test]
async fn ecdsa_p384_node_links_with_the_ecdsa_only_release_both_ways() {
    let old = previous_release(b"pq-secret");
    let new = node(b"pq-secret", "1", SigAlg::EcdsaP384, 1000);
    assert_eq!(new.alg(), SigAlg::EcdsaP384);
    // previous release -> this version
    let (addr, mut listener) = cluster_listener(
        new.server_config(PqMode::Prefer).unwrap(),
        Admission::default(),
    )
    .await;
    let (dialled, accepted) = tokio::join!(
        dial_auto_name(addr, Arc::clone(&old.client)),
        accept_echo(&mut listener)
    );
    let mut tls = dialled.expect("the previous release dials this version");
    assert!(echo(&mut tls).await);
    assert_eq!(accepted.peer_signature, "ECDSA_NISTP384_SHA384");
    // this version -> previous release
    let tcp = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = tcp.local_addr().unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::clone(&old.server));
    let server = tokio::spawn(async move {
        let (s, _) = tcp.accept().await.unwrap();
        let mut tls = acceptor
            .accept(s)
            .await
            .expect("the previous release accepts");
        let mut b = [0u8; 1];
        tls.read_exact(&mut b).await.unwrap();
        tls.write_all(&b).await.unwrap();
        tls.flush().await.unwrap();
    });
    let (mut tls, saw) = dial(addr, new.client_config(PqMode::Prefer).unwrap())
        .await
        .expect("this version dials the previous release");
    assert!(echo(&mut tls).await);
    assert_eq!(saw.peer_signature, "ECDSA_NISTP384_SHA384");
    server.await.unwrap();
}

/// Since #2745 a node with no configuration signs with ML-DSA-65.
#[test]
fn default_node_signs_with_ml_dsa_65() {
    let n = AutoTls::from_secret(b"pq-secret", "1").unwrap();
    assert_eq!(n.alg(), SigAlg::MlDsa65);
    assert_eq!(
        cluster_ca::cert_sig_alg(&n.current_leaf()).unwrap(),
        Some(SigAlg::MlDsa65)
    );
}

/// Accepts one connection on `listener` within a short deadline; `None` when
/// none was served.
async fn accept_one(listener: &mut TlsListener) -> Option<ServedStream> {
    use axum::serve::Listener as _;
    tokio::time::timeout(Duration::from_secs(3), listener.accept())
        .await
        .ok()
        .map(|(served, _)| served)
}

/// #3045, enabled but not enforced (`NANOBPMN_CLUSTER_TLS_ENFORCE=false`):
/// the internal listener serves a plaintext peer (a node that has not enabled
/// cluster TLS yet) AND a mutual-TLS peer on one port; the enforced listener
/// drops the same plaintext peer before any HTTP is read.
#[tokio::test]
async fn not_enforced_listener_serves_plaintext_and_tls_enforced_drops_plaintext() {
    let a = node(b"rollout", "0", SigAlg::MlDsa65, 1000);
    let b = node(b"rollout", "1", SigAlg::MlDsa65, 1000);
    let tcp = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = tcp.local_addr().unwrap();
    let mut relaxed = TlsListener::with_plaintext_peers_admission(
        tcp,
        a.server_config(PqMode::Prefer).unwrap(),
        Arc::new(Admission::default()),
    )
    .unwrap();
    // A plaintext peer (an old or `off` node) is served as plaintext.
    let mut plain = tokio::net::TcpStream::connect(addr).await.unwrap();
    plain.write_all(b"GET /cluster HTTP/1.1\r\n").await.unwrap();
    assert!(matches!(
        accept_one(&mut relaxed).await,
        Some(ServedStream::Plain(_))
    ));
    // A TLS peer is still authenticated with mutual TLS on the same port.
    let (dialled, accepted) = tokio::join!(
        dial(addr, b.client_config(PqMode::Prefer).unwrap()),
        accept_echo(&mut relaxed)
    );
    let (mut tls, _) = dialled.expect("a TLS peer links to a not-enforced node");
    assert!(echo(&mut tls).await);
    assert_eq!(accepted.peer_signature, "ML_DSA_65");

    // Enforced (the default): the same plaintext peer is dropped.
    let (addr2, mut enforced) = cluster_listener(
        a.server_config(PqMode::Prefer).unwrap(),
        Admission::default(),
    )
    .await;
    let mut plain2 = tokio::net::TcpStream::connect(addr2).await.unwrap();
    plain2
        .write_all(b"GET /cluster HTTP/1.1\r\n")
        .await
        .unwrap();
    assert!(accept_one(&mut enforced).await.is_none());
}

/// #3045: a not-enforced listener still gates plaintext peers through the
/// cluster admission (non-peer source filter), so relaxing TLS never opens
/// `/cluster` to arbitrary sources.
#[tokio::test]
async fn not_enforced_listener_refuses_a_plaintext_non_peer() {
    let a = node(b"rollout", "0", SigAlg::MlDsa65, 1000);
    let tcp = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = tcp.local_addr().unwrap();
    // The only peer is 10.0.0.9: loopback is not a peer source.
    let admission = Admission::peers_only(&["http://10.0.0.9:8080".to_string()], vec![], 100, 100);
    let mut relaxed = TlsListener::with_plaintext_peers_admission(
        tcp,
        a.server_config(PqMode::Prefer).unwrap(),
        Arc::new(admission),
    )
    .unwrap();
    let mut plain = tokio::net::TcpStream::connect(addr).await.unwrap();
    plain.write_all(b"GET /cluster HTTP/1.1\r\n").await.unwrap();
    assert!(accept_one(&mut relaxed).await.is_none());
}

/// `NANOBPMN_CLUSTER_TLS_ENFORCE` defaults on, parses `true`/`false`/`1`/`0`
/// and refuses anything else (#3045).
#[test]
fn enforce_env_parsing() {
    let parse = |v: Option<&str>| {
        AutoOptions::from_lookup(|n| {
            (n == nano_server_net::cluster_tls::CLUSTER_TLS_ENFORCE_ENV)
                .then_some(v)
                .flatten()
                .map(String::from)
        })
    };
    assert!(parse(None).unwrap().enforce);
    assert!(parse(Some(" ")).unwrap().enforce);
    assert!(!parse(Some("FALSE")).unwrap().enforce);
    assert!(!parse(Some("0")).unwrap().enforce);
    assert!(parse(Some("true")).unwrap().enforce);
    let e = parse(Some("maybe")).unwrap_err();
    assert!(e.contains("NANOBPMN_CLUSTER_TLS_ENFORCE"), "{e}");
}
