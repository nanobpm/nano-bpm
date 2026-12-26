//! Native TLS on the public client-facing listener (issue #2627): REST and a
//! Falcon-style WebSocket upgrade over TLS on one port, plaintext still served
//! to loopback clients, client-certificate verification, the post-quantum
//! policy shared with the cluster listener, and certificate hot reload.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::ConnectInfo;
use axum::extract::ws::WebSocketUpgrade;
use axum::routing::get;
use nano_server_net::PeerAddr;
use nano_server_net::cluster_tls::{
    ClusterTlsPaths, TlsListener, classify_first_byte, server_config_with_mode as cluster_config,
};
use nano_server_net::public_tls::{server_config, server_config_with_mode};
use nano_server_net::security::WatchedFileFactory;
use nano_server_net::security::config::{ClientAuthMode, ServerTlsSection};
use nano_tls::PqMode;
use rcgen::{
    BasicConstraints, Certificate, CertificateParams, ExtendedKeyUsagePurpose, IsCa, KeyPair,
};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

struct Ca {
    cert: Certificate,
    key: KeyPair,
}

fn make_ca(dir: &Path, name: &str) -> (Ca, PathBuf) {
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, name);
    let key = KeyPair::generate_for(&rcgen::PKCS_ECDSA_P384_SHA384).unwrap();
    let cert = params.self_signed(&key).unwrap();
    let path = dir.join(format!("{name}.pem"));
    std::fs::write(&path, cert.pem()).unwrap();
    (Ca { cert, key }, path)
}

/// Writes `<name>.pem`/`<name>.key` for a `localhost` leaf signed by `ca`.
fn leaf(dir: &Path, name: &str, ca: &Ca) -> (PathBuf, PathBuf, Vec<u8>) {
    let mut params = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
    params.extended_key_usages = vec![
        ExtendedKeyUsagePurpose::ServerAuth,
        ExtendedKeyUsagePurpose::ClientAuth,
    ];
    let key = KeyPair::generate_for(&rcgen::PKCS_ECDSA_P384_SHA384).unwrap();
    let issuer = rcgen::Issuer::from_ca_cert_der(ca.cert.der(), &ca.key).unwrap();
    let cert = params.signed_by(&key, &issuer).unwrap();
    let (c, k) = (
        dir.join(format!("{name}.pem")),
        dir.join(format!("{name}.key")),
    );
    std::fs::write(&c, cert.pem()).unwrap();
    std::fs::write(&k, key.serialize_pem()).unwrap();
    (c, k, cert.der().to_vec())
}

fn client_config(
    ca: &Path,
    identity: Option<(&Path, &Path)>,
    mode: PqMode,
) -> Arc<rustls::ClientConfig> {
    let config = nano_server_net::cluster_tls::client_config_with_mode(
        &ClusterTlsPaths {
            cert: identity.map(|(c, _)| c.to_path_buf()),
            key: identity.map(|(_, k)| k.to_path_buf()),
            ca: Some(ca.to_path_buf()),
        },
        mode,
    )
    .unwrap();
    // No session resumption: each request is a full handshake, so it sees
    // the certificate the server serves *now* (the reload test relies on it).
    let mut config = (*config).clone();
    config.resumption = rustls::client::Resumption::disabled();
    Arc::new(config)
}

fn app() -> Router {
    Router::new()
        .route("/v2/topology", get(|| async { "topology" }))
        .route(
            "/peer",
            get(
                |ConnectInfo(PeerAddr(a)): ConnectInfo<PeerAddr>| async move { a.ip().to_string() },
            ),
        )
        .route(
            "/falcon",
            get(|ws: WebSocketUpgrade| async move { ws.on_upgrade(|_socket| async {}) }),
        )
}

async fn serve(config: Arc<rustls::ServerConfig>) -> SocketAddr {
    let tcp = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let listener = TlsListener::with_loopback_plaintext(tcp, config).unwrap();
    let addr = axum::serve::Listener::local_addr(&listener).unwrap();
    tokio::spawn(async move {
        axum::serve(
            listener,
            app().into_make_service_with_connect_info::<PeerAddr>(),
        )
        .await
        .unwrap();
    });
    addr
}

const GET_TOPOLOGY: &str =
    "GET /v2/topology HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
const UPGRADE_FALCON: &str = "GET /falcon HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";

/// Sends `request` and returns the response head (and body, up to close), or
/// `None` when the TLS handshake was refused.
async fn tls_request(
    addr: SocketAddr,
    client: Arc<rustls::ClientConfig>,
    request: &str,
) -> Option<(String, Option<Vec<u8>>)> {
    tokio::time::timeout(Duration::from_secs(10), async {
        let stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
        let mut tls = tokio_rustls::TlsConnector::from(client)
            .connect(name, stream)
            .await
            .ok()?;
        let server_cert = tls
            .get_ref()
            .1
            .peer_certificates()
            .and_then(|c| c.first())
            .map(|c| c.to_vec());
        tls.write_all(request.as_bytes()).await.ok()?;
        let mut out = Vec::new();
        let mut buf = [0u8; 4096];
        loop {
            match tls.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    out.extend_from_slice(&buf[..n]);
                    if out.windows(4).any(|w| w == b"\r\n\r\n") && request.contains("Upgrade") {
                        break;
                    }
                }
            }
        }
        (!out.is_empty()).then(|| (String::from_utf8_lossy(&out).into_owned(), server_cert))
    })
    .await
    .expect("request exceeded its bound")
}

fn section(cert: &Path, key: &Path) -> ServerTlsSection {
    ServerTlsSection {
        cert: Some(cert.to_path_buf()),
        key: Some(key.to_path_buf()),
        ..Default::default()
    }
}

#[tokio::test]
async fn rest_and_falcon_websocket_over_tls_on_one_port() {
    let dir = tempfile::tempdir().unwrap();
    let (ca, ca_path) = make_ca(dir.path(), "ca");
    let (cert, key, _) = leaf(dir.path(), "server", &ca);
    let config = server_config(&section(&cert, &key), &WatchedFileFactory::default())
        .unwrap()
        .unwrap();
    let addr = serve(config).await;
    let client = client_config(&ca_path, None, PqMode::Prefer);

    let (rest, _) = tls_request(addr, client.clone(), GET_TOPOLOGY)
        .await
        .unwrap();
    assert!(rest.starts_with("HTTP/1.1 200"), "{rest}");
    assert!(rest.ends_with("topology"), "{rest}");

    let (ws, _) = tls_request(addr, client, UPGRADE_FALCON).await.unwrap();
    assert!(ws.starts_with("HTTP/1.1 101"), "wss:// upgrade: {ws}");
}

#[tokio::test]
async fn loopback_plaintext_is_still_served_on_the_tls_port() {
    let dir = tempfile::tempdir().unwrap();
    let (ca, _) = make_ca(dir.path(), "ca");
    let (cert, key, _) = leaf(dir.path(), "server", &ca);
    let config = server_config(&section(&cert, &key), &WatchedFileFactory::default())
        .unwrap()
        .unwrap();
    let addr = serve(config).await;
    let mut tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    tcp.write_all(b"GET /peer HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut out = String::new();
    tcp.read_to_string(&mut out).await.unwrap();
    assert!(out.starts_with("HTTP/1.1 200"), "{out}");
    assert!(
        out.ends_with("127.0.0.1"),
        "ConnectInfo<PeerAddr> wired: {out}"
    );
}

#[test]
fn non_loopback_plaintext_is_dropped() {
    let remote: SocketAddr = "203.0.113.7:5000".parse().unwrap();
    let local: SocketAddr = "127.0.0.1:5000".parse().unwrap();
    assert_eq!(classify_first_byte(0x16, remote, true), Some(true));
    assert_eq!(classify_first_byte(b'G', remote, true), None);
    assert_eq!(classify_first_byte(b'G', local, true), Some(false));
    assert_eq!(classify_first_byte(b'G', local, false), None);
    // Dual-stack `::` listener: IPv6 and IPv4-mapped loopback are loopback,
    // a mapped non-loopback address is not.
    for addr in ["[::1]:5000", "[::ffff:127.0.0.1]:5000"] {
        let peer: SocketAddr = addr.parse().unwrap();
        assert_eq!(classify_first_byte(b'G', peer, true), Some(false), "{addr}");
    }
    let mapped_remote: SocketAddr = "[::ffff:203.0.113.7]:5000".parse().unwrap();
    assert_eq!(classify_first_byte(b'G', mapped_remote, true), None);
}

/// The public listener's key-exchange groups are derived from the same
/// builder as the cluster listener's, in every post-quantum mode.
#[test]
fn key_exchange_groups_match_the_cluster_listener() {
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/cluster-tls");
    let cluster_paths = ClusterTlsPaths {
        cert: Some(fixtures.join("node.pem")),
        key: Some(fixtures.join("node.key")),
        ca: None,
    };
    let public = section(&fixtures.join("node.pem"), &fixtures.join("node.key"));
    let groups = |c: &rustls::ServerConfig| {
        c.crypto_provider()
            .kx_groups
            .iter()
            .map(|g| g.name())
            .collect::<Vec<_>>()
    };
    for mode in [PqMode::Off, PqMode::Prefer, PqMode::Require] {
        let public = server_config_with_mode(&public, &WatchedFileFactory::default(), mode)
            .unwrap()
            .unwrap();
        let cluster = cluster_config(&cluster_paths, mode).unwrap().unwrap();
        assert_eq!(groups(&public), groups(&cluster), "{mode:?}");
        assert!(!groups(&public).contains(&nano_tls::NamedGroup::secp256r1));
    }
}

#[tokio::test]
async fn require_refuses_a_classical_only_client_on_the_public_port() {
    let dir = tempfile::tempdir().unwrap();
    let (ca, ca_path) = make_ca(dir.path(), "ca");
    let (cert, key, _) = leaf(dir.path(), "server", &ca);
    let config = server_config_with_mode(
        &section(&cert, &key),
        &WatchedFileFactory::default(),
        PqMode::Require,
    )
    .unwrap()
    .unwrap();
    let addr = serve(config).await;
    let classical = client_config(&ca_path, None, PqMode::Off);
    assert!(tls_request(addr, classical, GET_TOPOLOGY).await.is_none());
    let hybrid = client_config(&ca_path, None, PqMode::Prefer);
    assert!(tls_request(addr, hybrid, GET_TOPOLOGY).await.is_some());
}

#[tokio::test]
async fn client_certificates_are_verified_when_required() {
    let dir = tempfile::tempdir().unwrap();
    let (ca, ca_path) = make_ca(dir.path(), "ca");
    let (rogue, _) = make_ca(dir.path(), "rogue");
    let (cert, key, _) = leaf(dir.path(), "server", &ca);
    let (w_cert, w_key, _) = leaf(dir.path(), "worker", &ca);
    let (r_cert, r_key, _) = leaf(dir.path(), "intruder", &rogue);
    let mut s = section(&cert, &key);
    s.client_ca = Some(ca_path.clone());
    s.client_auth = Some(ClientAuthMode::Required);
    let addr = serve(
        server_config(&s, &WatchedFileFactory::default())
            .unwrap()
            .unwrap(),
    )
    .await;

    let anonymous = client_config(&ca_path, None, PqMode::Prefer);
    assert!(tls_request(addr, anonymous, GET_TOPOLOGY).await.is_none());
    let intruder = client_config(&ca_path, Some((&r_cert, &r_key)), PqMode::Prefer);
    assert!(tls_request(addr, intruder, GET_TOPOLOGY).await.is_none());
    let worker = client_config(&ca_path, Some((&w_cert, &w_key)), PqMode::Prefer);
    let (ok, _) = tls_request(addr, worker, GET_TOPOLOGY).await.unwrap();
    assert!(ok.starts_with("HTTP/1.1 200"), "{ok}");

    // `optional`: an anonymous client is accepted, a rogue certificate is not.
    s.client_auth = Some(ClientAuthMode::Optional);
    let addr = serve(
        server_config(&s, &WatchedFileFactory::default())
            .unwrap()
            .unwrap(),
    )
    .await;
    let anonymous = client_config(&ca_path, None, PqMode::Prefer);
    assert!(tls_request(addr, anonymous, GET_TOPOLOGY).await.is_some());
    let intruder = client_config(&ca_path, Some((&r_cert, &r_key)), PqMode::Prefer);
    assert!(tls_request(addr, intruder, GET_TOPOLOGY).await.is_none());
}

#[tokio::test]
async fn rotated_certificate_is_served_without_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let (ca, ca_path) = make_ca(dir.path(), "ca");
    let (cert, key, first_der) = leaf(dir.path(), "server", &ca);
    let files = WatchedFileFactory::new(Duration::from_millis(20));
    let addr = serve(
        server_config(&section(&cert, &key), &files)
            .unwrap()
            .unwrap(),
    )
    .await;
    let client = client_config(&ca_path, None, PqMode::Prefer);
    let (_, served) = tls_request(addr, client.clone(), GET_TOPOLOGY)
        .await
        .unwrap();
    assert_eq!(served.as_deref(), Some(first_der.as_slice()));

    // Rotate in place (same paths); the next handshakes pick it up.
    let (_, _, second_der) = leaf(dir.path(), "server", &ca);
    assert_ne!(first_der, second_der);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let (_, served) = tls_request(addr, client.clone(), GET_TOPOLOGY)
            .await
            .unwrap();
        if served.as_deref() == Some(second_der.as_slice()) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "rotation not picked up"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A non-atomic rotation (new certificate written, matching key not yet) must
/// keep serving the last good pair — every handshake succeeds with the OLD
/// certificate — and switch to the new pair only once the matching key lands.
#[tokio::test]
async fn half_written_rotation_keeps_serving_the_last_good_pair() {
    let dir = tempfile::tempdir().unwrap();
    let staging = tempfile::tempdir().unwrap();
    let (ca, ca_path) = make_ca(dir.path(), "ca");
    let (cert, key, first_der) = leaf(dir.path(), "server", &ca);
    let files = WatchedFileFactory::new(Duration::from_millis(20));
    let addr = serve(
        server_config(&section(&cert, &key), &files)
            .unwrap()
            .unwrap(),
    )
    .await;
    let client = client_config(&ca_path, None, PqMode::Prefer);

    // Write only the new certificate; the live key no longer matches it.
    let (new_cert, new_key, second_der) = leaf(staging.path(), "server", &ca);
    assert_ne!(first_der, second_der);
    std::fs::copy(&new_cert, &cert).unwrap();

    // Across many watcher intervals, every handshake succeeds and serves the
    // last good (old) certificate — never the mismatched pair, never a failure.
    for _ in 0..10 {
        let (_, served) = tls_request(addr, client.clone(), GET_TOPOLOGY)
            .await
            .expect("handshake must succeed during a half-written rotation");
        assert_eq!(served.as_deref(), Some(first_der.as_slice()));
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // The matching key lands: the new pair is served.
    std::fs::copy(&new_key, &key).unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let (_, served) = tls_request(addr, client.clone(), GET_TOPOLOGY)
            .await
            .unwrap();
        if served.as_deref() == Some(second_der.as_slice()) {
            break;
        }
        assert_eq!(served.as_deref(), Some(first_der.as_slice()));
        assert!(
            tokio::time::Instant::now() < deadline,
            "completed rotation not picked up"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// #2631: the `cluster-tls` CA tooling issues the public listener's server
/// certificate and its workers' client certificates from one CA, and a
/// `[server.tls] client-ca` pointing at that CA's `ca.pem` admits the worker
/// and refuses a worker from another CA.
#[tokio::test]
async fn cluster_tls_issue_client_certificates_pass_client_ca() {
    use nano_server_net::cluster_ca::run_cli_now;
    let dir = tempfile::tempdir().unwrap();
    let d = |p: &str| dir.path().join(p).to_str().unwrap().to_string();
    let run = |v: &[&str]| run_cli_now(&v.iter().map(|x| x.to_string()).collect::<Vec<_>>());
    for ca in ["ca", "rogue"] {
        run(&["init", "--out", &d(ca), "--alg", "ecdsa-p384"]).unwrap();
        run(&[
            "issue-client",
            "--ca",
            &d(ca),
            "--name",
            "worker",
            "--out",
            &d(&format!("{ca}-w")),
        ])
        .unwrap();
    }
    run(&[
        "issue",
        "--ca",
        &d("ca"),
        "--node",
        "server",
        "--san",
        "localhost",
        "--out",
        &d("srv"),
    ])
    .unwrap();
    let ca_pem = dir.path().join("ca/ca.pem");
    let mut s = section(
        &dir.path().join("srv/server.pem"),
        &dir.path().join("srv/server-key.pem"),
    );
    s.client_ca = Some(ca_pem.clone());
    s.client_auth = Some(ClientAuthMode::Required);
    let addr = serve(
        server_config(&s, &WatchedFileFactory::default())
            .unwrap()
            .unwrap(),
    )
    .await;
    let identity = |ca: &str| {
        (
            dir.path().join(format!("{ca}-w/worker.pem")),
            dir.path().join(format!("{ca}-w/worker-key.pem")),
        )
    };
    let (c, k) = identity("ca");
    let worker = client_config(&ca_pem, Some((&c, &k)), PqMode::Prefer);
    let (ok, _) = tls_request(addr, worker, GET_TOPOLOGY).await.unwrap();
    assert!(ok.starts_with("HTTP/1.1 200"), "{ok}");
    let (c, k) = identity("rogue");
    let intruder = client_config(&ca_pem, Some((&c, &k)), PqMode::Prefer);
    assert!(tls_request(addr, intruder, GET_TOPOLOGY).await.is_none());
    let anonymous = client_config(&ca_pem, None, PqMode::Prefer);
    assert!(tls_request(addr, anonymous, GET_TOPOLOGY).await.is_none());
}

/// Writes `<name>.pem`/`<name>.key` for a client leaf signed by `ca` whose
/// only SAN is the URI `uri`.
fn client_leaf(dir: &Path, name: &str, ca: &Ca, uri: &str) -> (PathBuf, PathBuf) {
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params.subject_alt_names = vec![rcgen::SanType::URI(uri.try_into().unwrap())];
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
    let key = KeyPair::generate_for(&rcgen::PKCS_ECDSA_P384_SHA384).unwrap();
    let issuer = rcgen::Issuer::from_ca_cert_der(ca.cert.der(), &ca.key).unwrap();
    let cert = params.signed_by(&key, &issuer).unwrap();
    let (c, k) = (
        dir.join(format!("{name}.pem")),
        dir.join(format!("{name}.key")),
    );
    std::fs::write(&c, cert.pem()).unwrap();
    std::fs::write(&k, key.serialize_pem()).unwrap();
    (c, k)
}

/// Authenticates through the chain, then authorizes `GET /v2/process-instances`
/// as `READ` on `PROCESS_INSTANCE` with the grants authorizer (a stand-in for
/// the server's route mapping; the authorizer is the production one).
struct GrantsGate {
    chain: nano_server_net::security::ProviderChain,
    authz: nano_server_net::security::authorizer::GrantsAuthorizer,
}

impl nano_server_net::security::gate::RequestGate for GrantsGate {
    fn check(
        &self,
        method: &axum::http::Method,
        req: &nano_server_net::security::RequestParts<'_>,
    ) -> nano_server_net::security::gate::GateVerdict {
        use nano_server_net::security::authz::{
            Action, Authorizer, Decision, Resource, ResourceType,
        };
        use nano_server_net::security::gate::{GateVerdict, authenticate_and_record};
        match authenticate_and_record(&self.chain, method, req) {
            Err(e) => GateVerdict::Unauthorized(e),
            Ok(p) => match self.authz.authorize(
                &p,
                &Action::Read,
                &Resource::of(ResourceType::ProcessInstance),
            ) {
                Decision::Allow => GateVerdict::Allow(p),
                _ => GateVerdict::Forbidden(p),
            },
        }
    }
}

/// #2630: a verified client certificate maps to a `cert:<san-uri>` principal
/// through the registry-built chain, and authorization applies to it: the
/// granted identity is allowed, another CA-signed identity is forbidden, and a
/// client without a certificate is unauthenticated.
#[tokio::test]
async fn a_verified_client_certificate_maps_to_an_authorized_principal() {
    use nano_server_net::security::config::FileConfig;
    use nano_server_net::security::registry::{RegistryInputs, build_providers};
    let dir = tempfile::tempdir().unwrap();
    let (ca, ca_path) = make_ca(dir.path(), "ca");
    let (cert, key, _) = leaf(dir.path(), "server", &ca);
    let (w_cert, w_key) = client_leaf(dir.path(), "worker", &ca, "spiffe://corp/worker");
    let (o_cert, o_key) = client_leaf(dir.path(), "other", &ca, "spiffe://corp/other");

    let file: FileConfig = toml::from_str(
        r#"
        [security]
        providers = ["client-cert"]
        [security.client-cert]
        identity = "san-uri"
        [security.authorizations]
        enabled = true
        [[security.authorizations.grants]]
        owner-type = "principal"
        owner-id = "cert:spiffe://corp/worker"
        resource-type = "PROCESS_INSTANCE"
        permissions = ["READ"]
        "#,
    )
    .unwrap();
    file.validate().unwrap();
    let files = WatchedFileFactory::default();
    let providers = build_providers(&file.security, &files, &RegistryInputs::default()).unwrap();
    let gate = GrantsGate {
        chain: nano_server_net::security::ProviderChain::new(providers),
        authz: nano_server_net::security::authorizer::GrantsAuthorizer::new(
            &file.security.authorizations,
        ),
    };
    let router = Router::new()
        .route(
            "/v2/process-instances",
            get(
                |axum::Extension(p): axum::Extension<nano_server_net::security::Principal>| async move {
                    p.qualified_id()
                },
            ),
        )
        .route(
            "/peer",
            get(
                |ConnectInfo(PeerAddr(a)): ConnectInfo<PeerAddr>| async move { a.ip().to_string() },
            ),
        );
    let router = nano_server_net::security::gate::apply_gate(router, Arc::new(gate));
    let router = nano_server_net::with_tls_peer(router);

    let mut s = section(&cert, &key);
    s.client_ca = Some(ca_path.clone());
    s.client_auth = Some(ClientAuthMode::Optional);
    let tcp = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let listener =
        TlsListener::with_loopback_plaintext(tcp, server_config(&s, &files).unwrap().unwrap())
            .unwrap();
    let addr = axum::serve::Listener::local_addr(&listener).unwrap();
    tokio::spawn(async move {
        axum::serve(
            listener,
            router.into_make_service_with_connect_info::<nano_server_net::TlsPeer>(),
        )
        .await
        .unwrap();
    });

    const GET_PI: &str =
        "GET /v2/process-instances HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    let worker = client_config(&ca_path, Some((&w_cert, &w_key)), PqMode::Prefer);
    let (ok, _) = tls_request(addr, worker.clone(), GET_PI).await.unwrap();
    assert!(ok.starts_with("HTTP/1.1 200"), "{ok}");
    assert!(ok.ends_with("cert:spiffe://corp/worker"), "{ok}");
    // The TlsPeer connect info is re-exposed as ConnectInfo<PeerAddr>.
    let (peer, _) = tls_request(
        addr,
        worker,
        "GET /peer HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await
    .unwrap();
    assert!(peer.starts_with("HTTP/1.1 200"), "{peer}");
    assert!(peer.ends_with("127.0.0.1"), "{peer}");

    let other = client_config(&ca_path, Some((&o_cert, &o_key)), PqMode::Prefer);
    let (forbidden, _) = tls_request(addr, other, GET_PI).await.unwrap();
    assert!(forbidden.starts_with("HTTP/1.1 403"), "{forbidden}");

    let anonymous = client_config(&ca_path, None, PqMode::Prefer);
    let (unauth, _) = tls_request(addr, anonymous, GET_PI).await.unwrap();
    assert!(unauth.starts_with("HTTP/1.1 401"), "{unauth}");

    // A client cannot assert a certificate over loopback plaintext.
    let mut tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    tcp.write_all(GET_PI.as_bytes()).await.unwrap();
    let mut out = String::new();
    tcp.read_to_string(&mut out).await.unwrap();
    assert!(out.starts_with("HTTP/1.1 401"), "{out}");
}
