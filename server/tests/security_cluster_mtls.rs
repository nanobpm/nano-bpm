//! Optional cluster mTLS via `[cluster.mtls]` (epic #2533, phase 5b), against
//! the real binary, with certificates minted by rcgen:
//!
//! * a peer presenting a certificate from the cluster CA completes the TLS
//!   handshake (the cluster-secret check then still runs inside the tunnel);
//! * a peer from an unknown CA, or with no certificate, is refused;
//! * with `[cluster.mtls]` absent, a node with peers runs auto mode (#2575):
//!   a peer holding a leaf from the secret-derived CA is admitted, plaintext
//!   and other-secret peers are refused;
//! * rewriting the secret file from `[old, new]` to `[new]` revokes the old
//!   secret's CA at the TLS handshake with no restart;
//! * `mode = "off"` keeps the plaintext transport;
//! * a P-256 cluster CA refuses startup.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration-test target: clippy.toml allow-unwrap-in-tests does not cover \
non-#[test] helper fns in tests/*.rs"
)]

mod common;
#[path = "support/ports.rs"]
mod ports;
mod server_guard;

use std::io::Write;
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

use common::server_command;
use nano_server_net::cluster_tls::{AutoTls, ClusterTls, ClusterTlsPaths, client_config, rustls};
use nano_server_net::secret::ClusterSecretSet;
use ports::{internal_port, reserve_node_ports};
use rcgen::{
    BasicConstraints, Certificate, CertificateParams, ExtendedKeyUsagePurpose, IsCa, KeyPair,
};
use server_guard::ServerGuard;

const SECRET: &str = "mtls-e2e-cluster-secret";

struct Ca {
    cert: Certificate,
    key: KeyPair,
    pem: PathBuf,
}

fn ca(dir: &Path, name: &str) -> Ca {
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params
        .distinguished_name
        .push(rcgen::DnType::CommonName, name);
    let key = KeyPair::generate_for(&rcgen::PKCS_ECDSA_P384_SHA384).unwrap();
    let cert = params.self_signed(&key).unwrap();
    let pem = dir.join(format!("{name}.pem"));
    std::fs::write(&pem, cert.pem()).unwrap();
    Ca { cert, key, pem }
}

/// A leaf certificate for `localhost` signed by `ca`: (cert path, key path).
fn leaf(dir: &Path, name: &str, ca: &Ca) -> (PathBuf, PathBuf) {
    let mut params = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
    params.extended_key_usages = vec![
        ExtendedKeyUsagePurpose::ServerAuth,
        ExtendedKeyUsagePurpose::ClientAuth,
    ];
    let key = KeyPair::generate_for(&rcgen::PKCS_ECDSA_P384_SHA384).unwrap();
    let cert = params
        .signed_by(
            &key,
            &rcgen::Issuer::from_ca_cert_der(ca.cert.der(), &ca.key).unwrap(),
        )
        .unwrap();
    let (c, k) = (
        dir.join(format!("{name}.pem")),
        dir.join(format!("{name}.key")),
    );
    std::fs::write(&c, cert.pem()).unwrap();
    std::fs::write(&k, key.serialize_pem()).unwrap();
    (c, k)
}

fn boot(dir: &Path, config_toml: Option<String>) -> (ServerGuard, u16) {
    // The internal listener binds on the port derived from this node's
    // `NANOBPMN_NODES` entry (#2674); no override needed.
    let [port, peer] = reserve_node_ports::<2>();
    let internal = internal_port(port);
    let nodes = format!("http://127.0.0.1:{port},http://127.0.0.1:{peer}");
    let data = dir.join(format!("data-{port}"));
    std::fs::create_dir_all(&data).unwrap();
    let mut cmd = server_command();
    cmd.stdout(Stdio::null())
        .env("NANOBPMN_DATA_DIR", &data)
        .env("PORT", port.to_string())
        .env("NANOBPMN_NODES", nodes)
        .env("NANOBPMN_NODE_ID", "0")
        .env("NANOBPMN_CLUSTER_SECRET", SECRET)
        .env_remove("NANOBPMN_INTERNAL_ADDR")
        .env_remove("NANOBPM_CONFIG")
        .env_remove("NANOBPM_API_TOKEN")
        .env_remove("NANOBPMN_CLUSTER_TLS_CERT")
        .env_remove("NANOBPMN_CLUSTER_TLS_KEY")
        .env_remove("NANOBPMN_CLUSTER_TLS_CA")
        .env_remove("NANOBPMN_CLUSTER_TLS");
    if let Some(toml) = config_toml {
        let path = dir.join(format!("nanobpm-{port}.toml"));
        std::fs::write(&path, toml).unwrap();
        cmd.env("NANOBPM_CONFIG", path);
    }
    let gw = ServerGuard::new(cmd.spawn().expect("spawn server binary"));
    (gw, internal)
}

fn connect_bounded(port: u16) -> Option<TcpStream> {
    let bound = Duration::from_secs(10);
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    let stream = TcpStream::connect_timeout(&addr, bound).ok()?;
    stream.set_read_timeout(Some(bound)).unwrap();
    stream.set_write_timeout(Some(bound)).unwrap();
    Some(stream)
}

const UPGRADE: &[u8] = b"GET /cluster HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\n\
Upgrade: websocket\r\nSec-WebSocket-Version: 13\r\n\
Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n";

/// `/cluster` upgrade over TLS as `client`. `None` = the TLS session was
/// refused (or the listener is not up).
fn tls_upgrade(port: u16, client: &ClusterTlsPaths) -> Option<u16> {
    tls_upgrade_with(port, client_config(client).unwrap())
}

fn tls_upgrade_with(port: u16, config: std::sync::Arc<rustls::ClientConfig>) -> Option<u16> {
    let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
    let conn = rustls::ClientConnection::new(config, name).unwrap();
    let mut tls = rustls::StreamOwned::new(conn, connect_bounded(port)?);
    tls.write_all(UPGRADE).ok()?;
    server_guard::read_status(&mut tls)
}

fn plain_upgrade(port: u16) -> Option<u16> {
    let mut tcp = connect_bounded(port)?;
    tcp.write_all(UPGRADE).ok()?;
    server_guard::read_status(&mut tcp)
}

fn eventually(mut probe: impl FnMut() -> Option<u16>) -> Option<u16> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let status = probe();
        if status.is_some() || Instant::now() >= deadline {
            return status;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn cluster_mtls_admits_cluster_ca_peers_and_refuses_unknown_ca() {
    let dir = tempfile::tempdir().unwrap();
    let cluster = ca(dir.path(), "cluster-ca");
    let rogue = ca(dir.path(), "rogue-ca");
    let (node_cert, node_key) = leaf(dir.path(), "node", &cluster);
    let (peer_cert, peer_key) = leaf(dir.path(), "peer", &cluster);
    let (rogue_cert, rogue_key) = leaf(dir.path(), "rogue", &rogue);
    let toml = format!(
        "[cluster.mtls]\nenabled = true\ncert = {:?}\nkey = {:?}\nca = {:?}\n",
        node_cert.display().to_string(),
        node_key.display().to_string(),
        cluster.pem.display().to_string(),
    );
    let (_gw, internal) = boot(dir.path(), Some(toml));

    let peer = ClusterTlsPaths {
        cert: Some(peer_cert),
        key: Some(peer_key),
        ca: Some(cluster.pem.clone()),
    };
    // TLS admitted the peer; the secret check still runs inside the tunnel.
    assert_eq!(eventually(|| tls_upgrade(internal, &peer)), Some(401));

    let intruder = ClusterTlsPaths {
        cert: Some(rogue_cert),
        key: Some(rogue_key),
        ca: Some(cluster.pem.clone()),
    };
    assert_eq!(tls_upgrade(internal, &intruder), None, "unknown CA");
    let anonymous = ClusterTlsPaths {
        ca: Some(cluster.pem.clone()),
        ..Default::default()
    };
    assert_eq!(tls_upgrade(internal, &anonymous), None, "no client cert");
    assert_eq!(
        plain_upgrade(internal),
        None,
        "plaintext on an mTLS listener"
    );
}

#[test]
fn cluster_mtls_off_keeps_plaintext() {
    let dir = tempfile::tempdir().unwrap();
    let (_gw, internal) = boot(dir.path(), Some("[cluster.mtls]\nmode = \"off\"\n".into()));
    assert_eq!(eventually(|| plain_upgrade(internal)), Some(401));
}

/// #2575: with peers and no `[cluster.mtls]`, auto mode is the default.
#[test]
fn auto_mode_is_the_default_and_admits_only_same_secret_peers() {
    let dir = tempfile::tempdir().unwrap();
    let (_gw, internal) = boot(dir.path(), None);
    let auto = |secret: &[u8]| {
        ClusterTls::Auto(std::sync::Arc::new(
            AutoTls::from_secret(secret, "1").unwrap(),
        ))
        .client_config()
        .unwrap()
        .unwrap()
    };
    let peer = auto(SECRET.as_bytes());
    // TLS admitted the peer; the secret check still runs inside the tunnel.
    assert_eq!(
        eventually(|| tls_upgrade_with(internal, peer.clone())),
        Some(401)
    );
    assert_eq!(
        tls_upgrade_with(internal, auto(b"some-other-cluster-secret")),
        None,
        "a peer from another secret's CA"
    );
    assert_eq!(plain_upgrade(internal), None, "plaintext is refused");
}

/// #2575: a P-256 cluster CA refuses startup with an error naming the key type.
#[test]
fn p256_cluster_ca_refuses_startup() {
    let dir = tempfile::tempdir().unwrap();
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let key = KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap();
    let weak = Ca {
        cert: params.self_signed(&key).unwrap(),
        key,
        pem: dir.path().join("weak-ca.pem"),
    };
    std::fs::write(&weak.pem, weak.cert.pem()).unwrap();
    let (c, k) = leaf(dir.path(), "node", &weak);
    let toml = format!(
        "[cluster.mtls]\nmode = \"files\"\ncert = {:?}\nkey = {:?}\nca = {:?}\n",
        c.display().to_string(),
        k.display().to_string(),
        weak.pem.display().to_string(),
    );
    let path = dir.path().join("p256.toml");
    std::fs::write(&path, toml).unwrap();
    let out = server_command()
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .env("NANOBPMN_DATA_DIR", dir.path().join("data"))
        .env("PORT", "0")
        .env("NANOBPMN_NODES", "http://127.0.0.1:1,http://127.0.0.1:2")
        .env("NANOBPMN_NODE_ID", "0")
        .env("NANOBPMN_CLUSTER_SECRET", SECRET)
        .env("NANOBPM_CONFIG", &path)
        .env_remove("NANOBPMN_CLUSTER_TLS")
        .output()
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("P-256"), "{stderr}");
}

/// Defect-class guard (#2567): a real-binary test must never leave its server
/// (or anything the server spawned) running. Dropping the guard of a LIVE
/// server kills its whole process group; `ServerGuard::drop` itself panics if
/// the group survives, and this asserts it from outside too.
#[cfg(unix)]
#[test]
fn dropping_the_guard_leaves_no_server_process_running() {
    let dir = tempfile::tempdir().unwrap();
    let (gw, internal) = boot(dir.path(), Some("[cluster.mtls]\nmode = \"off\"\n".into()));
    assert_eq!(eventually(|| plain_upgrade(internal)), Some(401));
    let pgid = gw.id();
    assert!(server_guard::group_alive(pgid), "server is running");
    drop(gw);
    assert!(
        !server_guard::group_alive(pgid),
        "server process group {pgid} outlived its guard"
    );
}

#[test]
fn cluster_mtls_enabled_without_files_refuses_startup() {
    let dir = tempfile::tempdir().unwrap();
    let (mut gw, _) = boot(dir.path(), Some("[cluster.mtls]\nenabled = true\n".into()));
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(status) = gw.exited() {
            assert!(!status.success());
            return;
        }
        assert!(Instant::now() < deadline, "gateway did not refuse to start");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// #2575: auto-mode trust follows the hot-reloaded secret file at the TLS
/// layer. With `[old, new]` both secrets' CAs admit peers; once the file is
/// rewritten to `[new]` (no restart), an old-secret peer is refused at the
/// handshake within a bounded wait while a new-secret peer is still admitted.
#[test]
fn auto_mode_secret_rotation_revokes_the_old_ca_at_the_tls_layer() {
    const OLD: &str = "mtls-rotation-old-secret";
    const NEW: &str = "mtls-rotation-new-secret";
    let dir = tempfile::tempdir().unwrap();
    let secret_file = dir.path().join("cluster-secret.toml");
    std::fs::write(
        &secret_file,
        format!("current = \"{OLD}\"\nnext = \"{NEW}\"\n"),
    )
    .unwrap();
    let toml = format!(
        "[cluster.secret]\nfile = {:?}\n",
        secret_file.display().to_string()
    );
    let (_gw, internal) = boot(dir.path(), Some(toml));
    // A mid-rotation peer: its leaf is derived from `current`, and it trusts
    // the CAs of both secrets (as the node's own `[old, new]` file does).
    let peer = |current: &str, other: &str| {
        let set = ClusterSecretSet::with_accepted(current, vec![other.as_bytes().to_vec()]);
        let auto = AutoTls::from_set(set, "1").unwrap();
        ClusterTls::Auto(std::sync::Arc::new(auto))
            .client_config()
            .unwrap()
            .unwrap()
    };
    let (old_peer, new_peer) = (peer(OLD, NEW), peer(NEW, OLD));
    // TLS admitted both; the secret check still runs inside the tunnel.
    assert_eq!(
        eventually(|| tls_upgrade_with(internal, old_peer.clone())),
        Some(401),
        "old-secret peer admitted while OLD is accepted"
    );
    assert_eq!(
        tls_upgrade_with(internal, new_peer.clone()),
        Some(401),
        "new-secret peer admitted while NEW is accepted"
    );

    std::fs::write(&secret_file, format!("current = \"{NEW}\"\n")).unwrap();

    // Bounded wait for the revocation to reach the TLS trust store.
    let deadline = Instant::now() + Duration::from_secs(30);
    while tls_upgrade_with(internal, old_peer.clone()).is_some() {
        assert!(
            Instant::now() < deadline,
            "old-secret peer still admitted at the TLS layer 30 s after revocation"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(
        tls_upgrade_with(internal, new_peer.clone()),
        Some(401),
        "new-secret peer still admitted after the rotation"
    );
}
