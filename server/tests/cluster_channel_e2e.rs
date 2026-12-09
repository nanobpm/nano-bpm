//! Process-level regressions for the intra-cluster `/cluster` channel wiring
//! (#2302, ADR 0039). The planner (`falcon::plan_cluster_channel`) is unit
//! tested; these boot the real binary so they also catch a wiring defect in
//! `main` (an unconditional `/cluster` mount, a dropped secret, a router placed
//! on the wrong listener):
//!
//! * a multi-node topology with an unset or empty secret exits with code 2;
//! * a single-node gateway never upgrades `/cluster`;
//! * a multi-node gateway rejects a missing or wrong secret with `401` on
//!   whichever listener carries `/cluster` (public, or internal), and the
//!   public listener does not serve `/cluster` when an internal one is set;
//! * with cluster TLS (`NANOBPMN_CLUSTER_TLS_*`, #2302 item 4) the internal
//!   listener speaks only (mutual) TLS, and a TLS configuration that would
//!   leave `/cluster` in plaintext, or is incomplete, exits with code 2.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration-test target: unwrap/expect are acceptable in test setup/assertions; \
clippy.toml allow-unwrap-in-tests does not cover non-#[test] helper fns in tests/*.rs"
)]

mod common;
#[path = "support/ports.rs"]
mod ports;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use common::server_command;

const SECRET: &str = "e2e-cluster-secret";

struct ScratchDir {
    path: PathBuf,
}

impl ScratchDir {
    fn new() -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "nanobpmn-cluster-channel-e2e-{}-{nanos}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self { path }
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn reserve_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// A booted gateway child, killed (with its process group) and reaped on drop.
struct Gateway {
    child: Child,
}

impl Drop for Gateway {
    fn drop(&mut self) {
        // Never shell out to `/bin/kill -KILL -<pgid>`: procps-ng 4.0.4
        // (Ubuntu 24.04) turns that into kill(-1, SIGKILL), which kills every
        // process of the user, including the systemd user manager. Signal the
        // group with the syscall instead.
        #[cfg(unix)]
        // SAFETY: the gateway is spawned by `common::server_command()` as a
        // process-group leader and is not reaped yet, so its pid names its own
        // group; `kill` only sends a signal and touches no memory.
        unsafe {
            libc::kill(-(self.child.id() as libc::pid_t), libc::SIGKILL);
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn base_command(scratch: &ScratchDir, port: u16, env: &[(&str, &str)]) -> std::process::Command {
    let mut cmd = server_command();
    // Readiness is probed over HTTP; the stdout pipe is not drained.
    cmd.stdout(Stdio::null())
        .env("NANOBPMN_DATA_DIR", &scratch.path)
        .env("PORT", port.to_string())
        .env_remove("NANOBPMN_NODES")
        .env_remove("NANOBPMN_NODE_ID")
        .env_remove("NANOBPMN_CLUSTER_SECRET")
        .env_remove("NANOBPMN_INTERNAL_ADDR")
        .env_remove("NANOBPMN_CLUSTER_TLS_CERT")
        .env_remove("NANOBPMN_CLUSTER_TLS_KEY")
        .env_remove("NANOBPMN_CLUSTER_TLS_CA");
    for (k, v) in env {
        cmd.env(k, v);
    }
    cmd
}

/// A loopback connection whose connect, read and write are each bounded
/// (issue #2422), so a peer that never answers fails the probe instead of
/// hanging the test.
fn connect_bounded(port: u16) -> Option<TcpStream> {
    let bound = Duration::from_secs(10);
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    let stream = TcpStream::connect_timeout(&addr, bound).ok()?;
    stream.set_read_timeout(Some(bound)).unwrap();
    stream.set_write_timeout(Some(bound)).unwrap();
    Some(stream)
}

/// Raw HTTP/1.1 request; returns the status code, or `None` on a connection error.
fn status_of(port: u16, request: &str) -> Option<u16> {
    let mut stream = connect_bounded(port)?;
    stream.write_all(request.as_bytes()).ok()?;
    let mut buf = [0u8; 64];
    let n = stream.read(&mut buf).ok()?;
    String::from_utf8_lossy(&buf[..n])
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse().ok())
}

fn wait_ready(port: u16) {
    let deadline = Instant::now() + Duration::from_secs(30);
    let probe = "GET /v2/topology HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    while Instant::now() < deadline {
        if status_of(port, probe) == Some(200) {
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("gateway on port {port} never became ready");
}

/// A WebSocket upgrade of `/cluster`, optionally presenting a secret.
fn cluster_upgrade(port: u16, secret: Option<&str>) -> Option<u16> {
    let secret_header = secret
        .map(|s| format!("x-nano-cluster-secret: {s}\r\n"))
        .unwrap_or_default();
    status_of(
        port,
        &format!(
            "GET /cluster HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\n\
             Upgrade: websocket\r\nSec-WebSocket-Version: 13\r\n\
             Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n{secret_header}\r\n"
        ),
    )
}

fn boot(scratch: &ScratchDir, port: u16, env: &[(&str, &str)]) -> Gateway {
    let child = base_command(scratch, port, env)
        .spawn()
        .expect("spawn server binary");
    let gw = Gateway { child };
    wait_ready(port);
    gw
}

fn exit_code_within(mut child: Child, timeout: Duration) -> Option<i32> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Some(status) = child.try_wait().unwrap() {
            return status.code();
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    drop(Gateway { child });
    panic!("gateway did not exit within {timeout:?}");
}

/// Reserves this node's port and a peer's (each with its derived internal
/// cluster port free, #2674) and returns `(port, NANOBPMN_NODES)`.
fn two_node_env() -> (u16, String) {
    let [port, peer] = ports::reserve_node_ports::<2>();
    (
        port,
        format!("http://127.0.0.1:{port},http://127.0.0.1:{peer}"),
    )
}

/// Polls `probe` until it answers (the listener is up) or 30 s pass.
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
fn multi_node_without_secret_refuses_to_start() {
    for secret in [None, Some("")] {
        let scratch = ScratchDir::new();
        let (port, nodes) = two_node_env();
        let mut cmd = base_command(
            &scratch,
            port,
            &[("NANOBPMN_NODES", &nodes), ("NANOBPMN_NODE_ID", "0")],
        );
        if let Some(s) = secret {
            cmd.env("NANOBPMN_CLUSTER_SECRET", s);
        }
        let child = cmd.spawn().expect("spawn server binary");
        assert_eq!(
            exit_code_within(child, Duration::from_secs(30)),
            Some(2),
            "multi-node boot with secret {secret:?} must exit 2"
        );
    }
}

#[test]
fn single_node_never_upgrades_cluster_channel() {
    let scratch = ScratchDir::new();
    let port = reserve_port();
    let _gw = boot(&scratch, port, &[("NANOBPMN_CLUSTER_SECRET", SECRET)]);
    for secret in [None, Some(SECRET)] {
        let status = cluster_upgrade(port, secret).expect("request /cluster");
        // 404, not merely "not 101": a mounted route would answer 401 (no
        // secret) or 409 (join check) and still pass a weaker assertion.
        assert_eq!(
            status, 404,
            "single node must not mount /cluster (secret {secret:?})"
        );
    }
}

/// #2575: with peers and a secret, auto mTLS is the default and `/cluster` is
/// never served to a plaintext connection on the public port.
#[test]
fn auto_mode_default_never_serves_cluster_in_plaintext() {
    let scratch = ScratchDir::new();
    let (port, nodes) = two_node_env();
    let _gw = boot(
        &scratch,
        port,
        &[
            ("NANOBPMN_NODES", &nodes),
            ("NANOBPMN_NODE_ID", "0"),
            ("NANOBPMN_CLUSTER_SECRET", SECRET),
        ],
    );
    assert_eq!(cluster_upgrade(port, Some(SECRET)), Some(404));
    // #2674: the derived internal listener terminates the cluster TLS; a
    // plaintext dial there is refused before any HTTP is spoken.
    let internal = ports::internal_port(port);
    assert_eq!(cluster_upgrade(internal, Some(SECRET)), None);
}

/// #2674: a multi-node gateway serves `/cluster` only on its dedicated
/// internal listener, bound on the port derived from its `NANOBPMN_NODES`
/// entry with no extra configuration; the public port never mounts it, even
/// with cluster TLS off.
#[test]
fn derived_internal_listener_gates_the_secret_and_public_omits_cluster() {
    let scratch = ScratchDir::new();
    let (port, nodes) = two_node_env();
    let _gw = boot(
        &scratch,
        port,
        &[
            ("NANOBPMN_NODES", &nodes),
            ("NANOBPMN_NODE_ID", "0"),
            ("NANOBPMN_CLUSTER_SECRET", SECRET),
            ("NANOBPMN_CLUSTER_TLS", "off"),
        ],
    );
    let internal = ports::internal_port(port);
    assert_eq!(eventually(|| cluster_upgrade(internal, None)), Some(401));
    assert_eq!(cluster_upgrade(internal, Some("wrong")), Some(401));
    for secret in [None, Some(SECRET), Some("wrong")] {
        assert_eq!(
            cluster_upgrade(port, secret),
            Some(404),
            "the public listener never mounts /cluster (secret {secret:?})"
        );
    }
}

/// `NANOBPMN_INTERNAL_ADDR` overrides only the internal listener's bind
/// address; its port must be the one peers derive.
#[test]
fn internal_addr_override_binds_the_derived_port() {
    let scratch = ScratchDir::new();
    let (port, nodes) = two_node_env();
    let internal = ports::internal_port(port);
    let internal_addr = format!("127.0.0.1:{internal}");
    let _gw = boot(
        &scratch,
        port,
        &[
            ("NANOBPMN_NODES", &nodes),
            ("NANOBPMN_NODE_ID", "0"),
            ("NANOBPMN_CLUSTER_SECRET", SECRET),
            ("NANOBPMN_INTERNAL_ADDR", &internal_addr),
            ("NANOBPMN_CLUSTER_TLS", "off"),
        ],
    );
    assert_eq!(eventually(|| cluster_upgrade(internal, None)), Some(401));
    assert_eq!(cluster_upgrade(port, Some(SECRET)), Some(404));
}

/// An override whose port differs from the derived one would leave peers
/// dialling a port nothing listens on: refuse to boot (exit 2).
#[test]
fn internal_addr_on_a_non_derived_port_refuses_to_start() {
    let scratch = ScratchDir::new();
    let (port, nodes) = two_node_env();
    // The public port is by construction never the derived internal port
    // (internal = public + 1000), so the override is guaranteed non-derived —
    // an independent random allocation could collide with the derived port.
    let internal_addr = format!("127.0.0.1:{port}");
    assert_ne!(port, ports::internal_port(port));
    let child = base_command(
        &scratch,
        port,
        &[
            ("NANOBPMN_NODES", &nodes),
            ("NANOBPMN_NODE_ID", "0"),
            ("NANOBPMN_CLUSTER_SECRET", SECRET),
            ("NANOBPMN_INTERNAL_ADDR", &internal_addr),
        ],
    )
    .spawn()
    .expect("spawn server binary");
    assert_eq!(exit_code_within(child, Duration::from_secs(30)), Some(2));
}

fn tls_fixture(name: &str) -> String {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("crates/nano-server-net/tests/fixtures/cluster-tls")
        .join(name)
        .to_string_lossy()
        .into_owned()
}

#[test]
fn cluster_tls_that_would_leave_cluster_in_plaintext_refuses_to_start() {
    let cert = tls_fixture("node.pem");
    let ca = tls_fixture("ca.pem");
    let cert_without_key: Vec<(&str, &str)> = vec![("NANOBPMN_CLUSTER_TLS_CERT", &cert)];
    let ca_without_cert: Vec<(&str, &str)> = vec![("NANOBPMN_CLUSTER_TLS_CA", &ca)];
    for (label, tls_env) in [
        ("cert without key", cert_without_key),
        ("ca without cert", ca_without_cert),
    ] {
        let scratch = ScratchDir::new();
        let (port, nodes) = two_node_env();
        let mut env: Vec<(&str, &str)> = vec![
            ("NANOBPMN_NODES", &nodes),
            ("NANOBPMN_NODE_ID", "0"),
            ("NANOBPMN_CLUSTER_SECRET", SECRET),
        ];
        env.extend(tls_env);
        let child = base_command(&scratch, port, &env)
            .spawn()
            .expect("spawn server binary");
        assert_eq!(
            exit_code_within(child, Duration::from_secs(30)),
            Some(2),
            "{label}: must exit 2"
        );
    }
}

/// `/cluster` upgrade over TLS presenting `who`'s certificate (`None`: no
/// client certificate). Returns the HTTP status, or `None` when the TLS
/// session was refused.
fn tls_cluster_upgrade(port: u16, who: Option<&str>) -> Option<u16> {
    use nano_server_net::cluster_tls::{ClusterTlsPaths, client_config, rustls};
    let paths = ClusterTlsPaths {
        cert: who.map(|w| PathBuf::from(tls_fixture(&format!("{w}.pem")))),
        key: who.map(|w| PathBuf::from(tls_fixture(&format!("{w}.key")))),
        ca: Some(PathBuf::from(tls_fixture("ca.pem"))),
    };
    let config = client_config(&paths).unwrap();
    let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
    let conn = rustls::ClientConnection::new(config, name).unwrap();
    let tcp = connect_bounded(port)?;
    let mut tls = rustls::StreamOwned::new(conn, tcp);
    tls.write_all(
        b"GET /cluster HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\n\
          Upgrade: websocket\r\nSec-WebSocket-Version: 13\r\n\
          Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n",
    )
    .ok()?;
    let mut buf = [0u8; 64];
    let n = tls.read(&mut buf).ok()?;
    String::from_utf8_lossy(&buf[..n])
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse().ok())
}

#[test]
fn internal_listener_with_cluster_tls_requires_a_cluster_ca_peer() {
    let scratch = ScratchDir::new();
    let (port, nodes) = two_node_env();
    let internal = ports::internal_port(port);
    let cert = tls_fixture("node.pem");
    let key = tls_fixture("node.key");
    let ca = tls_fixture("ca.pem");
    let _gw = boot(
        &scratch,
        port,
        &[
            ("NANOBPMN_NODES", &nodes),
            ("NANOBPMN_NODE_ID", "0"),
            ("NANOBPMN_CLUSTER_SECRET", SECRET),
            ("NANOBPMN_CLUSTER_TLS_CERT", &cert),
            ("NANOBPMN_CLUSTER_TLS_KEY", &key),
            ("NANOBPMN_CLUSTER_TLS_CA", &ca),
        ],
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut status = None;
    while Instant::now() < deadline {
        status = tls_cluster_upgrade(internal, Some("client"));
        if status.is_some() {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    // TLS admitted the peer; the secret check still runs inside the tunnel.
    assert_eq!(status, Some(401));
    assert_eq!(
        tls_cluster_upgrade(internal, None),
        None,
        "no client certificate"
    );
    assert_eq!(
        tls_cluster_upgrade(internal, Some("rogue")),
        None,
        "foreign CA"
    );
    assert_eq!(
        cluster_upgrade(internal, None),
        None,
        "plaintext on a TLS listener"
    );
    // #2674: no first-byte sniffing — the public port never serves /cluster,
    // neither in plaintext nor over the cluster TLS.
    assert_eq!(cluster_upgrade(port, None), Some(404));
    assert_eq!(tls_cluster_upgrade(port, Some("client")), None);
}
