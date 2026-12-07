//! Peer probes authenticate as a cluster PEER, not as an API client
//! (PR https://github.com/nanobpm/nano-bpm/pull/2612).
//!
//! A two-node cluster whose API is OIDC-only (no `loopback`, no static
//! token, no `NANOBPM_API_TOKEN`) must still see its peers as healthy: the
//! console probes (`GET /v2/topology`, `GET /metrics`) present the cluster
//! secret, which the receiving gate admits on those read-only routes only.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests)"
)]

#[allow(dead_code, reason = "shared helpers this harness does not use")]
mod server_guard;
#[allow(
    unused_imports,
    reason = "support re-exports helpers this harness does not use"
)]
mod support;

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::Stdio;
use std::time::{Duration, Instant};

use server_guard::ServerGuard;
use support::mock_idp::MockIdp;

const SECRET: &str = "peer-probe-cluster-secret-0123456789";

/// Reserves `N` distinct free ports: every listener stays bound until all
/// `N` are picked, so two calls cannot hand back the same port.
fn reserve_ports<const N: usize>() -> [u16; N] {
    let listeners: Vec<TcpListener> = (0..N)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let mut ports = [0u16; N];
    for (p, l) in ports.iter_mut().zip(&listeners) {
        *p = l.local_addr().unwrap().port();
    }
    ports
}

/// Sends a raw request; returns `(status, body)`.
fn request(port: u16, raw: &str) -> Option<(u16, String)> {
    let bound = Duration::from_secs(10);
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    let mut s = TcpStream::connect_timeout(&addr, bound).ok()?;
    s.set_read_timeout(Some(bound)).ok()?;
    s.write_all(raw.as_bytes()).ok()?;
    let mut out = Vec::new();
    s.read_to_end(&mut out).ok()?;
    let text = String::from_utf8_lossy(&out).into_owned();
    let status = text.split_whitespace().nth(1)?.parse().ok()?;
    let body = text.split_once("\r\n\r\n").map(|(_, b)| b.to_string())?;
    Some((status, body))
}

/// A request that looks remote (`X-Forwarded-For`) with `extra` headers.
fn get(port: u16, method: &str, path: &str, extra: &str) -> u16 {
    request(
        port,
        &format!(
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
             Content-Length: 0\r\nX-Forwarded-For: 203.0.113.7\r\n{extra}\r\n"
        ),
    )
    .map(|(s, _)| s)
    .unwrap_or_else(|| panic!("{method} {path} on {port}"))
}

fn secret_header(secret: &str) -> String {
    format!("x-nano-cluster-secret: {secret}\r\n")
}

struct Cluster {
    _nodes: Vec<ServerGuard>,
    ports: [u16; 2],
    _dir: tempfile::TempDir,
}

fn boot(idp: &MockIdp) -> Cluster {
    let dir = tempfile::tempdir().unwrap();
    let ports = reserve_ports::<2>();
    let nodes = format!(
        "http://127.0.0.1:{},http://127.0.0.1:{}",
        ports[0], ports[1]
    );
    let config = dir.path().join("nanobpm.toml");
    std::fs::write(
        &config,
        format!(
            "[security]\nproviders = [\"oidc\"]\n{}",
            idp.oidc_toml("idp", "")
        ),
    )
    .unwrap();
    let mut guards = Vec::new();
    for (id, port) in ports.iter().enumerate() {
        let data = dir.path().join(format!("data-{id}"));
        std::fs::create_dir_all(&data).unwrap();
        let mut cmd = support::security_parity::server_command();
        cmd.stdout(Stdio::null())
            .env("NANOBPMN_DATA_DIR", &data)
            .env("PORT", port.to_string())
            .env("NANOBPMN_NODES", &nodes)
            .env("NANOBPMN_NODE_ID", id.to_string())
            .env("NANOBPM_CONFIG", &config)
            .env("NANOBPMN_CLUSTER_SECRET", SECRET)
            .env("NANOBPMN_PARTITIONS", "2")
            .env_remove("NANOBPM_API_TOKEN")
            .env_remove("NANOBPM_LISTEN")
            .env_remove("NANOBPMN_INTERNAL_ADDR")
            .env_remove("NANOBPMN_CLUSTER_TLS_CERT")
            .env_remove("NANOBPMN_CLUSTER_TLS_KEY")
            .env_remove("NANOBPMN_CLUSTER_TLS_CA");
        guards.push(ServerGuard::new(cmd.spawn().expect("spawn node")));
    }
    for port in ports {
        let deadline = Instant::now() + Duration::from_secs(30);
        while request(
            port,
            "GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .map(|(s, _)| s)
            != Some(200)
        {
            assert!(Instant::now() < deadline, "node {port} never became ready");
            std::thread::sleep(Duration::from_millis(50));
        }
    }
    Cluster {
        _nodes: guards,
        ports,
        _dir: dir,
    }
}

#[test]
fn oidc_only_cluster_admits_peer_probes_by_cluster_secret_only() {
    let idp = MockIdp::start("nano-api", &[]);
    let cluster = boot(&idp);
    for port in cluster.ports {
        for probe in ["/v2/topology", "/metrics"] {
            assert_eq!(
                get(port, "GET", probe, &secret_header(SECRET)),
                200,
                "{probe}"
            );
            assert_eq!(
                get(port, "GET", probe, ""),
                401,
                "{probe} without credential"
            );
            assert_eq!(
                get(port, "GET", probe, &secret_header("wrong-secret")),
                401,
                "{probe} with a wrong secret"
            );
            // The secret never grants a write, even on a probe path.
            assert_eq!(
                get(port, "POST", probe, &secret_header(SECRET)),
                403,
                "POST {probe}"
            );
        }
        // Nothing else is admitted by the cluster secret.
        assert_eq!(
            get(
                port,
                "GET",
                "/v2/process-definitions",
                &secret_header(SECRET)
            ),
            401
        );
        // The API itself still answers OIDC clients.
        let token = idp.mint(&idp.claims_for("orders-worker"));
        assert_eq!(
            get(
                port,
                "GET",
                "/v2/topology",
                &format!("Authorization: Bearer {token}\r\n")
            ),
            200
        );
    }
}

/// End to end: node 0's console sees node 1 as reachable, so its outbound
/// probe authenticated without any API credential.
#[cfg(feature = "console")]
#[test]
fn oidc_only_cluster_has_healthy_peer_probes() {
    let idp = MockIdp::start("nano-api", &[]);
    let cluster = boot(&idp);
    let token = idp.mint(&idp.claims_for("console"));
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let (status, body) = request(
            cluster.ports[0],
            &format!(
                "GET /console/api/cluster/health HTTP/1.1\r\nHost: localhost\r\n\
                 Connection: close\r\nAuthorization: Bearer {token}\r\n\r\n"
            ),
        )
        .expect("cluster health");
        if status == 200 {
            let json: serde_json::Value = serde_json::from_str(body.trim())
                .unwrap_or_else(|e| panic!("health body {body:?}: {e}"));
            let nodes = json["nodes"].as_array().expect("nodes");
            assert_eq!(nodes.len(), 2, "{json}");
            if nodes.iter().all(|n| n["reachable"] == true) {
                return;
            }
            assert!(Instant::now() < deadline, "peer never reachable: {json}");
        } else {
            assert!(Instant::now() < deadline, "health HTTP {status}: {body}");
        }
        std::thread::sleep(Duration::from_millis(200));
    }
}
