//! A 2-node cluster of real server processes for the `/cluster` TLS
//! end-to-end tests (#2742): `cluster_tls_cli_e2e.rs` (two current-build
//! nodes) and `cluster_tls_interop_e2e.rs` (a previous release next to the
//! current build).
//!
//! Each node is started through its CLI exactly as an operator would start
//! it (environment + optional config file), so the cluster TLS material is
//! resolved by the binary's own startup path, never by the test.
//!
//! Include with `#[path = "support/tls_cluster.rs"] mod tls_cluster;` next to
//! `mod common;` and the `ports` module.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::time::{Duration, Instant};

/// The cluster secret every node of these tests shares.
pub const SECRET: &str = "cluster-tls-e2e-secret";
/// Partitions of the test cluster: node 0 owns 0 and 2, node 1 owns 1 and 3.
pub const PARTITIONS: u64 = 4;

/// Prepares a server `cmd` (from `common::server_command` /
/// `common::server_command_for`) for a cluster node: stdout (where the
/// server writes its tracing) and stderr both redirected to `log`, so failure
/// diagnostics and uploaded node logs carry the TLS handshake and replication
/// tracing; the shared cluster secret, and every inherited cluster TLS / config setting
/// cleared, so a test sets exactly the TLS configuration it exercises.
pub fn node_command(mut cmd: Command, log: &Path) -> Command {
    let file = std::fs::File::create(log).expect("create node log");
    let out = file.try_clone().expect("clone node log handle");
    cmd.stdout(out)
        .stderr(file)
        .env("NANOBPMN_CLUSTER_SECRET", SECRET);
    for var in [
        "NANOBPM_CONFIG",
        "NANOBPM_API_TOKEN",
        "NANOBPMN_INTERNAL_ADDR",
        "NANOBPMN_CLUSTER_TLS",
        "NANOBPMN_CLUSTER_TLS_CERT",
        "NANOBPMN_CLUSTER_TLS_KEY",
        "NANOBPMN_CLUSTER_TLS_CA",
        "NANOBPMN_CLUSTER_TLS_SIG",
        "NANOBPMN_CLUSTER_TLS_TRUST_LEGACY",
        "NANOBPMN_CLUSTER_TLS_ENFORCE",
    ] {
        cmd.env_remove(var);
    }
    cmd
}

/// One running node; its whole process group is killed and reaped on drop.
pub struct Node {
    child: Child,
    pub port: u16,
    pub log: PathBuf,
}

impl Node {
    /// Starts node `id` of the cluster `nodes` from `cmd` (made by
    /// [`node_command`] with `log`, plus the TLS environment under test). This
    /// sets the topology and the data dir and turns `/metrics` on (it carries
    /// the negotiated link security, #2454).
    pub fn start(
        mut cmd: Command,
        dir: &Path,
        id: u32,
        nodes: &str,
        port: u16,
        log: PathBuf,
    ) -> Self {
        let data = dir.join(format!("data-{id}"));
        std::fs::create_dir_all(&data).expect("create node data dir");
        cmd.env("NANOBPMN_DATA_DIR", &data)
            .env("NANOBPMN_NODES", nodes)
            .env("NANOBPMN_NODE_ID", id.to_string())
            .env("NANOBPMN_PARTITIONS", PARTITIONS.to_string())
            .env("NANOBPMN_METRICS", "on")
            .env("PORT", port.to_string())
            .env("RUST_LOG", "info");
        let child = cmd.spawn().expect("spawn server binary");
        let node = Self { child, port, log };
        node.wait_until_ready();
        node
    }

    fn wait_until_ready(&self) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while Instant::now() < deadline {
            if let Some((200, _)) = request(self.port, "GET", "/v2/topology", None) {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        panic!(
            "node on port {} never became ready; log:\n{}",
            self.port,
            self.log_text()
        );
    }

    /// The node's stdout + stderr log so far (for failure messages).
    pub fn log_text(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    /// Polls `method path` until `accept`, for at most 60 s; returns the last
    /// answer.
    pub fn request_until(
        &self,
        method: &str,
        path: &str,
        body: Option<&str>,
        accept: impl Fn(u16, &str) -> bool,
    ) -> (u16, String) {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let got = request(self.port, method, path, body).unwrap_or((0, String::new()));
            if accept(got.0, &got.1) || Instant::now() >= deadline {
                return got;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// The `/cluster` TLS link counter lines of `/metrics`
    /// (`nanobpm_cluster_tls_links_total{direction=…,peer_signature=…}`).
    ///
    /// Fails closed: panics (with the log) unless `/metrics` answers 200, so
    /// an unreachable or crashed node can never read as "no links".
    pub fn tls_links(&self) -> Vec<String> {
        let (status, body) = self.request_until("GET", "/metrics", None, |s, _| s == 200);
        assert_eq!(
            status,
            200,
            "node {} did not serve /metrics (status {status}); refusing to read it as no TLS links\nlog:\n{}",
            self.port,
            self.log_text()
        );
        body.lines()
            .filter(|l| l.starts_with("nanobpm_cluster_tls_links_total{"))
            .map(str::to_string)
            .collect()
    }

    /// Waits until this node has recorded an established `direction` link
    /// whose peer authenticated with `signature`; panics with the counters
    /// and the log otherwise.
    pub fn wait_for_link(&self, direction: &str, signature: &str) {
        let wanted = format!("direction=\"{direction}\",peer_signature=\"{signature}\"");
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let links = self.tls_links();
            if links.iter().any(|l| l.contains(&wanted)) {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "node {} recorded no {direction} link signed with {signature}: {links:?}\nlog:\n{}",
                self.port,
                self.log_text()
            );
            std::thread::sleep(Duration::from_millis(200));
        }
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        #[cfg(unix)]
        // SAFETY: the node was spawned as a process-group leader.
        unsafe {
            libc::kill(-(self.child.id() as i32), libc::SIGKILL);
        }
        #[cfg(not(unix))]
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// One HTTP/1.1 request with `Connection: close`; `None` on a connection
/// error.
pub fn request(port: u16, method: &str, path: &str, body: Option<&str>) -> Option<(u16, String)> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .ok()?;
    stream
        .set_write_timeout(Some(Duration::from_secs(10)))
        .ok()?;
    let body = body.unwrap_or("");
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).ok()?;
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).ok()?;
    let raw = String::from_utf8_lossy(&raw);
    let status = raw.split_whitespace().nth(1)?.parse().ok()?;
    let body = raw
        .split_once("\r\n\r\n")
        .map(|(_, b)| b.to_string())
        .unwrap_or_default();
    Some((status, body))
}

fn has_demo(body: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(body)
        .ok()
        .and_then(|j| {
            j["items"].as_array().map(|items| {
                items
                    .iter()
                    .any(|i| i["processDefinitionId"].as_str() == Some("demo"))
            })
        })
        .unwrap_or(false)
}

/// Asserts the two nodes link and replicate over `/cluster`:
///
/// * node 0's seeded `demo` definition is projected on BOTH nodes (node 0's
///   startup broadcast crossed the link);
/// * a command for a partition the OTHER node owns is forwarded, in both
///   directions (a nonexistent instance answers 404 only once the link is up;
///   it mutates nothing);
/// * an instance created at node 0 on a partition node 1 owns is readable
///   from both nodes.
pub fn assert_link_and_replicate(node0: &Node, node1: &Node) {
    for node in [node0, node1] {
        let (status, body) = node.request_until(
            "POST",
            "/v2/process-definitions/search",
            Some("{}"),
            |s, b| s == 200 && has_demo(b),
        );
        assert!(
            status == 200 && has_demo(&body),
            "demo definition never reached node {}: {status} {body}\nlog:\n{}",
            node.port,
            node.log_text()
        );
    }
    for (node, peer_partition) in [(node0, 1u64), (node1, 0u64)] {
        let missing = (peer_partition << 51) | 1;
        let (status, body) = node.request_until(
            "POST",
            &format!("/v2/process-instances/{missing}/cancellation"),
            Some("{}"),
            |s, _| s == 404,
        );
        assert_eq!(
            status,
            404,
            "command forwarding from node {} never came up: {body}\nlog:\n{}",
            node.port,
            node.log_text()
        );
    }
    // Creates at one gateway are placed round-robin across every partition;
    // keep creating until one lands on a partition node 1 owns.
    let mut remote = None;
    for _ in 0..(PARTITIONS * 4) {
        let (status, body) = node0.request_until(
            "POST",
            "/v2/process-instances",
            Some(r#"{"processDefinitionId":"demo"}"#),
            |s, _| s == 200,
        );
        assert_eq!(status, 200, "create failed: {body}");
        let json: serde_json::Value = serde_json::from_str(&body).expect("create response JSON");
        let key: u64 = json["processInstanceKey"]
            .as_str()
            .expect("processInstanceKey")
            .parse()
            .expect("numeric key");
        if (key >> 51) % 2 == 1 {
            remote = Some(key);
            break;
        }
    }
    let key = remote.expect("no create was placed on a partition node 1 owns");
    for node in [node0, node1] {
        let (status, body) = node.request_until(
            "GET",
            &format!("/v2/process-instances/{key}"),
            None,
            |s, _| s == 200,
        );
        assert_eq!(
            status, 200,
            "instance {key} not readable from node {}: {body}",
            node.port
        );
    }
}
