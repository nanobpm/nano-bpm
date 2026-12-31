//! ML-DSA-65 `/cluster` handshakes between two nodes started through the
//! real CLI (#2742, follow-up of #2454).
//!
//! The `pq_tls.rs` handshake tests in `nano-server-net` build their TLS
//! configs in-process, so they bypass the binary's own key-loading path.
//! These tests start two real server processes and let each resolve its
//! cluster TLS identity exactly as in production:
//!
//! * **auto mode**, `NANOBPMN_CLUSTER_TLS_SIG=mldsa65`, with the cluster
//!   secret (the root of the derived CA and leaf keys) read from a secret file
//!   on disk through `[cluster.secret] file`;
//! * **files mode**, `NANOBPMN_CLUSTER_TLS_SIG=mldsa65`, with an ML-DSA-65 CA
//!   and node keys minted by the binary's own `cluster-tls init/issue --alg
//!   mldsa65` and loaded from disk by `NANOBPMN_CLUSTER_TLS_CERT/KEY/CA`.
//!
//! Each asserts the nodes link and replicate, and that BOTH directions of the
//! link negotiated the ML-DSA-65 signature scheme
//! (`nanobpm_cluster_tls_links_total{peer_signature="ML_DSA_65"}`) and never
//! a classical one.
//!
//! The `[cluster.mtls]` tests (#3043) configure files mode through the TOML
//! config file ONLY (no `NANOBPMN_CLUSTER_TLS*` variable is set): two nodes
//! holding leaves from the same CA link and replicate, and a node holding a
//! leaf from another CA is refused by its peer.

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
#[path = "support/tls_cluster.rs"]
mod tls_cluster;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use tls_cluster::{Node, SECRET, assert_link_and_replicate, node_command};

const ML_DSA: &str = "ML_DSA_65";

/// A current-build node command with `NANOBPMN_CLUSTER_TLS_SIG=mldsa65`.
fn mldsa_node(dir: &Path, id: u32) -> Command {
    let mut cmd = node_command(common::server_command(), &dir.join(format!("node{id}.log")));
    cmd.env("NANOBPMN_CLUSTER_TLS_SIG", "mldsa65");
    cmd
}

/// Both nodes recorded an inbound and an outbound ML-DSA-65 link, and no link
/// signed with anything else.
fn assert_only_ml_dsa_links(nodes: [&Node; 2]) {
    for node in nodes {
        node.wait_for_link("outbound", ML_DSA);
        node.wait_for_link("inbound", ML_DSA);
        let links = node.tls_links();
        assert!(
            links
                .iter()
                .all(|l| l.contains(&format!("peer_signature=\"{ML_DSA}\""))),
            "node {} negotiated a non-ML-DSA link: {links:?}",
            node.port
        );
    }
}

#[test]
fn auto_mode_mldsa65_nodes_started_by_the_cli_handshake_with_ml_dsa() {
    let dir = tempfile::tempdir().unwrap();
    let secret_file = dir.path().join("cluster-secret.toml");
    std::fs::write(&secret_file, format!("current = \"{SECRET}\"\n")).unwrap();
    let config = dir.path().join("nanobpm.toml");
    std::fs::write(
        &config,
        format!(
            "[cluster.secret]\nfile = {:?}\n",
            secret_file.display().to_string()
        ),
    )
    .unwrap();
    let [p0, p1] = ports::reserve_node_ports::<2>();
    let nodes = format!("http://127.0.0.1:{p0},http://127.0.0.1:{p1}");
    let start = |id: u32, port: u16| {
        let mut cmd = mldsa_node(dir.path(), id);
        cmd.env("NANOBPM_CONFIG", &config)
            .env_remove("NANOBPMN_CLUSTER_SECRET");
        Node::start(
            cmd,
            dir.path(),
            id,
            &nodes,
            port,
            dir.path().join(format!("node{id}.log")),
        )
    };
    let node0 = start(0, p0);
    let node1 = start(1, p1);
    assert_link_and_replicate(&node0, &node1);
    assert_only_ml_dsa_links([&node0, &node1]);
}

/// Runs the binary's `cluster-tls` subcommand.
fn cluster_tls(args: &[&str]) {
    let out = Command::new(common::server_bin())
        .arg("cluster-tls")
        .args(args)
        .output()
        .expect("run cluster-tls");
    assert!(
        out.status.success(),
        "cluster-tls {args:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

/// Mints a CA into `dir/<name>` with the binary's own `cluster-tls init`.
fn init_ca(dir: &Path, name: &str) -> PathBuf {
    let ca = dir.join(name);
    cluster_tls(&["init", "--out", ca.to_str().unwrap(), "--alg", "mldsa65"]);
    ca
}

/// Issues node `id`'s leaf from `ca` into `dir/<out>`; returns (cert, key).
fn issue_leaf(dir: &Path, ca: &Path, id: u32, out: &str) -> (PathBuf, PathBuf) {
    let out = dir.join(out);
    cluster_tls(&[
        "issue",
        "--ca",
        ca.to_str().unwrap(),
        "--node",
        &format!("node-{id}"),
        "--san",
        "localhost,127.0.0.1",
        "--days",
        "30",
        "--out",
        out.to_str().unwrap(),
        "--alg",
        "mldsa65",
    ]);
    (
        out.join(format!("node-{id}.pem")),
        out.join(format!("node-{id}-key.pem")),
    )
}

#[test]
fn files_mode_mldsa65_keys_from_disk_handshake_with_ml_dsa() {
    let dir = tempfile::tempdir().unwrap();
    let ca = init_ca(dir.path(), "cluster-ca");
    for id in 0..2 {
        issue_leaf(dir.path(), &ca, id, &format!("node-{id}"));
    }
    // Files mode needs `https://` peer URLs (the uplink refuses plaintext).
    let [p0, p1] = ports::reserve_node_ports::<2>();
    let nodes = format!("https://127.0.0.1:{p0},https://127.0.0.1:{p1}");
    let start = |id: u32, port: u16| {
        let material = dir.path().join(format!("node-{id}"));
        let mut cmd = mldsa_node(dir.path(), id);
        cmd.env(
            "NANOBPMN_CLUSTER_TLS_CERT",
            material.join(format!("node-{id}.pem")),
        )
        .env(
            "NANOBPMN_CLUSTER_TLS_KEY",
            material.join(format!("node-{id}-key.pem")),
        )
        .env("NANOBPMN_CLUSTER_TLS_CA", ca.join("ca.pem"));
        Node::start(
            cmd,
            dir.path(),
            id,
            &nodes,
            port,
            dir.path().join(format!("node{id}.log")),
        )
    };
    let node0 = start(0, p0);
    let node1 = start(1, p1);
    assert_link_and_replicate(&node0, &node1);
    assert_only_ml_dsa_links([&node0, &node1]);
}

/// Starts node `id` with `[cluster.mtls]` files mode set ONLY in its TOML
/// config file (`cert`/`key`/`ca` paths); `node_command` clears every
/// `NANOBPMN_CLUSTER_TLS*` variable, so the binary resolves the cluster
/// transport from the config file alone.
fn start_toml_mtls_node(
    dir: &Path,
    id: u32,
    nodes: &str,
    port: u16,
    leaf: &(PathBuf, PathBuf),
    ca_pem: &Path,
) -> Node {
    let config = dir.join(format!("node{id}.toml"));
    std::fs::write(
        &config,
        format!(
            "[cluster.mtls]\nmode = \"files\"\ncert = {:?}\nkey = {:?}\nca = {:?}\n",
            leaf.0.display().to_string(),
            leaf.1.display().to_string(),
            ca_pem.display().to_string(),
        ),
    )
    .unwrap();
    let log = dir.join(format!("node{id}.log"));
    let mut cmd = node_command(common::server_command(), &log);
    cmd.env("NANOBPM_CONFIG", &config);
    Node::start(cmd, dir, id, nodes, port, log)
}

/// #3043: two nodes configured only through TOML `[cluster.mtls]` link over
/// mutual TLS (both directions recorded as TLS links) and replicate.
#[test]
fn toml_only_cluster_mtls_nodes_link_over_mtls() {
    let dir = tempfile::tempdir().unwrap();
    let ca = init_ca(dir.path(), "cluster-ca");
    let ca_pem = ca.join("ca.pem");
    let [p0, p1] = ports::reserve_node_ports::<2>();
    let nodes = format!("https://127.0.0.1:{p0},https://127.0.0.1:{p1}");
    let leaf0 = issue_leaf(dir.path(), &ca, 0, "node-0");
    let leaf1 = issue_leaf(dir.path(), &ca, 1, "node-1");
    let node0 = start_toml_mtls_node(dir.path(), 0, &nodes, p0, &leaf0, &ca_pem);
    let node1 = start_toml_mtls_node(dir.path(), 1, &nodes, p1, &leaf1, &ca_pem);
    assert_link_and_replicate(&node0, &node1);
    assert_only_ml_dsa_links([&node0, &node1]);
}

/// #3043: a peer whose leaf comes from another CA is refused. Node 1 holds a
/// leaf from a rogue CA (and trusts only that CA), so neither direction of
/// the link can authenticate: node 0 never records a TLS link, and a command
/// for a partition node 1 owns is never forwarded (a forwarded command for a
/// missing instance would answer 404).
#[test]
fn toml_only_cluster_mtls_refuses_a_peer_from_another_ca() {
    let dir = tempfile::tempdir().unwrap();
    let ca = init_ca(dir.path(), "cluster-ca");
    let rogue = init_ca(dir.path(), "rogue-ca");
    let [p0, p1] = ports::reserve_node_ports::<2>();
    let nodes = format!("https://127.0.0.1:{p0},https://127.0.0.1:{p1}");
    let leaf0 = issue_leaf(dir.path(), &ca, 0, "node-0");
    let leaf1 = issue_leaf(dir.path(), &rogue, 1, "node-1");
    let node0 = start_toml_mtls_node(dir.path(), 0, &nodes, p0, &leaf0, &ca.join("ca.pem"));
    let node1 = start_toml_mtls_node(dir.path(), 1, &nodes, p1, &leaf1, &rogue.join("ca.pem"));
    // Same probe `assert_link_and_replicate` uses to see forwarding come up
    // (it takes well under this window when the CAs match).
    let missing = (1u64 << 51) | 1;
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        let got = tls_cluster::request(
            node0.port,
            "POST",
            &format!("/v2/process-instances/{missing}/cancellation"),
            Some("{}"),
        );
        assert_ne!(
            got.as_ref().map(|g| g.0),
            Some(404),
            "a command was forwarded to a peer from another CA: {got:?}\nnode0 log:\n{}",
            node0.log_text()
        );
        std::thread::sleep(Duration::from_millis(250));
    }
    for node in [&node0, &node1] {
        let links = node.tls_links();
        assert!(
            links.is_empty(),
            "node {} recorded a TLS link with a peer from another CA: {links:?}",
            node.port
        );
    }
}
