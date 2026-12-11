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

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration-test target: clippy.toml allow-unwrap-in-tests does not cover \
non-#[test] helper fns in tests/*.rs"
)]

mod common;
#[path = "support/ports.rs"]
mod ports;
#[path = "support/tls_cluster.rs"]
mod tls_cluster;

use std::path::Path;
use std::process::Command;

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

#[test]
fn files_mode_mldsa65_keys_from_disk_handshake_with_ml_dsa() {
    let dir = tempfile::tempdir().unwrap();
    let ca = dir.path().join("cluster-ca");
    let ca_s = ca.to_str().unwrap();
    cluster_tls(&["init", "--out", ca_s, "--alg", "mldsa65"]);
    for id in 0..2 {
        let out = dir.path().join(format!("node-{id}"));
        cluster_tls(&[
            "issue",
            "--ca",
            ca_s,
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
