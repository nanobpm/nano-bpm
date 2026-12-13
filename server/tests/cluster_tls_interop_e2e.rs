//! Real old-binary interop for `/cluster` TLS (#2742, follow-up of #2454).
//!
//! `pq_tls.rs` simulates the older peer with the CURRENT identity code. This
//! runs the previous released server binary (`NANO_UPGRADE_OLD_BIN`, built by
//! `scripts/upgrade-harness.sh tls-run` from the newest rolling-upgradable
//! release tag) next to a node built from HEAD, as a 2-node cluster, and
//! asserts they link over mutual TLS and replicate:
//!
//! 1. **`NANOBPMN_CLUSTER_TLS_SIG=ecdsa-p384`** on both nodes — the
//!    classical escape hatch: both directions authenticate with ECDSA P-384;
//! 2. **HEAD default config + `NANOBPMN_CLUSTER_TLS_TRUST_LEGACY=true`** next
//!    to an old node on P-384 — the rolling upgrade of docs/upgrading.md: HEAD
//!    signs with its default ML-DSA-65 (#2745) and the old P-384 node must
//!    verify it, while HEAD accepts the old node's P-384 leaf.
//!
//! The old node's signature is always set explicitly, never left to its
//! release default (#2912, #2913): the previous release is a moving target.
//! Until v0.21.0 its default was P-384; v0.21.0 ships the ML-DSA-65 default,
//! so a scenario that relied on the old default silently changed meaning (an
//! ML-DSA-65 old node never links to a P-384-only HEAD, and never shows a
//! P-384 link) the day that release was tagged. v0.20.0 and later read
//! `NANOBPMN_CLUSTER_TLS_SIG`; a release that predates it ignores the variable
//! and signs with P-384 anyway, so pinning it is safe for every candidate.
//!
//! Ignored by default: it needs the old binary. Nightly workflow
//! `upgrade-harness-nightly.yml`, job `cluster-tls-interop`.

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

use std::path::{Path, PathBuf};
use std::process::Command;

use tls_cluster::{Node, assert_link_and_replicate, node_command};

const ECDSA: &str = "ECDSA_NISTP384_SHA384";
const ML_DSA: &str = "ML_DSA_65";

fn old_bin() -> PathBuf {
    let bin = std::env::var_os("NANO_UPGRADE_OLD_BIN")
        .map(PathBuf::from)
        .expect("NANO_UPGRADE_OLD_BIN must name the previous release's server binary");
    assert!(bin.is_file(), "old binary {} does not exist", bin.display());
    bin
}

/// The old node's TLS environment for every scenario: a cluster still on the
/// classical P-384 auto CA. Set explicitly, never inherited from the old
/// release's default, which changed in v0.21.0 (#2912, #2913).
const OLD_ENV: &[(&str, &str)] = &[("NANOBPMN_CLUSTER_TLS_SIG", "ecdsa-p384")];

/// Starts the old release as node 0 with [`OLD_ENV`] (it seeds the `demo`
/// definition, so its replication to HEAD is exercised) and HEAD as node 1
/// with `new_env`.
fn mixed_cluster(dir: &Path, new_env: &[(&str, &str)]) -> (Node, Node) {
    let [p0, p1] = ports::reserve_node_ports::<2>();
    let nodes = format!("http://127.0.0.1:{p0},http://127.0.0.1:{p1}");
    let log0 = dir.join("old-node0.log");
    let mut old_cmd: Command = node_command(common::server_command_for(&old_bin()), &log0);
    for (k, v) in OLD_ENV {
        old_cmd.env(k, v);
    }
    let old = Node::start(old_cmd, dir, 0, &nodes, p0, log0);
    let log1 = dir.join("new-node1.log");
    let mut cmd: Command = node_command(common::server_command(), &log1);
    for (k, v) in new_env {
        cmd.env(k, v);
    }
    let new = Node::start(cmd, dir, 1, &nodes, p1, log1);
    (old, new)
}

/// Keeps the node logs for the CI artifact (`NANO_UPGRADE_SCRATCH`) instead
/// of a self-deleting temp dir.
fn scratch(name: &str) -> (Option<tempfile::TempDir>, PathBuf) {
    match std::env::var_os("NANO_UPGRADE_SCRATCH") {
        Some(root) => {
            let dir = PathBuf::from(root).join(format!("cluster-tls-{name}"));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            (None, dir)
        }
        None => {
            let tmp = tempfile::tempdir().unwrap();
            let dir = tmp.path().to_path_buf();
            (Some(tmp), dir)
        }
    }
}

#[test]
#[ignore = "needs the previous release binary: scripts/upgrade-harness.sh tls-run <outdir>"]
fn old_release_links_and_replicates_with_head_ecdsa_p384() {
    let (_tmp, dir) = scratch("ecdsa-p384");
    let (old, new) = mixed_cluster(&dir, &[("NANOBPMN_CLUSTER_TLS_SIG", "ecdsa-p384")]);
    assert_link_and_replicate(&old, &new);
    // HEAD (ecdsa-p384) saw the old node authenticate with P-384 on
    // both the link it dialled and the link it accepted.
    new.wait_for_link("outbound", ECDSA);
    new.wait_for_link("inbound", ECDSA);
}

#[test]
#[ignore = "needs the previous release binary: scripts/upgrade-harness.sh tls-run <outdir>"]
fn old_release_links_and_replicates_with_head_default_trust_legacy() {
    let (_tmp, dir) = scratch("default-trust-legacy");
    // No NANOBPMN_CLUSTER_TLS_SIG: the default is mldsa65 (#2745).
    let (old, new) = mixed_cluster(&dir, &[("NANOBPMN_CLUSTER_TLS_TRUST_LEGACY", "true")]);
    assert_link_and_replicate(&old, &new);
    // HEAD accepted the old (pinned P-384) node's leaf in both directions …
    new.wait_for_link("outbound", ECDSA);
    new.wait_for_link("inbound", ECDSA);
    // … and the old node verified HEAD's ML-DSA-65 leaf (the old release
    // records links too: it is the release that introduced the counters).
    old.wait_for_link("outbound", ML_DSA);
    old.wait_for_link("inbound", ML_DSA);
}
