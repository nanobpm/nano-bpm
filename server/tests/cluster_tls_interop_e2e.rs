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
//! 3. **Mixed-version mTLS rollout (#3045)** — the old node runs without
//!    cluster TLS (`NANOBPMN_CLUSTER_TLS=off`) next to HEAD with mTLS enabled
//!    but not enforced (`NANOBPMN_CLUSTER_TLS_ENFORCE=false`); they link in
//!    plaintext, and re-link after either node restarts (#3600). The old
//!    node is then upgraded to HEAD (still not enforced, so the pair moves
//!    to mutual TLS), and finally enforcement is switched on node by node;
//!    the cluster links and replicates at every step.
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
//! Ignored by default: it needs the old binary. Workflow
//! `upgrade-harness.yml` (nightly and on merge batches), job `cluster-tls-interop`.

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
    mixed_cluster_with(dir, OLD_ENV, new_env).1
}

/// The ports of a 2-node test cluster and its `NANOBPMN_NODES` value.
struct Topology {
    ports: [u16; 2],
    nodes: String,
}

/// [`mixed_cluster`] with an explicit `old_env` for the old release; also
/// returns the topology, so a node can be restarted in place.
fn mixed_cluster_with(
    dir: &Path,
    old_env: &[(&str, &str)],
    new_env: &[(&str, &str)],
) -> (Topology, (Node, Node)) {
    let ports = ports::reserve_node_ports::<2>();
    let [p0, p1] = ports;
    let nodes = format!("http://127.0.0.1:{p0},http://127.0.0.1:{p1}");
    let topo = Topology { ports, nodes };
    let old = start_old(dir, &topo, old_env, "old-node0");
    let new = start_head(dir, &topo, 1, new_env, "new-node1");
    (topo, (old, new))
}

/// Starts (or restarts, on its existing data dir) node 0 from the previous
/// release's binary with `env`, logging to `<log_name>.log`.
fn start_old(dir: &Path, topo: &Topology, env: &[(&str, &str)], log_name: &str) -> Node {
    let log = dir.join(format!("{log_name}.log"));
    let mut cmd: Command = node_command(common::server_command_for(&old_bin()), &log);
    for (k, v) in env {
        cmd.env(k, v);
    }
    Node::start(cmd, dir, 0, &topo.nodes, topo.ports[0], log)
}

/// Starts (or restarts, on its existing data dir) node `id` from the HEAD
/// binary with `env`, logging to `<log_name>.log`.
fn start_head(dir: &Path, topo: &Topology, id: u32, env: &[(&str, &str)], log_name: &str) -> Node {
    let log = dir.join(format!("{log_name}.log"));
    let mut cmd: Command = node_command(common::server_command(), &log);
    for (k, v) in env {
        cmd.env(k, v);
    }
    Node::start(cmd, dir, id, &topo.nodes, topo.ports[id as usize], log)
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

/// #3045: a rolling mTLS rollout across a version boundary. Each step keeps
/// the 2-node cluster linked and replicating; a step that split it (a node
/// refusing its peer's transport) fails `assert_link_and_replicate`.
#[test]
#[ignore = "needs the previous release binary: scripts/upgrade-harness.sh tls-run <outdir>"]
fn old_release_without_mtls_rolls_to_enforced_mtls_with_head() {
    let (_tmp, dir) = scratch("mtls-rollout");
    const NOT_ENFORCED: &[(&str, &str)] = &[("NANOBPMN_CLUSTER_TLS_ENFORCE", "false")];
    const OLD_OFF: &[(&str, &str)] = &[("NANOBPMN_CLUSTER_TLS", "off")];
    // 1. Old node without mTLS, HEAD with mTLS enabled but not enforced: HEAD
    //    serves the old node's plaintext dial and falls back to plaintext
    //    when dialling it.
    let (topo, (old, new)) = mixed_cluster_with(&dir, OLD_OFF, NOT_ENFORCED);
    assert_link_and_replicate(&old, &new);
    assert!(
        new.log_text().contains("CLUSTER TLS IS NOT ENFORCED"),
        "HEAD must warn that cluster TLS is not enforced:\n{}",
        new.log_text()
    );
    // 1b. Reconnection across the version boundary (#3600), before any node
    //     is upgraded: restart the old release while HEAD stays up, so HEAD
    //     must re-dial it (TLS first, then the plaintext fallback) and accept
    //     its fresh plaintext dial; then restart HEAD while the old release
    //     stays up, so the old node must re-dial a not-enforced HEAD.
    drop(old);
    let old = start_old(&dir, &topo, OLD_OFF, "old-node0-restarted");
    assert_link_and_replicate(&old, &new);
    drop(new);
    let new = start_head(&dir, &topo, 1, NOT_ENFORCED, "new-node1-restarted");
    assert_link_and_replicate(&old, &new);
    // 2. Upgrade the old node to HEAD, still not enforced: both now present
    //    and verify the auto-mode ML-DSA-65 leaves in both directions.
    drop(old);
    let node0 = start_head(&dir, &topo, 0, NOT_ENFORCED, "head-node0-not-enforced");
    assert_link_and_replicate(&node0, &new);
    node0.wait_for_link("outbound", ML_DSA);
    node0.wait_for_link("inbound", ML_DSA);
    // 3. Switch enforcement on, node by node (the default config).
    drop(new);
    let node1 = start_head(&dir, &topo, 1, &[], "head-node1-enforced");
    assert_link_and_replicate(&node0, &node1);
    node1.wait_for_link("outbound", ML_DSA);
    node1.wait_for_link("inbound", ML_DSA);
    drop(node0);
    let node0 = start_head(&dir, &topo, 0, &[], "head-node0-enforced");
    assert_link_and_replicate(&node0, &node1);
    node0.wait_for_link("outbound", ML_DSA);
    node0.wait_for_link("inbound", ML_DSA);
    assert!(
        !node0.log_text().contains("CLUSTER TLS IS NOT ENFORCED")
            && !node1.log_text().contains("CLUSTER TLS IS NOT ENFORCED"),
        "enforced nodes must not run the relaxed stage"
    );
}
