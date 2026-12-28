//! A clustered node whose settings name another member than its data directory
//! refuses to start (#4713, ADR 0076 section 2). Real binaries.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration-test target: clippy.toml allow-unwrap-in-tests does not cover \
non-#[test] helper fns in tests/*.rs"
)]

mod common;
#[path = "support/ports.rs"]
mod ports;
#[path = "support/raft_cluster.rs"]
mod raft_cluster;
mod server_guard;

use std::process::Stdio;
use std::time::{Duration, Instant};

use raft_cluster::{Cluster, wait_for};

#[test]
fn a_node_with_another_members_data_directory_refuses_to_start() {
    let mut c = Cluster::new::<3>(3, &[("NANOBPMN_REPLICATION", "quorum".to_string())]);
    let file = c.members[1].data.join("node-identity.json");
    c.start(1);
    wait_for("the identity file", Duration::from_secs(60), || {
        file.exists()
    });
    c.stop(1);
    let identity = c.identity(1);
    assert_eq!(identity["memberId"], 1);

    for (key, value, setting) in [
        ("NANOBPMN_NODE_ID", "2", "NANOBPMN_NODE_ID is 2"),
        // Alone it would run as member 0.
        ("NANOBPMN_NODES", "", "this node is member 0"),
        ("NANOBPMN_NODE_ID", "7", "from 0 to 2"),
    ] {
        let mut cmd = c.command(1);
        cmd.env(key, value)
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        let mut child = cmd.spawn().unwrap();
        let deadline = Instant::now() + Duration::from_secs(60);
        let code = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status.code();
            }
            if Instant::now() > deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("{key}={value}: the node did not refuse to start");
            }
            std::thread::sleep(Duration::from_millis(50));
        };
        let mut stderr = String::new();
        std::io::Read::read_to_string(&mut child.stderr.take().unwrap(), &mut stderr).unwrap();
        assert_eq!(code, Some(2), "{key}={value}: {stderr}");
        assert!(stderr.contains("refusing to start"), "{stderr}");
        assert!(stderr.contains(setting), "{key}={value}: {stderr}");
        assert_eq!(c.identity(1), identity, "{key}={value}");
    }

    // The right settings still start it, under the same identity.
    c.start(1);
    wait_for("node 1 to answer", Duration::from_secs(60), || {
        raft_cluster::request(c.port(1), "GET", "/debug/raft", None).is_some()
    });
    assert_eq!(c.identity(1), identity);
}
