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

use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use raft_cluster::{Cluster, wait_for};

/// Runs `cmd` until it exits, and checks that it refused to start for `reason`.
fn assert_refused(mut cmd: Command, reason: &str) {
    cmd.stdout(Stdio::null()).stderr(Stdio::piped());
    let mut child = cmd.spawn().unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    let code = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status.code();
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("the node did not refuse to start, expected: {reason}");
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    let mut stderr = String::new();
    std::io::Read::read_to_string(&mut child.stderr.take().unwrap(), &mut stderr).unwrap();
    assert_eq!(code, Some(2), "{reason}: {stderr}");
    assert!(stderr.contains("refusing to start"), "{stderr}");
    assert!(stderr.contains(reason), "expected {reason}: {stderr}");
}

/// Without a data directory there is no identity, but the id must still name a
/// member: read as 0, it would run a second member 0.
#[test]
fn an_in_memory_node_with_an_invalid_id_refuses_to_start() {
    let c = Cluster::new::<3>(3, &[]);
    let mut cmd = c.command(1);
    cmd.env_remove("NANOBPMN_DATA_DIR")
        .env_remove("NANOBPMN_JOURNAL")
        .env("NANOBPMN_RAFT", "0")
        .env("NANOBPMN_NODE_ID", "7");
    assert_refused(cmd, "from 0 to 2");
}

#[test]
fn a_node_with_another_members_data_directory_refuses_to_start() {
    let mut c = Cluster::new::<3>(3, &[("NANOBPMN_REPLICATION", "quorum".to_string())]);
    let file = c.members[1].data.join("node-identity.json");
    c.start(1);
    // A first start writes the file twice: `layoutFile` turns true once the layout
    // file exists. Stopped in between, the next start would complete it.
    wait_for("the complete identity", Duration::from_secs(60), || {
        file.exists() && c.identity(1)["layoutFile"] == true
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
        cmd.env(key, value);
        assert_refused(cmd, setting);
        assert_eq!(c.identity(1), identity, "{key}={value}");
    }

    // Member 2 has its own journal, but its read model lies in member 1's
    // directory, directly or through a symlink.
    let fresh = tempfile::tempdir().unwrap();
    let foreign_db = c.members[1].data.join("read-model.sqlite");
    #[cfg(not(unix))]
    let read_dbs = [foreign_db];
    #[cfg(unix)]
    let read_dbs = {
        let links = fresh.path().join("links");
        std::fs::create_dir(&links).unwrap();
        // The shard is what a node opens, so link the shard.
        let shard = "read-model.p2.sqlite";
        std::os::unix::fs::symlink(c.members[1].data.join(shard), links.join(shard)).unwrap();
        [foreign_db, links.join("read-model.sqlite")]
    };
    for db in read_dbs {
        let own = fresh.path().join("own");
        let mut cmd = c.command(2);
        cmd.env_remove("NANOBPMN_DATA_DIR")
            .env("NANOBPMN_JOURNAL", own.join("journal.jsonl"))
            .env("NANOBPMN_READ_DB", &db);
        assert_refused(cmd, "belongs to cluster member 1");
        assert!(!own.join("node-identity.json").exists(), "{db:?}");
        assert_eq!(c.identity(1), identity, "{db:?}");
    }

    // The right settings still start it, under the same identity.
    c.start(1);
    wait_for("node 1 to answer", Duration::from_secs(60), || {
        raft_cluster::request(c.port(1), "GET", "/debug/raft", None).is_some()
    });
    assert_eq!(c.identity(1), identity);
}
