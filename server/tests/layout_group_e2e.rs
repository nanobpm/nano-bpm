//! The stored cluster layout (#4714, #4715, ADR 0076 section 2): how a fresh and
//! an older cluster get it, and that it alone places the partitions. Real
//! binaries. `upgrade_e2e.rs` has the upgrade from a real older release.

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

use std::time::Duration;

use raft_cluster::{Cluster, partition_of, request, service_task_bpmn, wait_for};
use serde_json::{Value, json};
use server_guard::ServerGuard;

const LIMIT: Duration = Duration::from_secs(90);

/// The layout group as member `id` reports it.
fn status(c: &Cluster, id: usize) -> Option<Value> {
    let (200, body) = request(c.port(id), "GET", "/debug/layout", None)? else {
        return None;
    };
    serde_json::from_str(&body).ok()
}

/// Whether member `id` reports that no quorum backs the group. A member that was
/// elected before the others stopped keeps naming itself the leader, so a leader
/// alone says nothing: only an acknowledgement younger than this does.
fn has_no_quorum(c: &Cluster, id: usize) -> bool {
    const FRESH_MILLIS: u64 = 5_000;
    status(c, id).is_some_and(|s| {
        s["leader"].is_null()
            || (s["leader"] == json!(id)
                && s["millisSinceQuorumAck"]
                    .as_u64()
                    .is_none_or(|ms| ms > FRESH_MILLIS))
    })
}

/// The committed layout in member `id`'s data directory.
fn stored(c: &Cluster, id: usize) -> Option<Value> {
    let bytes = std::fs::read(c.members[id].data.join("layout.json")).ok()?;
    let file: Value = serde_json::from_slice(&bytes).ok()?;
    (!file["layout"].is_null()).then(|| file["layout"].clone())
}

/// Starts every member and waits until each has the layout and a leader of its
/// group.
fn start_all(c: &mut Cluster) {
    for id in 0..c.size() {
        c.start(id);
    }
    wait_for("every member stores the layout", LIMIT, || {
        (0..c.size()).all(|id| {
            stored(c, id).is_some() && status(c, id).is_some_and(|s| s["leader"].is_u64())
        })
    });
}

/// V1, V2: a fresh cluster stores version 1 once, on every member, by quorum
/// although its partitions run `leader-durable`. A restart keeps it.
#[test]
fn a_fresh_cluster_stores_the_first_layout_on_every_member() {
    let env = [("NANOBPMN_REPLICATION", "leader-durable".to_string())];
    let mut c = Cluster::new::<3>(3, &env);
    start_all(&mut c);
    c.wait_converged("every partition has a leader");

    let layout = stored(&c, 0).unwrap();
    assert_eq!(layout["generation"], 1);
    assert_eq!(layout["version"], 1);
    assert_eq!(layout["replicationMode"], "leader-durable");
    assert_eq!(layout["layoutVoters"], json!([0, 1, 2]));
    assert_eq!(layout["partitions"][1]["voters"], json!([1, 2, 0]));
    assert_eq!(layout["partitions"][1]["preferredLeader"], 1);
    for id in 0..3 {
        assert_eq!(stored(&c, id).unwrap(), layout, "node {id}");
        let identity = c.identity(id);
        assert_eq!(layout["clusterId"], identity["clusterId"]);
        assert_eq!(
            layout["members"][id]["directoryId"],
            identity["directoryId"]
        );
        // The partitions have one voter each. The layout group has three.
        assert_eq!(status(&c, id).unwrap()["voters"], json!([0, 1, 2]));
    }

    for id in 0..3 {
        c.stop(id);
    }
    start_all(&mut c);
    c.wait_converged("every partition has a leader again");
    for id in 0..3 {
        assert_eq!(stored(&c, id).unwrap(), layout, "node {id}");
    }
}

/// V5: with two of three members gone the layout group has no quorum. The
/// partition of the last one, which has its own, serves, also after a restart.
#[test]
fn a_partition_serves_while_the_layout_group_has_no_quorum() {
    let mut c = Cluster::new::<3>(3, &[("NANOBPMN_RF", "1".to_string())]);
    start_all(&mut c);
    c.deploy(0, "work.bpmn", &service_task_bpmn("work"));

    // Any member may be the last one, also the leader of the group.
    let kept = 0;
    for id in [1, 2] {
        c.stop(id);
    }
    for round in ["after the loss", "after a restart"] {
        wait_for("the layout group has no quorum", LIMIT, || {
            has_no_quorum(&c, kept)
        });
        wait_for(&format!("a new instance {round}"), LIMIT, || {
            c.try_create(kept, "work")
                .is_ok_and(|key| partition_of(key) == kept)
        });
        assert!(has_no_quorum(&c, kept), "{round}");
        c.stop(kept);
        c.start(kept);
    }
}

/// A single node has no layout group, and no file for one.
#[test]
fn a_single_node_has_no_layout_group() {
    let mut c = Cluster::new::<1>(3, &[("NANOBPMN_NODES", String::new())]);
    c.start(0);
    wait_for("the node answers", LIMIT, || {
        matches!(
            request(c.port(0), "GET", "/debug/layout", None),
            Some((200, body)) if body == "null"
        )
    });
    assert!(!c.members[0].data.join("layout.json").exists());
}

/// The partitions member `id` runs.
fn hosted(c: &Cluster, id: usize) -> Option<Vec<u64>> {
    let (200, body) = request(c.port(id), "GET", "/debug/raft", None)? else {
        return None;
    };
    let mut out: Vec<u64> = body
        .lines()
        .filter_map(|l| {
            l.strip_prefix("partition=")?
                .split(' ')
                .next()?
                .parse()
                .ok()
        })
        .collect();
    out.sort_unstable();
    Some(out)
}

/// Starts member `id` with changed settings.
fn start_with(c: &mut Cluster, id: usize, env: &[(&str, &str)]) {
    let mut cmd = c.command(id);
    cmd.envs(env.iter().copied());
    c.members[id].guard = Some(ServerGuard::new(cmd.spawn().unwrap()));
}

/// V4: after the first start no setting moves a partition. The two that must
/// match refuse the start, the others are reported.
#[test]
fn settings_do_not_place_partitions_once_there_is_a_layout() {
    let mut c = Cluster::new::<3>(3, &[("NANOBPMN_RF", "1".to_string())]);
    start_all(&mut c);
    let layout = stored(&c, 0).unwrap();
    for id in 0..3 {
        c.stop(id);
    }

    for (setting, value) in [
        ("NANOBPMN_PARTITIONS", "4"),
        ("NANOBPMN_REPLICATION", "leader-durable"),
    ] {
        start_with(&mut c, 0, &[(setting, value)]);
        wait_for("the node refuses to start", LIMIT, || {
            let guard = c.members[0].guard.as_mut().unwrap();
            guard.exited().is_some_and(|status| !status.success())
        });
        assert!(
            c.members[0]
                .log_tail(20)
                .contains(&format!("{setting} is {value}")),
            "{}",
            c.members[0].log_tail(20)
        );
        c.stop(0);
    }

    // Each of these would place the partitions otherwise.
    let own = format!("http://127.0.0.1:{}", c.port(0));
    start_with(&mut c, 0, &[("NANOBPMN_NODES", &own)]);
    start_with(&mut c, 1, &[("NANOBPMN_RF", "3")]);
    start_with(&mut c, 2, &[("NANOBPMN_OBSERVERS", "0")]);
    for (id, setting) in ["NANOBPMN_NODES", "NANOBPMN_RF", "NANOBPMN_OBSERVERS"]
        .into_iter()
        .enumerate()
    {
        wait_for(&format!("node {id} runs its partition"), LIMIT, || {
            hosted(&c, id) == Some(vec![id as u64])
        });
        wait_for(&format!("node {id} reports {setting}"), LIMIT, || {
            status(&c, id).is_some_and(|s| {
                s["leader"].is_u64()
                    && s["settingsDiffer"].as_array().is_some_and(|d| {
                        d.len() == 1 && d[0].as_str().unwrap().starts_with(setting)
                    })
            })
        });
        assert_eq!(stored(&c, id).unwrap(), layout, "node {id}");
    }
}

/// Adoption: data directories without the files of a layout, as an older release
/// leaves them, get version 1 for the placement they have.
#[test]
fn a_cluster_older_than_layouts_adopts_its_placement() {
    let mut c = Cluster::new::<3>(3, &[("NANOBPMN_RF", "1".to_string())]);
    start_all(&mut c);
    c.deploy(0, "work.bpmn", &service_task_bpmn("work"));
    let partitions = stored(&c, 0).unwrap()["partitions"].clone();
    for id in 0..3 {
        c.stop(id);
        for file in ["layout.json", "node-identity.json"] {
            std::fs::remove_file(c.members[id].data.join(file)).unwrap();
        }
    }
    start_all(&mut c);
    for id in 0..3 {
        assert_eq!(
            stored(&c, id).unwrap()["partitions"],
            partitions,
            "node {id}"
        );
        assert_eq!(hosted(&c, id), Some(vec![id as u64]), "node {id}");
    }
    wait_for("the deployed process still runs", LIMIT, || {
        c.try_create(0, "work").is_ok()
    });
}
