//! Falcon job push after a node loss in a real RF=3 cluster (#4585).
//!
//! A survivor leads more than one partition once a node is gone. A worker whose
//! subscriptions each hold ONE job credit was then never offered the jobs of
//! one partition: a one-job activation asked a single led partition, and the
//! rotation that picks it was reduced by the number of partitions the node
//! statically OWNS (one here), so it was the first led partition every time.
//!
//! After one node is killed, a fresh worker on EACH survivor must be offered
//! every available job of every partition, whatever number of idle
//! subscriptions shares its connection (they advance the same rotation).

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

use std::collections::BTreeSet;
use std::time::Duration;

use futures_util::{SinkExt as _, StreamExt as _};
use raft_cluster::{Cluster, partition_of, request, service_task_bpmn, wait_for};
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message;

const NODES: usize = 3;
const PARTITIONS: usize = 3;
/// Idle subscriptions next to the worked one, per round.
const IDLE_SUBSCRIPTIONS: [usize; 3] = [0, 1, 2];
/// Far above the dispatcher's 200 ms backstop tick, far below the minute for
/// which the defect left jobs unoffered.
const OFFER_DEADLINE: Duration = Duration::from_secs(20);

/// Creates instances through `via` until every partition holds at least one.
fn create_on_every_partition(c: &Cluster, via: usize) -> BTreeSet<u64> {
    let mut keys = BTreeSet::new();
    let mut landed = [false; PARTITIONS];
    for _ in 0..24 {
        let key = c.try_create(via, "demo").expect("create an instance");
        landed[partition_of(key)] = true;
        keys.insert(key);
        if !landed.contains(&false) {
            return keys;
        }
    }
    panic!("creates through node {via} never covered every partition: {landed:?}");
}

/// What every running node reports about the jobs of `instances`: whether a job
/// that was not offered is leased, and to which worker (#4902).
fn job_report(c: &Cluster, instances: &BTreeSet<u64>) -> String {
    let mut report = String::new();
    for node in c.running() {
        for key in instances {
            let body = json!({"filter": {"processInstanceKey": key.to_string()}}).to_string();
            let answer = match request(c.port(node), "POST", "/v2/jobs/search", Some(&body)) {
                Some((status, body)) => format!("{status} {body}"),
                None => "no response".to_string(),
            };
            report.push_str(&format!("\n  node {node}, instance {key}: {answer}"));
        }
    }
    report
}

/// Attaches a fresh worker named `worker` to `port`, one credit per
/// subscription, and returns the instances of `expected` whose job was NOT
/// offered within the deadline. Each offered job is completed and its credit
/// returned, as a real worker does.
///
/// The worker is gone from the node when this returns: it closes the stream and
/// waits for the node to end it. A job written to a socket whose worker just
/// vanished counts as delivered and stays leased (at-least-once), so a worker
/// that merely dropped its socket could take a job of the next round (#4902).
async fn unoffered(
    port: u16,
    worker: &str,
    idle: usize,
    expected: &BTreeSet<u64>,
) -> BTreeSet<u64> {
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://127.0.0.1:{port}/falcon"))
        .await
        .expect("connect the worker");
    let types = (0..idle)
        .map(|i| format!("idle-{i}"))
        .chain(["demo-work".to_string()]);
    for job_type in types {
        let subscribe = json!({
            "type": "subscribe",
            "jobType": job_type,
            "jobCredits": 1,
            "timeout": 600_000,
            "worker": worker,
            "withLease": true,
        });
        ws.send(Message::text(subscribe.to_string())).await.unwrap();
    }
    let mut missing = expected.clone();
    let _ = tokio::time::timeout(OFFER_DEADLINE, async {
        let mut corr = 0u64;
        while !missing.is_empty() {
            let frame = ws.next().await.expect("open stream").expect("ws frame");
            let Message::Text(text) = frame else { continue };
            let frame: Value = serde_json::from_str(&text).unwrap();
            if frame["type"] != "job" {
                continue;
            }
            let job = &frame["job"];
            let instance = job["processInstanceKey"].as_str().unwrap().parse().unwrap();
            missing.remove(&instance);
            corr += 1;
            for reply in [
                json!({
                    "type": "completeJob",
                    "corr": corr,
                    "jobKey": job["jobKey"],
                    "leaseToken": job["leaseToken"],
                }),
                json!({"type": "jobCredits", "jobType": "demo-work", "n": 1}),
            ] {
                ws.send(Message::text(reply.to_string())).await.unwrap();
            }
        }
    })
    .await;
    ws.close(None).await.expect("close the worker's stream");
    tokio::time::timeout(OFFER_DEADLINE, async {
        while let Some(Ok(_)) = ws.next().await {}
    })
    .await
    .expect("the node ends the closed stream");
    missing
}

#[test]
fn rf3_survivor_streams_offer_every_partitions_jobs_after_a_node_loss() {
    let mut c = Cluster::new::<NODES>(PARTITIONS as u64, &[]);
    for id in 0..NODES {
        c.start(id);
    }
    let boot = c.wait_converged("the initial cluster to elect leaders");
    c.deploy(0, "demo", &service_task_bpmn("demo"));

    let victim = usize::try_from(boot[0]).unwrap();
    c.stop(victim);
    let leaders = c.wait_converged(&format!("failover after stopping node {victim}"));
    for via in c.running() {
        wait_for("creates to be accepted", Duration::from_secs(60), || {
            c.try_create(via, "demo").is_ok()
        });
    }

    let rt = tokio::runtime::Runtime::new().unwrap();
    for via in c.running() {
        for idle in IDLE_SUBSCRIPTIONS {
            let keys = create_on_every_partition(&c, via);
            let missing = rt.block_on(unoffered(
                c.port(via),
                &format!("worker-node{via}-idle{idle}"),
                idle,
                &keys,
            ));
            let partitions: BTreeSet<_> = missing.iter().map(|&k| partition_of(k)).collect();
            assert!(
                missing.is_empty(),
                "node {via}, {idle} idle subscription(s): the jobs of {} of {} instances were \
                 never offered, on partition(s) {partitions:?} (leaders {leaders:?}); \
                 jobs as each running node reports them:{}",
                missing.len(),
                keys.len(),
                job_report(&c, &missing),
            );
        }
    }
    c.assert_running();
}
