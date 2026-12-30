//! End-to-end REST create coverage on a real RF=3 Raft cluster across a
//! failover and a restart (#2757, follow-up of #2735 / #2690).
//!
//! #2690: after a member restarted, a failover incumbent kept leading the
//! partitions the restarted member statically owns, and REST create placement
//! forwarded to the static owner instead of the current leader, so a
//! partition got no creates until leadership returned. #2735 fixed the
//! routing kernel (`placement::create_target`) and pinned it with unit tests
//! on routing targets; this harness drives the real binaries over HTTP:
//!
//! 1. **boot** — three members converge; creates through every member land on
//!    every partition.
//! 2. **failover** — one member is stopped; once the survivors agree on new
//!    leaders, creates through each survivor still land on every partition.
//! 3. **restart** — the member comes back; a survivor keeps leading the
//!    partition it statically owns (asserted), and creates through EVERY member (including the
//!    restarted one) must still land on every partition.
//!
//! Every create must succeed on its first attempt except for the product's
//! explicit Tier-1 backpressure (disabled here, see `start`), and every
//! instance must be readable from every member at the end.
//!
//! A second harness covers reads by key while a member is down (#4616): every
//! survivor answers for an instance that ended while its owner was down. A
//! third covers the owner's return (#4919): no member serves an older state
//! than the one already acknowledged and read.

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

use std::time::{Duration, Instant};

use raft_cluster::{Cluster, partition_of, request, service_task_bpmn, wait_for};

const NODES: usize = 3;
const PARTITIONS: u64 = 3;
/// Upper bound of creates through one member before every partition must have
/// received one. Round-robin placement covers them in `PARTITIONS` creates;
/// the slack only absorbs a weighted placement's skew.
const MAX_CREATES_PER_NODE: usize = 24;

/// Waits until every running member serves `demo` and commits a create: the
/// barrier after a topology change (a forward may race a fresh election).
fn wait_creates_accepted(c: &Cluster, step: &str, keys: &mut Vec<u64>) {
    for via in c.running() {
        let mut got = None;
        wait_for(
            &format!("{step}: node {via} to commit a create"),
            Duration::from_secs(60),
            || {
                got = c.try_create(via, "demo").ok();
                got.is_some()
            },
        );
        keys.extend(got);
    }
}

/// Through every running member, strict creates (any failure fails the test)
/// must land on EVERY partition within [`MAX_CREATES_PER_NODE`].
fn assert_creates_cover_every_partition(c: &Cluster, step: &str, keys: &mut Vec<u64>) {
    for via in c.running() {
        let mut landed = [0usize; PARTITIONS as usize];
        let mut n = 0;
        while landed.contains(&0) {
            assert!(
                n < MAX_CREATES_PER_NODE,
                "{step}: creates through node {via} never covered every partition \
                 (landed per partition {landed:?}, leaders {:?})",
                c.leaders(via)
            );
            let key = c
                .try_create(via, "demo")
                .unwrap_or_else(|e| panic!("{step}: create #{n} through node {via} failed: {e}"));
            let p = partition_of(key);
            assert!(p < landed.len(), "{step}: key {key} names partition {p}");
            landed[p] += 1;
            keys.push(key);
            n += 1;
        }
    }
}

/// Every running member serves every instance created so far.
fn assert_visible_everywhere(c: &Cluster, step: &str, keys: &[u64]) {
    for id in c.running() {
        for key in keys {
            let path = format!("/v2/process-instances/{key}");
            let deadline = Instant::now() + Duration::from_secs(30);
            loop {
                let last = request(c.port(id), "GET", &path, None);
                if matches!(last, Some((200, _))) {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "{step}: instance {key} is not readable on node {id} (last answer {last:?})"
                );
                std::thread::sleep(Duration::from_millis(100));
            }
        }
    }
}

#[test]
fn rf3_rest_creates_cover_every_partition_after_failover_and_restart() {
    let mut c = Cluster::new::<NODES>(PARTITIONS, &[]);
    for id in 0..NODES {
        c.start(id);
    }
    let mut keys = Vec::new();

    // 1. boot
    let boot = c.wait_converged("the initial cluster to elect leaders");
    c.deploy(0, "demo", &service_task_bpmn("demo"));
    wait_creates_accepted(&c, "boot", &mut keys);
    assert_creates_cover_every_partition(&c, "boot", &mut keys);

    // 2. failover: stop a member that leads a partition, so at least one
    // partition must elect a new leader on a survivor.
    let victim = usize::try_from(boot[0]).unwrap();
    c.stop(victim);
    let after_failover = c.wait_converged(&format!("failover after stopping node {victim}"));
    assert!(
        after_failover
            .iter()
            .all(|&l| usize::try_from(l).is_ok_and(|l| l != victim)),
        "a stopped node still leads: {after_failover:?}"
    );
    wait_creates_accepted(&c, "failover", &mut keys);
    c.assert_running();
    assert_creates_cover_every_partition(&c, "failover", &mut keys);
    // Reads by key are served on every survivor during the failover, even
    // for partitions whose projecting owner is the stopped member (#4165).
    assert_visible_everywhere(&c, "failover", &keys);

    // 3. restart: the failover incumbents keep leadership, which is the
    // #2690 case (the restarted node statically owns a partition it does not
    // lead). Creates through every member must still cover every partition.
    // The victim statically owns partition `victim` (`p % NODES`, ADR 0072).
    // The failover incumbent of that partition is a healthy survivor, so the
    // returning member cannot depose it; assert that precondition before and
    // after the coverage check so the phase cannot pass with ownership and
    // leadership coinciding again.
    let owned = victim;
    let survivor_leads_owned = |view: &[i64], when: &str| {
        let leader = view[owned];
        assert!(
            usize::try_from(leader).is_ok_and(|l| l != victim),
            "#2690 precondition lost {when}: restarted node {victim} leads its statically \
             owned partition {owned} ({view:?})"
        );
    };
    survivor_leads_owned(&after_failover, "after failover");
    c.start(victim);
    let after_restart = c.wait_converged(&format!("leaders after restarting node {victim}"));
    survivor_leads_owned(&after_restart, "after restart");
    wait_creates_accepted(&c, "restart", &mut keys);
    c.assert_running();
    assert_creates_cover_every_partition(&c, "restart", &mut keys);
    let after_coverage = c.wait_converged("leaders after restart coverage");
    survivor_leads_owned(&after_coverage, "during restart coverage");

    assert_visible_everywhere(&c, "restart", &keys);
}

/// #4616: while a partition's projecting owner is down, both survivors must
/// answer `GET /v2/process-instances/{key}` for an instance that ended
/// meanwhile, from their own replica (kept until projected, #4517) or by
/// asking the other. A key neither holds is a retryable 503, never a 404.
#[test]
fn rf3_completed_instances_are_readable_on_every_survivor_while_the_owner_is_down() {
    const OWNER: usize = 0;
    const COMPLETED: usize = 3;
    let mut c = Cluster::new::<NODES>(PARTITIONS, &[]);
    for id in 0..NODES {
        c.start(id);
    }
    c.wait_converged("the initial cluster to elect leaders");
    c.deploy(0, "demo", &service_task_bpmn("demo"));
    c.stop(OWNER);
    c.wait_converged("failover after stopping the owner");
    wait_creates_accepted(&c, "failover", &mut Vec::new());

    // Complete jobs until enough of them ended an instance of the partition
    // the stopped member owns.
    let via = c.running()[0];
    let mut ended: Vec<u64> = Vec::new();
    wait_for(
        "instances of the lost owner's partition to complete",
        Duration::from_secs(90),
        || {
            let _ = c.try_create(via, "demo");
            let Some((200, body)) = request(
                c.port(via),
                "POST",
                "/v2/jobs/activation",
                Some(
                    r#"{"type":"demo-work","worker":"e2e","maxJobsToActivate":32,"timeout":60000,"requestTimeout":250}"#,
                ),
            ) else {
                return false;
            };
            let json: serde_json::Value = serde_json::from_str(&body).expect("activation JSON");
            for job in json["jobs"].as_array().into_iter().flatten() {
                let path = format!("/v2/jobs/{}/completion", job["jobKey"].as_str().unwrap());
                let done = request(c.port(via), "POST", &path, Some(r#"{"variables":{}}"#));
                let key: u64 = job["processInstanceKey"].as_str().unwrap().parse().unwrap();
                if matches!(done, Some((204, _))) && partition_of(key) == OWNER {
                    ended.push(key);
                }
            }
            ended.len() >= COMPLETED
        },
    );

    for id in c.running() {
        for key in &ended {
            let path = format!("/v2/process-instances/{key}");
            let mut last = None;
            let deadline = Instant::now() + Duration::from_secs(20);
            loop {
                let answer = request(c.port(id), "GET", &path, None);
                // The completion was acknowledged, so the only answer other
                // than COMPLETED a client may see is a retryable 503.
                match &answer {
                    None | Some((503, _)) => {}
                    Some((200, body)) => {
                        let v: serde_json::Value =
                            serde_json::from_str(body).expect("instance JSON");
                        assert_eq!(
                            v["state"], "COMPLETED",
                            "survivor {id} served a stale row for completed instance {key}: {v}"
                        );
                        break;
                    }
                    Some(other) => {
                        panic!("survivor {id} answered {other:?} for completed instance {key}")
                    }
                }
                last = answer.or(last);
                assert!(
                    Instant::now() < deadline,
                    "completed instance {key} is not readable on survivor {id} while its owner \
                     is down (last answer {last:?}, leaders {:?})",
                    c.leaders(id)
                );
                std::thread::sleep(Duration::from_millis(100));
            }
        }
        // A key no survivor holds may exist on the lost owner: retryable,
        // never a 404.
        let absent = nanobpmn_engine_core::compose_key(OWNER as u64, 1 << 40);
        let answer = request(
            c.port(id),
            "GET",
            &format!("/v2/process-instances/{absent}"),
            None,
        );
        assert!(
            matches!(answer, Some((503, _))),
            "survivor {id} answered {answer:?} for a key no survivor holds"
        );
    }
    c.assert_running();
}

/// Reads each instance of `want` once through every running member. Any answer
/// but its acknowledged state, no response or a retryable 503 fails the test.
/// Returns whether every read was answered.
fn read_strictly(c: &Cluster, phase: &str, want: &[(u64, &str)]) -> bool {
    let mut all = true;
    for id in c.running() {
        for (key, state) in want {
            let path = format!("/v2/process-instances/{key}");
            match request(c.port(id), "GET", &path, None) {
                None | Some((503, _)) => all = false,
                Some((200, body)) => {
                    let v: serde_json::Value = serde_json::from_str(&body).expect("instance JSON");
                    assert_eq!(
                        v["state"], *state,
                        "{phase}: node {id} served a stale row for instance {key}: {v}"
                    );
                }
                Some(other) => {
                    panic!("{phase}: node {id} answered {other:?} for instance {key} ({state})")
                }
            }
        }
    }
    all
}

/// #4919: instances suspended while their partition's projecting owner is up
/// are resumed, and half of them then cancelled, while it is down. Once it is back, its read model
/// is behind for a while; neither it nor a gateway forwarding to it may serve
/// one of them as SUSPENDED again.
#[test]
fn rf3_returned_owner_never_serves_an_instance_as_suspended_after_it_was_resumed() {
    const OWNER: usize = 0;
    const EACH: usize = 6;
    let mut c = Cluster::new::<NODES>(PARTITIONS, &[]);
    for id in 0..NODES {
        c.start(id);
    }
    c.wait_converged("the initial cluster to elect leaders");
    c.deploy(0, "demo", &service_task_bpmn("demo"));
    wait_creates_accepted(&c, "boot", &mut Vec::new());
    let mut keys: Vec<u64> = Vec::new();
    wait_for(
        "instances on the owner's partition",
        Duration::from_secs(90),
        || {
            let key = c.try_create(1, "demo").ok();
            keys.extend(key.filter(|&k| partition_of(k) == OWNER));
            keys.len() >= 2 * EACH
        },
    );
    let command = |c: &Cluster, via: usize, key: u64, command: &str| {
        wait_for(
            &format!("{command} of {key} through node {via}"),
            Duration::from_secs(60),
            || {
                let path = format!("/v2/process-instances/{key}/{command}");
                matches!(
                    request(c.port(via), "POST", &path, Some("{}")),
                    Some((204, _))
                )
            },
        );
    };
    for &key in &keys {
        command(&c, 1, key, "suspension");
    }
    wait_for(
        "every member to serve the suspensions",
        Duration::from_secs(60),
        || {
            c.running().into_iter().all(|id| {
                keys.iter().all(|key| {
                    let path = format!("/v2/process-instances/{key}");
                    matches!(request(c.port(id), "GET", &path, None),
                        Some((200, body)) if body.contains("\"SUSPENDED\""))
                })
            })
        },
    );

    c.stop(OWNER);
    c.wait_converged("failover after stopping the owner");
    let want: Vec<(u64, &str)> = keys
        .iter()
        .enumerate()
        .map(|(i, &key)| {
            command(&c, 1, key, "resumption");
            if i % 2 == 0 {
                return (key, "ACTIVE");
            }
            // Only an ACTIVE instance can be cancelled.
            command(&c, 1, key, "cancellation");
            (key, "TERMINATED")
        })
        .collect();
    wait_for(
        "the survivors to serve every change",
        Duration::from_secs(60),
        || read_strictly(&c, "owner down", &want),
    );

    // Read from the moment it is spawned, so its catch-up is observed.
    c.start(OWNER);
    wait_for(
        "every member to serve every change with the owner back",
        Duration::from_secs(120),
        || read_strictly(&c, "owner back", &want),
    );
    c.wait_converged("leaders after restarting the owner");
    for _ in 0..10 {
        read_strictly(&c, "owner caught up", &want);
    }
    c.assert_running();
}
