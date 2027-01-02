//! The ADR-0020 Tier-1 guard on a real server whose disk turns slow (#5282).
//!
//! The guard sheds creates when the Raft-log fsync is slow AND takes at least
//! `NANOBPMN_TIER1_MIN_BUSY` of the time. Both directions, over HTTP, with the
//! default settings:
//!
//! 1. **slow but hardly used** — a create now and then on a disk with slow
//!    fsyncs, with instances that wait for a job: no create is refused.
//! 2. **slow and overloaded** — clients that create without a pause on the same
//!    disk keep it busy: a part of the creates is refused.
//! 3. **the overload ends** — the guard lets go although the disk is as slow as
//!    before.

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

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use nano_server_raft::raft_logstore::FSYNC_FLOOR_FILE_ENV;
use raft_cluster::{Cluster, request, service_task_bpmn, wait_for};

/// Far above twice the healthy fsync of any runner (the guard's knee).
const SLOW_FSYNC_MS: &str = "60";
const CLIENTS: usize = 8;

fn is_tier1_shed(error: &str) -> bool {
    error.contains("ADR-0020 Tier-1")
}

/// The value of an unlabelled metric.
fn metric(c: &Cluster, name: &str) -> f64 {
    let (_, body) = request(c.port(0), "GET", "/metrics", None).expect("the metrics");
    body.lines()
        .find_map(|l| l.strip_prefix(name)?.strip_prefix(' ')?.parse().ok())
        .unwrap_or_else(|| panic!("no metric {name}"))
}

#[test]
fn tier1_sheds_an_overloaded_slow_disk_but_not_an_idle_one() {
    let dir = tempfile::tempdir().unwrap();
    let floor = dir.path().join("fsync-floor-ms");
    let floor_env = floor.to_str().unwrap().to_string();
    let env = [
        ("NANOBPMN_TIER1", "1".to_string()),
        (FSYNC_FLOOR_FILE_ENV, floor_env),
    ];
    let mut c = Cluster::new::<1>(1, &env);
    c.start(0);
    c.wait_converged("the server to lead its partition");
    c.deploy(0, "demo", &service_task_bpmn("demo"));

    // A healthy baseline, and instances that wait for a job nobody takes.
    wait_for("the first create", Duration::from_secs(60), || {
        c.try_create(0, "demo").is_ok()
    });
    for _ in 0..40 {
        c.try_create(0, "demo").expect("a create on a healthy disk");
        std::thread::sleep(Duration::from_millis(50));
    }

    std::fs::write(&floor, SLOW_FSYNC_MS).unwrap();
    let fsyncs = |c: &Cluster| {
        (
            metric(c, "nanobpm_raft_fsync_seconds_sum"),
            metric(c, "nanobpm_raft_fsync_seconds_count"),
        )
    };
    let (sum, count) = fsyncs(&c);
    let idle = Instant::now();
    for n in 0..12 {
        c.try_create(0, "demo")
            .unwrap_or_else(|e| panic!("create {n} on a slow, idle disk: {e}"));
        std::thread::sleep(Duration::from_secs(1));
    }
    let (sum_after, count_after) = fsyncs(&c);
    let mean = (sum_after - sum) / (count_after - count);
    let busy = (sum_after - sum) / idle.elapsed().as_secs_f64();
    assert!(mean >= 0.06, "the disk is slow: {mean} s per fsync");
    assert!(busy < 0.5, "the disk is hardly used: {busy}");

    let stop = AtomicBool::new(false);
    let (created, shed) = (AtomicUsize::new(0), AtomicUsize::new(0));
    std::thread::scope(|s| {
        for _ in 0..CLIENTS {
            s.spawn(|| {
                while !stop.load(Ordering::Relaxed) {
                    match c.try_create(0, "demo") {
                        Ok(_) => created.fetch_add(1, Ordering::Relaxed),
                        Err(e) if is_tier1_shed(&e) => shed.fetch_add(1, Ordering::Relaxed),
                        Err(_) => 0,
                    };
                }
            });
        }
        let deadline = Instant::now() + Duration::from_secs(60);
        while shed.load(Ordering::Relaxed) < 20 && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(100));
        }
        stop.store(true, Ordering::Relaxed);
    });
    let (created, shed) = (created.into_inner(), shed.into_inner());
    eprintln!("idle: disk busy {busy:.2}; overload: {created} created, {shed} refused");
    assert!(
        shed >= 20,
        "the overload is not shed: {created} created, {shed} refused"
    );
    assert!(created > 0, "the guard refuses a part, not everything");

    wait_for("the guard to let go", Duration::from_secs(60), || {
        metric(&c, "nanobpm_tier1_pressure") == 0.0
    });
    c.try_create(0, "demo")
        .expect("a create after the overload, on the slow disk");
}
