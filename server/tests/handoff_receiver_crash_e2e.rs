//! Real-process crash test for the leader-durable hand-off receiver (#4405,
//! follow-up of #4371, part of #4303).
//!
//! #4371 pins the durable hand-off receiver in-process: the Raft core is shut
//! down and rebuilt from the on-disk log. This harness drives the same property
//! on real server processes with durable data directories and an OS kill:
//!
//! 1. **boot** — three members (RF=3, leader-durable replication,
//!    `NANOBPMN_RECLAIM_HANDOFF=1`); the static
//!    owner of partition [`P`] leads it and acknowledges creates on it.
//! 2. **failover** — the owner is SIGKILLed; a survivor becomes the
//!    incumbent of [`P`] and acknowledges more creates on it.
//! 3. **hand-off** — the owner restarts, asks the incumbent for a hand-off and
//!    receives the vote (it leads [`P`] on every member's view). It
//!    acknowledges more creates as the sole voter.
//! 4. **crash** — the receiver is SIGKILLed right after and restarted on the
//!    same data directory. It must resume the SAME lineage (its term never goes
//!    back, its log keeps every entry it had) with every acknowledged instance,
//!    and exactly one member may lead [`P`].

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration-test target: clippy.toml allow-unwrap-in-tests does not cover \
non-#[test] helper fns in tests/*.rs"
)]

mod common;
#[path = "support/leader_durable_cluster.rs"]
mod leader_durable_cluster;
#[path = "support/ports.rs"]
mod ports;
mod server_guard;

use std::time::{Duration, Instant};

use leader_durable_cluster::*;

/// Leaderless supervisor passes (~500 ms each) before leader-durable
/// auto-recovery may promote a survivor: ~60 s. The crash/restart phase must
/// finish inside it ([`RESUME_BUDGET`]), so a promotion there is a defect,
/// not a legitimate failover; the initial failover waits it out.
const GRACE_TICKS: u32 = 120;
const RESUME_BUDGET: Duration = Duration::from_secs(40);

/// Each `(node, view)` seen leading, and the nodes whose view could not be read.
type LeaderObservations = (Vec<(usize, RaftView)>, Vec<usize>);

/// Records every member other than [`OWNER`] seen in the `Leader` state of
/// [`P`] while it runs, so no transient leader slips between two checks.
/// The watched survivors stay up throughout, so an unreadable view is a
/// monitoring gap (a leader could hide in it) and is recorded too.
struct LeaderWatch {
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
    handle: std::thread::JoinHandle<LeaderObservations>,
}

impl LeaderWatch {
    fn start(ports: Vec<(usize, u16)>) -> Self {
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = stop.clone();
        let handle = std::thread::spawn(move || {
            let mut seen = Vec::new();
            let mut unreadable = Vec::new();
            while !flag.load(std::sync::atomic::Ordering::SeqCst) {
                for &(id, port) in &ports {
                    match raft_view(port) {
                        Some(v) if v.leading => seen.push((id, v)),
                        Some(_) => {}
                        None => unreadable.push(id),
                    }
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            (seen, unreadable)
        });
        Self { stop, handle }
    }

    fn finish(self) -> LeaderObservations {
        self.stop.store(true, std::sync::atomic::Ordering::SeqCst);
        self.handle.join().unwrap()
    }
}

#[test]
fn a_killed_handoff_receiver_resumes_the_same_lineage_with_every_acknowledged_entry() {
    let mut c = Cluster::new(GRACE_TICKS, &[("NANOBPMN_RECLAIM_HANDOFF", "1")]);
    for id in 0..NODES {
        c.start(id);
    }
    let mut keys = Vec::new();

    // 1. boot: the static owner leads P.
    wait_leads(&c, OWNER, "the owner to lead its partition at boot");
    deploy_demo(&c, 0);
    ack_creates_on_p(&c, OWNER, "boot", &mut keys);

    // Leader-durable ships to learners asynchronously (ADR 0003): let them
    // catch up so the failover keeps the boot writes.
    wait_caught_up(&c, OWNER, "boot");

    // 2. failover: the owner dies; the other member becomes the incumbent.
    c.kill(OWNER);
    let incumbent = wait_failover(&c);
    ack_creates_on_p(&c, incumbent, "failover", &mut keys);

    // 3. hand-off: the owner returns and receives the vote.
    c.start(OWNER);
    let handed = wait_leads(&c, OWNER, "the hand-off to move the vote to the owner");
    c.assert_running();
    ack_creates_on_p(&c, OWNER, "hand-off", &mut keys);
    let before_crash = raft_view(c.port(OWNER)).expect("receiver view before the crash");
    assert!(
        before_crash.leading,
        "the receiver holds the vote: {before_crash:?}"
    );
    assert!(before_crash.term >= handed.term);

    // 4. crash: SIGKILL the receiver as soon as it holds the vote and has
    // acknowledged writes, then restart it on the same data directory.
    // The old incumbent gave its vote away: it must not resume the lineage
    // (or form its own) while the receiver is down, rebooting or converging.
    // Watch from before the kill until cluster-wide convergence.
    let watch = LeaderWatch::start(
        (0..NODES)
            .filter(|&id| id != OWNER)
            .map(|id| (id, c.port(id)))
            .collect(),
    );
    let crashed_at = Instant::now();
    c.kill(OWNER);
    c.start(OWNER);
    let resumed = wait_leads(&c, OWNER, "every member to see the resumed receiver");
    let (other_led, unreadable) = watch.finish();
    assert_eq!(
        unreadable,
        Vec::<usize>::new(),
        "a survivor's raft view was unreadable while watching for a competing leader"
    );
    assert!(
        crashed_at.elapsed() < RESUME_BUDGET,
        "the receiver took {:?} to resume, past the {RESUME_BUDGET:?} budget kept below \
         the auto-recovery grace",
        crashed_at.elapsed()
    );
    assert_eq!(
        other_led,
        Vec::new(),
        "a member other than the receiver led partition {P} after the hand-off"
    );
    c.assert_running();
    assert!(
        resumed.term >= before_crash.term,
        "the receiver went back a term (a different lineage): {before_crash:?} -> {resumed:?}"
    );
    assert!(
        resumed.last_log >= before_crash.last_log,
        "the receiver lost log entries it acknowledged: {before_crash:?} -> {resumed:?}"
    );
    assert_single_leader(&c, "after the receiver restart");
    assert_visible_everywhere(&c, "after the receiver restart", &keys);

    // The resumed lineage still commits, and still has one leader.
    ack_creates_on_p(&c, OWNER, "after restart", &mut keys);
    assert_single_leader(&c, "after post-restart writes");
    assert_visible_everywhere(&c, "after post-restart writes", &keys);
}
