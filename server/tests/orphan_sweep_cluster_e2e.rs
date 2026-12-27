//! Multi-process cluster e2e for the scoped read-model orphan sweep (#4462,
//! follow-up of #3960 / #3723).
//!
//! The runtime orphan sweep (`reconcile_orphans_once`) retires read-model
//! `Active` rows whose instance the engine no longer holds. It must judge a
//! partition only once that partition's hosted live set is authoritative: a
//! Raft member still waiting for its leader's state (a restarted follower whose
//! snapshot install is pending, `awaiting_leader_state`), a partition whose
//! deferred repair has not run, or an engine a receiver rebuild is tearing
//! down holds a diverged or empty live set, so judging it would report a
//! RUNNING instance as COMPLETED. The boot repair, in turn, must never flip a
//! genuinely completed instance back to ACTIVE.
//!
//! The in-process tests drive those entrypoints directly; this harness drives
//! the real binaries of an RF=3 Raft cluster with the sweep running every
//! 200 ms, once per read-model sink ([`Sink`]):
//!
//! 1. **boot** — parked (never completed) and finished instances on every
//!    partition.
//! 2. **follower restart with a delayed snapshot install** — a member is
//!    stopped while the survivors commit enough to compact their logs past
//!    it (`NANOBPMN_RAFT_SNAPSHOT_LOGS` small, no retained tail), so it can
//!    only catch up by installing a snapshot, chunked through the smallest RPC
//!    cap. A first restart runs with both survivors frozen, so the install
//!    cannot complete: the member sweeps while it is pending and is killed
//!    before the survivors thaw. After more commits it is restarted, killed
//!    once more while the install is free to run (best effort), and restarted.
//! 3. **receiver rebuild** — a partition leader is stopped, a survivor takes
//!    over, and the old leader comes back as a follower whose members are
//!    rebuilt as receivers of the new leader's state.
//!
//! Throughout, every running member is polled over HTTP: a parked instance
//! must never read COMPLETED, and an instance a member once read COMPLETED
//! must never read ACTIVE there again. After each phase every member serves
//! every instance in its true state, and keeps serving it while the sweep
//! runs.
//!
//! With `NANOBPMN_READ_EXPORTER=remote` a member keeps no instance rows (reads
//! by key are the exporter's), so its HTTP observable is the
//! `nanobpm_active_backlog` gauge, which counts the live instances of the
//! partition the member projects (#4500). There, a member's gauge must never
//! fall below the parked instances it already counted, and after each phase it
//! must equal its partition's parked count and stay there while the sweep runs.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration-test target: clippy.toml allow-unwrap-in-tests does not cover \
non-#[test] helper fns in tests/*.rs"
)]

mod common;
#[path = "support/mock_exporter.rs"]
mod mock_exporter;
#[path = "support/ports.rs"]
mod ports;
#[path = "support/raft_cluster.rs"]
mod raft_cluster;
mod server_guard;

use std::collections::HashSet;
use std::time::{Duration, Instant};

use mock_exporter::MockExporter;
use raft_cluster::{Cluster, partition_of, request, service_task_bpmn, wait_for};

const NODES: usize = 3;
const PARTITIONS: u64 = 3;
const PARKED: &str = "parked";
const DONE: &str = "done";
/// How long each phase keeps polling after its topology change settled: many
/// sweeps at the 200 ms cadence below.
const SETTLE_WATCH: Duration = Duration::from_secs(5);

/// The read-model sink the members project to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Sink {
    /// The local SQLite read model: every instance is readable by key.
    Local,
    /// `NANOBPMN_READ_EXPORTER=remote`: only the active-backlog gauge is.
    Remote,
}

/// Member `id`'s `nanobpm_active_backlog`, or `None` while it does not answer.
fn active_backlog(port: u16) -> Option<usize> {
    let (200, body) = request(port, "GET", "/metrics", None)? else {
        return None;
    };
    let value = body
        .lines()
        .find_map(|l| l.strip_prefix("nanobpm_active_backlog "))
        .expect("/metrics exposes nanobpm_active_backlog");
    Some(value.trim().parse().expect("an integer gauge"))
}

/// What one member reports for one instance.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Seen {
    Active,
    Completed,
    /// Unreadable right now (member down or recovering, 404, other state).
    Unknown,
}

fn instance_state(port: u16, key: u64) -> Seen {
    let Some((200, body)) = request(port, "GET", &format!("/v2/process-instances/{key}"), None)
    else {
        return Seen::Unknown;
    };
    let state = serde_json::from_str::<serde_json::Value>(&body)
        .ok()
        .and_then(|v| v["state"].as_str().map(str::to_owned));
    match state.as_deref() {
        Some("ACTIVE") => Seen::Active,
        Some("COMPLETED") => Seen::Completed,
        _ => Seen::Unknown,
    }
}

/// The instances under watch and what each member has reported so far.
struct Watch {
    sink: Sink,
    parked: Vec<u64>,
    done: Vec<u64>,
    /// `(member, key)` pairs a member has reported COMPLETED.
    completed_seen: HashSet<(usize, u64)>,
    /// Per member, the parked instances its gauge is known to count
    /// ([`Sink::Remote`]): nothing completes them, so it may never drop below.
    counted: [usize; NODES],
    polls: usize,
}

impl Watch {
    fn new(sink: Sink) -> Self {
        Self {
            sink,
            parked: Vec::new(),
            done: Vec::new(),
            completed_seen: HashSet::new(),
            counted: [0; NODES],
            polls: 0,
        }
    }

    /// The parked instances of the partition member `id` projects.
    fn parked_on(&self, id: usize) -> usize {
        self.parked
            .iter()
            .filter(|&&k| partition_of(k) == id)
            .count()
    }

    /// Reads member `id`'s gauge, failing when it lost a parked instance it
    /// had counted.
    fn observe_backlog(&self, c: &Cluster, id: usize, step: &str) -> Option<usize> {
        let got = active_backlog(c.port(id))?;
        assert!(
            got >= self.counted[id],
            "{step}: node {id} counts {got} active instances, but {} RUNNING ones it had \
             counted are still parked",
            self.counted[id]
        );
        Some(got)
    }

    /// Waits until every running member's gauge equals its parked instances
    /// plus its share of `open` (created, not yet completed). First waits for
    /// each member to apply its partition's whole log: a member still catching
    /// up can pass through the expected count on its way to it.
    fn wait_backlog(&mut self, c: &Cluster, step: &str, open: &[u64]) {
        wait_for(
            &format!("{step}: every member to apply its partition's log"),
            Duration::from_secs(60),
            || {
                c.running().iter().all(|&id| {
                    let head = c
                        .running()
                        .iter()
                        .filter_map(|&n| Some(c.raft_field(n, "last_log")?[id]))
                        .max();
                    head.is_some() && c.raft_field(id, "applied").map(|applied| applied[id]) == head
                })
            },
        );
        let deadline = Instant::now() + Duration::from_secs(60);
        for id in c.running() {
            let want = self.parked_on(id) + open.iter().filter(|&&k| partition_of(k) == id).count();
            loop {
                let got = self.observe_backlog(c, id, step);
                if got == Some(want) {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "{step}: node {id} never counted its {want} active instances: {got:?}"
                );
                std::thread::sleep(Duration::from_millis(20));
            }
            self.counted[id] = self.parked_on(id);
        }
    }

    /// One pass over every running member and every watched instance,
    /// failing on a running instance reported COMPLETED or a completed one
    /// reported ACTIVE again.
    fn poll(&mut self, c: &Cluster, step: &str) {
        self.polls += 1;
        if self.sink == Sink::Remote {
            for id in c.running() {
                self.observe_backlog(c, id, step);
            }
            return;
        }
        for id in c.running() {
            let port = c.port(id);
            for &key in &self.parked {
                let seen = instance_state(port, key);
                assert_ne!(
                    seen,
                    Seen::Completed,
                    "{step}: node {id} reports RUNNING instance {key} (partition {}) as COMPLETED",
                    partition_of(key)
                );
            }
            for key in self.done.clone() {
                let seen = instance_state(port, key);
                self.observe_done(id, key, seen, step);
            }
        }
    }

    /// Records one member's report of a completed instance, failing when a
    /// member that reported it COMPLETED reports it ACTIVE again. Shared by
    /// every read of a done instance ([`Self::poll`], [`Self::deviations`]).
    fn observe_done(&mut self, id: usize, key: u64, seen: Seen, step: &str) {
        match seen {
            Seen::Completed => {
                self.completed_seen.insert((id, key));
            }
            Seen::Active => assert!(
                !self.completed_seen.contains(&(id, key)),
                "{step}: node {id} reactivated COMPLETED instance {key} (partition {})",
                partition_of(key)
            ),
            Seen::Unknown => {}
        }
    }

    /// Polls for `dur`.
    fn watch_for(&mut self, c: &Cluster, step: &str, dur: Duration) {
        let deadline = Instant::now() + dur;
        while Instant::now() < deadline {
            self.poll(c, step);
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// Every deviation of the running members from the true state, or empty.
    /// Every member serves every parked instance ACTIVE and every done one
    /// COMPLETED; on [`Sink::Remote`], every member's gauge equals the parked
    /// instances of its partition.
    fn deviations(&mut self, c: &Cluster, step: &str) -> Vec<String> {
        let mut out = Vec::new();
        if self.sink == Sink::Remote {
            for id in c.running() {
                let (want, got) = (self.parked_on(id), self.observe_backlog(c, id, step));
                if got != Some(want) {
                    out.push(format!(
                        "node {id} counts {got:?} active instances, want {want}"
                    ));
                }
            }
            return out;
        }
        for id in c.running() {
            let port = c.port(id);
            for k in self.parked.clone() {
                let got = instance_state(port, k);
                assert_ne!(
                    got,
                    Seen::Completed,
                    "{step}: node {id} reports RUNNING instance {k} (partition {}) as COMPLETED",
                    partition_of(k)
                );
                if got != Seen::Active {
                    out.push(format!(
                        "node {id} instance {k} (partition {}): want Active, got {got:?}",
                        partition_of(k)
                    ));
                }
            }
            for k in self.done.clone() {
                let got = instance_state(port, k);
                self.observe_done(id, k, got, step);
                if got != Seen::Completed {
                    out.push(format!(
                        "node {id} instance {k} (partition {}): want Completed, got {got:?}",
                        partition_of(k)
                    ));
                }
            }
        }
        out
    }

    /// Polls until the running members serve the true state
    /// ([`Self::deviations`]).
    fn wait_all_true(&mut self, c: &Cluster, step: &str) {
        if self.sink == Sink::Remote {
            return self.wait_backlog(c, step, &[]);
        }
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            self.poll(c, step);
            let dev = self.deviations(c, step);
            if dev.is_empty() {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "{step}: never reached the true state (leaders {:?}): {dev:?}",
                c.running().first().and_then(|&id| c.leaders(id))
            );
            std::thread::sleep(Duration::from_millis(200));
        }
    }

    /// Reaches the true state, then keeps it for `dur` while the sweep runs.
    fn hold_true(&mut self, c: &Cluster, step: &str, dur: Duration) {
        self.wait_all_true(c, step);
        let deadline = Instant::now() + dur;
        while Instant::now() < deadline {
            self.poll(c, step);
            let dev = self.deviations(c, step);
            assert!(
                dev.is_empty(),
                "{step}: the true state did not hold: {dev:?}"
            );
        }
    }
}

/// Creates `per_node` parked and `per_node` done instances through every
/// running member (each create retried until a leader commits it), then
/// completes every done instance's job. Polls the watch between steps.
fn batch(c: &Cluster, w: &mut Watch, step: &str, per_node: usize) {
    let mut new_done = Vec::new();
    for via in c.running() {
        for _ in 0..per_node {
            for (pid, out) in [(PARKED, &mut w.parked), (DONE, &mut new_done)] {
                let mut got = None;
                wait_for(
                    &format!("{step}: node {via} to commit a {pid} create"),
                    Duration::from_secs(60),
                    || {
                        got = c.try_create(via, pid).ok();
                        got.is_some()
                    },
                );
                out.extend(got);
            }
        }
    }
    w.poll(c, step);
    if w.sink == Sink::Remote {
        // Settle on the creates alone, then on the completions alone: with
        // both in flight the gauge could pass through the expected count.
        w.wait_backlog(c, step, &new_done);
    }
    complete_done_jobs(c, step, new_done.len());
    w.done.extend(new_done);
    w.poll(c, step);
}

/// Activates and completes `n` `done-work` jobs through the running members.
fn complete_done_jobs(c: &Cluster, step: &str, n: usize) {
    let mut completed = 0usize;
    let deadline = Instant::now() + Duration::from_secs(60);
    let running = c.running();
    let mut turn = 0usize;
    while completed < n {
        assert!(
            Instant::now() < deadline,
            "{step}: completed only {completed}/{n} done jobs"
        );
        let via = running[turn % running.len()];
        turn += 1;
        let Some((200, resp)) = request(
            c.port(via),
            "POST",
            "/v2/jobs/activation",
            Some(&format!(
                r#"{{"type":"{DONE}-work","worker":"e2e","maxJobsToActivate":32,"timeout":60000,"requestTimeout":250}}"#
            )),
        ) else {
            std::thread::sleep(Duration::from_millis(100));
            continue;
        };
        let json: serde_json::Value = serde_json::from_str(&resp).expect("activation JSON");
        for job in json["jobs"].as_array().into_iter().flatten() {
            let job_key = job["jobKey"].as_str().expect("jobKey");
            let path = format!("/v2/jobs/{job_key}/completion");
            let mut ok = false;
            wait_for(
                &format!("{step}: completion of job {job_key}"),
                Duration::from_secs(60),
                || {
                    let r = request(c.port(via), "POST", &path, Some(r#"{"variables":{}}"#));
                    // 404: a retried completion whose first attempt landed.
                    ok = matches!(r, Some((204 | 404, _)));
                    ok
                },
            );
            completed += 1;
        }
    }
}

/// The member that leads the most partitions in `view`.
fn busiest_leader(view: &[i64]) -> usize {
    (0..NODES)
        .max_by_key(|&id| view.iter().filter(|&&l| l == id as i64).count())
        .unwrap()
}

/// Restarts the stopped `follower` while its snapshot install is certain to be
/// pending, polls it through many sweeps, and kills it before the install can
/// run. The survivors first compact past the follower's log, so only a
/// snapshot can bring it up to date, and are then frozen, so none can reach
/// it. Only the follower's own partition is read, the one its read model
/// projects (a read of another partition would wait for a frozen owner).
///
/// The missed instances include finished ones: their owner, the only member
/// that projects them, is down, and thawing can move leadership to either
/// survivor. Whichever leads must still hold them for the owner's snapshot
/// (https://github.com/nanobpm/nano-bpm/issues/4517), which the caller's
/// true-state check verifies once the follower is back.
#[cfg(unix)]
fn stop_while_install_is_held(c: &mut Cluster, w: &mut Watch, follower: usize) {
    let step = "snapshot install held";
    let survivors = c.running();
    let own = |keys: &[u64]| -> Vec<u64> {
        keys.iter()
            .copied()
            .filter(|&k| partition_of(k) == follower)
            .collect()
    };
    let (parked, done) = (own(&w.parked), own(&w.done));

    // The follower holds nothing past what the survivors had committed when
    // it stopped, so compacting past that leaves it a snapshot only.
    let column = |c: &Cluster, id: usize, name: &str| {
        c.raft_field(id, name)
            .map_or(-1, |per_partition| per_partition[follower])
    };
    let stopped_at = survivors
        .iter()
        .map(|&id| column(c, id, "last_log"))
        .max()
        .unwrap();
    assert!(stopped_at >= 0, "{step}: no survivor reports its log");
    let already_done = w.done.len();
    batch(c, w, step, 3);
    let mut missed = own(&w.done[already_done..]);
    assert!(
        !missed.is_empty(),
        "{step}: nothing was completed on partition {follower}"
    );
    wait_for(
        &format!("{step}: the survivors to compact past node {follower}"),
        Duration::from_secs(60),
        || {
            let created: Vec<u64> = survivors
                .iter()
                .filter_map(|&via| c.try_create(via, PARKED).ok())
                .collect();
            missed.extend(own(&created));
            w.parked.extend(created);
            survivors
                .iter()
                .all(|&id| column(c, id, "purged") > stopped_at)
        },
    );
    assert!(
        !missed.is_empty(),
        "{step}: nothing was created on partition {follower}"
    );

    for &id in &survivors {
        c.pause(id);
    }
    c.start(follower);
    let port = c.port(follower);
    wait_for(
        &format!("{step}: node {follower} to serve"),
        Duration::from_secs(60),
        || column(c, follower, "last_log") >= 0,
    );
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut polls = 0;
    while polls == 0 || Instant::now() < deadline {
        if w.sink == Sink::Remote {
            // Settled before the stop, and everything since is in the held
            // snapshot: exactly the instances it already counted.
            assert_eq!(
                active_backlog(port),
                Some(w.counted[follower]),
                "{step}: node {follower}'s active backlog"
            );
        }
        for &key in &parked {
            assert_ne!(
                instance_state(port, key),
                Seen::Completed,
                "{step}: node {follower} reports RUNNING instance {key} as COMPLETED"
            );
        }
        for &key in &done {
            assert_ne!(
                instance_state(port, key),
                Seen::Active,
                "{step}: node {follower} reactivated COMPLETED instance {key}"
            );
        }
        for &key in &missed {
            assert_eq!(
                instance_state(port, key),
                Seen::Unknown,
                "{step}: node {follower} knows instance {key}, so its install was not pending"
            );
        }
        polls += 1;
        std::thread::sleep(Duration::from_millis(50));
    }
    let snapshot = column(c, follower, "snapshot");
    assert!(
        snapshot <= stopped_at,
        "{step}: node {follower} installed a snapshot at {snapshot}, past {stopped_at}"
    );
    c.assert_running();
    c.stop(follower);
    for id in survivors {
        c.resume(id);
    }
}

#[test]
fn orphan_sweep_never_flips_instances_across_restart_snapshot_install_and_rebuild() {
    sweep_across_restart_snapshot_install_and_rebuild(Sink::Local);
}

/// A stopped member's ports must still be free when it restarts: inside the
/// ephemeral range, a peer's outgoing connection can take one meanwhile, and
/// the member then refuses to boot.
#[test]
fn node_ports_are_never_ephemeral() {
    for port in ports::reserve_node_ports::<8>() {
        let internal = ports::internal_port(port);
        let low = ports::ephemeral_low();
        assert!(
            port < low && internal < low,
            "{port} / {internal} can be taken by an outgoing connection (ephemeral from {low})"
        );
    }
}

/// #4500: the same phases with the read model exported to a remote sink.
#[test]
fn remote_sink_backlog_stays_exact_across_restart_snapshot_install_and_rebuild() {
    sweep_across_restart_snapshot_install_and_rebuild(Sink::Remote);
}

fn sweep_across_restart_snapshot_install_and_rebuild(sink: Sink) {
    let exporter = (sink == Sink::Remote).then(MockExporter::start);
    let mut env = vec![
        // Many sweeps per phase.
        ("NANOBPMN_ORPHAN_SWEEP_INTERVAL_MS", "200".to_string()),
        // Compact the log after every few entries and retain no tail, so a
        // member that missed writes can only catch up by a snapshot install...
        ("NANOBPMN_RAFT_SNAPSHOT_LOGS", "8".to_string()),
        ("NANOBPMN_RAFT_SNAPSHOT_JITTER_PCT", "0".to_string()),
        ("NANOBPMN_RAFT_KEEP_LOGS", "0".to_string()),
        ("NANOBPMN_RAFT_LAGGING_RETAIN", "0".to_string()),
        // ...chunked through the smallest RPC cap (64 KiB), delaying it.
        ("NANOBPMN_RAFT_MAX_RPC_BYTES", "65536".to_string()),
    ];
    if let Some(exporter) = &exporter {
        env.extend([
            ("NANOBPMN_READ_EXPORTER", "remote".to_string()),
            ("NANOBPMN_EXPORTER_ENDPOINT", exporter.endpoint()),
            (
                "NANOBPMN_EXPORTER_SECRET",
                "e2e-exporter-secret".to_string(),
            ),
        ]);
    }
    let mut c = Cluster::new::<NODES>(PARTITIONS, &env);
    for id in 0..NODES {
        c.start(id);
    }
    let mut w = Watch::new(sink);

    // 1. boot
    c.wait_converged("the initial cluster to elect leaders");
    c.deploy(0, PARKED, &service_task_bpmn(PARKED));
    c.deploy(0, DONE, &service_task_bpmn(DONE));
    batch(&c, &mut w, "boot", 3);
    let partitions: HashSet<usize> = w.parked.iter().map(|&k| partition_of(k)).collect();
    assert_eq!(
        partitions.len(),
        PARTITIONS as usize,
        "boot: parked instances must span every partition"
    );
    w.hold_true(&c, "boot", SETTLE_WATCH);

    // 2. follower restart with a delayed snapshot install, stopped again
    // inside its recovery window.
    let view = c.wait_converged("leaders before the follower restart");
    let follower = (0..NODES)
        .min_by_key(|&id| view.iter().filter(|&&l| l == id as i64).count())
        .unwrap();
    c.stop(follower);
    c.wait_converged(&format!("leaders with node {follower} down"));
    #[cfg(unix)]
    {
        stop_while_install_is_held(&mut c, &mut w, follower);
        c.wait_converged("leaders after the survivors thaw");
    }
    // Enough commits that every partition compacts past the stopped member.
    for round in 0..3 {
        batch(
            &c,
            &mut w,
            &format!("follower {follower} down, round {round}"),
            2,
        );
    }
    // No true-state barrier while a member is down: a finished instance of a
    // partition whose projecting owner is stopped is not readable by key on
    // the survivors (only the never-flip invariants are checked here).
    c.start(follower);
    w.watch_for(&c, "follower restart", Duration::from_millis(1500));
    // Stop it again inside its recovery window (snapshot install / first
    // sweeps). Best effort: nothing holds this install open (the held case is
    // above), so on a fast host it may already have finished; the never-flip
    // invariants are checked either way.
    c.stop(follower);
    c.start(follower);
    c.wait_converged(&format!("leaders after restarting node {follower}"));
    c.assert_running();
    batch(&c, &mut w, "follower restart", 1);
    w.hold_true(&c, "follower restart", SETTLE_WATCH);

    // 3. receiver rebuild: the busiest leader steps out and returns as a
    // follower of the survivors' new leaders.
    let view = c.wait_converged("leaders before the leader restart");
    let leader = busiest_leader(&view);
    c.stop(leader);
    let after = c.wait_converged(&format!("failover after stopping node {leader}"));
    assert!(
        after.iter().all(|&l| l != leader as i64),
        "a stopped node still leads: {after:?}"
    );
    batch(&c, &mut w, &format!("leader {leader} down"), 2);
    c.start(leader);
    w.watch_for(&c, "leader restart", Duration::from_millis(1500));
    c.wait_converged(&format!("leaders after restarting node {leader}"));
    c.assert_running();
    batch(&c, &mut w, "leader restart", 1);
    w.hold_true(&c, "leader restart", SETTLE_WATCH);
    c.assert_running();

    assert!(w.polls > 0);
    if let Some(exporter) = exporter {
        assert!(
            exporter.ingested() > 0,
            "the members never exported to the remote sink"
        );
    }
}
