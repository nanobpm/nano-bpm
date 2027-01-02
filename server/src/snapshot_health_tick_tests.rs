use std::time::{Duration, Instant};

use super::*;

fn thresholds() -> snapshot_health::HealthThresholds {
    snapshot_health::HealthThresholds {
        degraded_after_failures: 2,
        uncompacted_bytes_max: 10_000,
        disk_free_min_percent: 10.0,
    }
}

fn scratch(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "nano-1385-{tag}-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

// #1385: a streak of fail-closed ticks (the #1383 mode) degrades /health
// with 503 naming the blocker; the next successful tick returns it to 200.
#[test]
fn failing_ticks_degrade_health_to_503_and_success_recovers() {
    let h = snapshot_health::SnapshotHealth::new();
    let t = thresholds();
    let base = Instant::now();
    h.start(base);
    for i in 1..=3u64 {
        apply_snapshot_health_tick(
            &h,
            base + Duration::from_secs(i * 60),
            Some(1),
            (4, 500),
            Some((50, 100)),
            Err((SNAPSHOT_CAPTURE_ABORTED.to_string(), vec![7])),
            &t,
        );
    }
    let r = h.report(base + Duration::from_secs(180), &t);
    assert!(r.is_degraded(), "{r:?}");
    assert_eq!(r.blocking_keys, vec![7]);
    assert_eq!(r.quarantined_orphans, 1);
    assert_eq!(r.last_success_age_seconds, Some(180));
    assert_eq!(
        health_response(&r).status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(h.failure_logs_suppressed(), 2, "one log line per streak");

    apply_snapshot_health_tick(
        &h,
        base + Duration::from_secs(240),
        Some(1),
        (1, 100),
        Some((50, 100)),
        Ok(()),
        &t,
    );
    let r = h.report(base + Duration::from_secs(240), &t);
    assert_eq!(r.status, "healthy");
    assert_eq!(health_response(&r).status(), StatusCode::OK);
}

// #1385 disk guard across a crash/restart: the uncompacted footprint is
// read from DISK, so a node restarted over a journal that stopped
// compacting reports (and degrades on) the backlog immediately rather than
// starting from a falsely clean in-memory zero. Drives the real async tick
// against a real segmented journal behind an engine actor.
#[tokio::test]
async fn restarted_node_reports_pre_crash_uncompacted_backlog() {
    let dir = scratch("restart");
    {
        let (mut journal, _recovery) =
            journal::Journal::open_segmented(&dir).expect("open segmented");
        journal
            .apply_command(Command::DeployProcess(
                nanobpmn_engine_core::ProcessBuilder::new("p")
                    .start_event("s")
                    .end_event("e")
                    .connect("s", "e")
                    .build()
                    .unwrap(),
            ))
            .unwrap()
            .1
            .wait()
            .await;
        for _ in 0..50 {
            journal
                .apply_command(Command::create_instance("p"))
                .unwrap()
                .1
                .wait()
                .await;
        }
    } // crash: no snapshot was ever taken, nothing was compacted.

    let (journal, recovery) = journal::Journal::open_segmented(&dir).expect("reopen segmented");
    let shared = Arc::clone(&recovery.shared);
    let handle = DeepthiHandle::spawn(journal, 0, None);
    let h = snapshot_health::SnapshotHealth::new();
    h.start(Instant::now());
    record_snapshot_health_tick(
        &h,
        std::slice::from_ref(&handle),
        &shared,
        None,
        Err(SNAPSHOT_CAPTURE_ABORTED.to_string()),
    )
    .await;
    let tiny_budget = snapshot_health::HealthThresholds {
        uncompacted_bytes_max: 1,
        // This tick samples the REAL host volume, so a disk floor would
        // make the exact-causes assertion below depend on the machine's
        // free space (`disk_low` on a >90%-full dev disk). The disk guard
        // has its own synthetic-input tests; isolate this one from it.
        disk_free_min_percent: 0.0,
        ..thresholds()
    };
    let r = h.report(Instant::now(), &tiny_budget);
    assert!(
        r.uncompacted_bytes > 1,
        "pre-crash journal bytes seen: {r:?}"
    );
    assert!(r.uncompacted_segments >= 1);
    assert_eq!(r.consecutive_failures, 1);
    assert!(
        r.blocking_keys.is_empty(),
        "no payload blocker in this journal"
    );
    assert_eq!(r.causes, vec!["journal_uncompacted_bytes"]);
    drop(handle);
    let _ = std::fs::remove_dir_all(&dir);
}

/// #1385: the storage sampler surfaces a journal backlog WITHOUT any
/// snapshot tick (snapshots disabled / before the first tick) and records
/// no snapshot outcome.
#[test]
fn storage_sampler_surfaces_backlog_without_a_snapshot_tick() {
    let dir = std::env::temp_dir().join(format!(
        "nano-sampler-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let (mut journal, recovery) = journal::Journal::open_segmented(&dir).expect("open segmented");
    // Await the commit so the deploy is fsynced to the segment BEFORE the
    // sampler reads its on-disk length below — otherwise the sampler races
    // the background writer and can observe a zero-length active segment
    // (#1466).
    let (_, commit) = journal
        .apply_command(Command::DeployProcess(
            nanobpmn_engine_core::ProcessBuilder::new("p")
                .start_event("s")
                .end_event("e")
                .connect("s", "e")
                .build()
                .unwrap(),
        ))
        .unwrap();
    commit.blocking_wait();
    let h = snapshot_health::SnapshotHealth::new();
    let tiny_budget = snapshot_health::HealthThresholds {
        uncompacted_bytes_max: 1,
        ..thresholds()
    };
    sample_storage_usage(&h, &recovery.shared, Some(2), &tiny_budget);
    // The sampler itself logs the entry transition (edge-triggered), so a
    // breach is logged even with snapshots disabled: nothing is left
    // pending for a later snapshot tick to log.
    let (entered, _) = h.alert_transitions(&tiny_budget);
    assert!(entered.is_empty(), "sampler consumed the entry transition");
    let r = h.report(Instant::now(), &tiny_budget);
    assert!(r.uncompacted_bytes > 1, "backlog seen: {r:?}");
    assert_eq!(r.consecutive_failures, 0, "no snapshot outcome recorded");
    // Quarantine count is refreshed by the sampler, not only by snapshot
    // ticks, so it is correct with snapshots disabled.
    assert_eq!(
        r.quarantined_orphans, 2,
        "sampler refreshed quarantine count"
    );
    assert!(r.causes.contains(&"journal_uncompacted_bytes"), "{r:?}");
    drop(journal);
    let _ = std::fs::remove_dir_all(&dir);
}

/// #1385: a busy engine actor (a long snapshot fold / rotation wait holds
/// its quarantine query pending) must NOT stall the disk/backlog refresh —
/// the sampler applies those measurements before awaiting the actor, so
/// `/health` and the disk guards never sit stale behind it. The test polls
/// the REAL [`storage_usage_sampler_tick`] while the actor is held, so an
/// ordering regression that moved the disk/backlog refresh behind the actor
/// query would wedge the tick (and fail the test) rather than merely
/// delaying it invisibly.
#[tokio::test]
async fn storage_sampler_refreshes_usage_while_an_actor_query_is_pending() {
    let dir = scratch("sampler-pending-actor");
    let (mut journal, recovery) = journal::Journal::open_segmented(&dir).expect("open segmented");
    // Await the commit so the deploy is fsynced to the segment BEFORE the
    // sampler reads its on-disk length below — otherwise the sampler races
    // the background writer and can observe a zero-length active segment
    // (#1466). Async test, so use the async `wait` (not `blocking_wait`).
    let (_, commit) = journal
        .apply_command(Command::DeployProcess(
            nanobpmn_engine_core::ProcessBuilder::new("p")
                .start_event("s")
                .end_event("e")
                .connect("s", "e")
                .build()
                .unwrap(),
        ))
        .unwrap();
    commit.wait().await;
    let handle = DeepthiHandle::spawn(journal, 0, None);

    // Occupy the single writer with a job that parks until released: the
    // tick's quarantine query then queues behind it and cannot return
    // until the barrier opens.
    let hold = Arc::new(std::sync::Barrier::new(2));
    // `spawn_job` enqueues without awaiting: awaiting `with` here would
    // deadlock, since the barrier's other party is the release below.
    handle.spawn_job({
        let hold = Arc::clone(&hold);
        move |_journal| {
            hold.wait();
        }
    });
    tokio::task::yield_now().await;

    // Poll the ACTUAL tick: its disk/backlog half does not touch the
    // actor, so the tick future reaches its quarantine-query await even
    // with the actor held — and that is where it must park. Polling the
    // real tick (rather than calling the disk sampler and the query
    // separately) is what pins their ORDER: a regression that awaited the
    // actor first would never reach `Pending` here.
    let h = snapshot_health::SnapshotHealth::new();
    let tiny_budget = snapshot_health::HealthThresholds {
        uncompacted_bytes_max: 1,
        ..thresholds()
    };
    // Sentinel: the tick must overwrite it with the real (zero) count once
    // the actor is released — `== 0` then proves the tick's query ran.
    h.set_quarantined_orphans(QUARANTINE_SENTINEL);
    let mut tick = std::pin::pin!(storage_usage_sampler_tick(
        &h,
        &recovery.shared,
        std::slice::from_ref(&handle),
        &tiny_budget,
    ));
    assert!(
        futures_util::poll!(&mut tick).is_pending(),
        "tick parks on the held actor's quarantine query"
    );

    // The backlog landed BEFORE the tick parked: capture it while the
    // actor is still held, so a stale-behind-the-actor gauge cannot hide.
    let r = h.report(Instant::now(), &tiny_budget);
    assert!(
        r.uncompacted_bytes > 1,
        "backlog refreshed despite the pending actor query: {r:?}"
    );
    assert!(r.causes.contains(&"journal_uncompacted_bytes"), "{r:?}");
    assert_eq!(
        r.quarantined_orphans, QUARANTINE_SENTINEL,
        "quarantine gauge untouched while the actor is held: {r:?}"
    );

    // Release the actor: the tick's pending query now completes and the
    // tick applies the quarantine count before returning.
    hold.wait();
    tick.await;
    assert_eq!(
        h.report(Instant::now(), &tiny_budget).quarantined_orphans,
        0,
        "the tick's actor query landed before it returned"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// Non-zero gauge value no test journal can produce; the sampler tests
/// pre-seed it so asserting `quarantined_orphans == 0` proves a tick
/// actually wrote the gauge.
const QUARANTINE_SENTINEL: u64 = 42;

/// #1458/#1466: the sampler LOOP itself is driven by an injected tick
/// source, never by a wall clock the test cannot control. A bounded stream
/// of N ticks runs exactly N samples and then lets the loop return, so the
/// test observes completion by AWAITING THE LOOP — no sleep, no timeout,
/// no scheduler assumption. Before this refactor the loop was hard-wired
/// to `tokio::time::interval` inside a fire-and-forget `tokio::spawn`, so
/// no test could drive or await it at all.
#[tokio::test]
async fn storage_sampler_loop_runs_one_sample_per_injected_tick_then_returns() {
    let dir = scratch("sampler-loop-ticks");
    let (mut journal, recovery) = journal::Journal::open_segmented(&dir).expect("open segmented");
    // Await the commit so the deploy is fsynced to the segment BEFORE any
    // sampler tick reads its on-disk length below — otherwise the sampler
    // races the background writer and can observe a zero-length active
    // segment (#1466). Async test, so use the async `wait`.
    let (_, commit) = journal
        .apply_command(Command::DeployProcess(
            nanobpmn_engine_core::ProcessBuilder::new("p")
                .start_event("s")
                .end_event("e")
                .connect("s", "e")
                .build()
                .unwrap(),
        ))
        .unwrap();
    commit.wait().await;
    let handle = DeepthiHandle::spawn(journal, 0, None);

    let h = snapshot_health::SnapshotHealth::new();
    let tiny_budget = snapshot_health::HealthThresholds {
        uncompacted_bytes_max: 1,
        ..thresholds()
    };
    // The gauges start unset: nothing has sampled yet, and NOTHING will
    // sample until the injected stream yields a tick.
    // Pre-seed the quarantine gauge with a sentinel the journal cannot
    // produce, so the post-loop `== 0` proves the tick's actor query
    // actually ran and overwrote it (not merely the default value).
    h.set_quarantined_orphans(QUARANTINE_SENTINEL);
    let before = h.report(Instant::now(), &tiny_budget);
    assert_eq!(before.uncompacted_bytes, 0, "no sample before a tick");
    assert_eq!(before.uncompacted_segments, 0, "no sample before a tick");

    // Three ticks, then the stream ends: the loop must run exactly three
    // samples and return. Awaiting the loop's return is the deterministic
    // completion signal — every tick's effects (including the actor
    // quarantine query) have landed by then.
    // Count threshold reads: the loop reads them exactly once per sample,
    // so the count proves one sample per tick (the gauges alone would be
    // overwritten identically by extra or missing samples).
    let samples = std::sync::atomic::AtomicUsize::new(0);
    storage_usage_sampler_loop(
        Arc::clone(&recovery.shared),
        std::slice::from_ref(&handle).to_vec(),
        &h,
        || {
            samples.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            tiny_budget.clone()
        },
        futures_util::stream::iter([(), (), ()]),
    )
    .await;
    assert_eq!(
        samples.load(std::sync::atomic::Ordering::SeqCst),
        3,
        "exactly one sample per injected tick"
    );

    let r = h.report(Instant::now(), &tiny_budget);
    assert!(r.uncompacted_bytes > 1, "tick sampled the backlog: {r:?}");
    assert!(r.uncompacted_segments >= 1, "{r:?}");
    assert_eq!(
        r.quarantined_orphans, 0,
        "the tick's actor query landed before the loop returned"
    );
    assert!(r.causes.contains(&"journal_uncompacted_bytes"), "{r:?}");
    drop(handle);
    let _ = std::fs::remove_dir_all(&dir);
}

/// #1458/#1466: with the tick source an `mpsc` channel the test holds, the
/// sampler advances ONLY when the test sends a tick — a second sample
/// cannot sneak in between sends regardless of scheduler load. This is the
/// defect-class guard for "sampler tests depending on wall-clock/tick
/// timing": any future sampler behaviour is testable by sending ticks and
/// awaiting the loop, never by sleeping.
#[tokio::test]
async fn storage_sampler_loop_does_not_advance_without_an_injected_tick() {
    let dir = scratch("sampler-loop-gated");
    let (mut journal, recovery) = journal::Journal::open_segmented(&dir).expect("open segmented");
    let (_, commit) = journal
        .apply_command(Command::DeployProcess(
            nanobpmn_engine_core::ProcessBuilder::new("p")
                .start_event("s")
                .end_event("e")
                .connect("s", "e")
                .build()
                .unwrap(),
        ))
        .unwrap();
    commit.wait().await;
    let handle = DeepthiHandle::spawn(journal, 0, None);

    let h = Arc::new(snapshot_health::SnapshotHealth::new());
    let tiny_budget = snapshot_health::HealthThresholds {
        uncompacted_bytes_max: 1,
        ..thresholds()
    };
    // Sentinel: the tick must overwrite it with the real (zero) count.
    h.set_quarantined_orphans(QUARANTINE_SENTINEL);
    let (tick_tx, mut tick_rx) = tokio::sync::mpsc::channel::<()>(4);
    // Deterministic per-tick barrier: the loop awaits the tick body BEFORE
    // polling the stream for the next tick, so "the stream was polled
    // again after yielding" means the tick's sample — actor query and all
    // — has fully landed. The stream below flips `landed` on that re-poll;
    // the test awaits it instead of sleeping or racing the actor mailbox.
    let landed = Arc::new(tokio::sync::Notify::new());
    // Signalled on the stream's FIRST poll: the loop has reached its tick
    // wait, so any sample-before-tick regression would already have run.
    let first_poll = Arc::new(tokio::sync::Notify::new());
    let ticks = {
        let landed = Arc::clone(&landed);
        let first_poll = Arc::clone(&first_poll);
        let mut yielded = false;
        let mut polled = false;
        futures_util::stream::poll_fn(move |cx| {
            if !polled {
                polled = true;
                first_poll.notify_one();
            }
            if yielded {
                yielded = false;
                landed.notify_one();
            }
            match tick_rx.poll_recv(cx) {
                std::task::Poll::Ready(Some(())) => {
                    yielded = true;
                    std::task::Poll::Ready(Some(()))
                }
                other => other,
            }
        })
    };
    // Threshold reads happen exactly once per sample, so this counts samples
    // (the gauges alone would be overwritten identically by an extra one).
    let samples = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let sampler = tokio::spawn({
        let shared = Arc::clone(&recovery.shared);
        let handle = handle.clone();
        let h = Arc::clone(&h);
        let tiny_budget = tiny_budget.clone();
        let samples = Arc::clone(&samples);
        async move {
            storage_usage_sampler_loop(
                shared,
                std::slice::from_ref(&handle).to_vec(),
                &h,
                || {
                    samples.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    tiny_budget.clone()
                },
                ticks,
            )
            .await;
        }
    });

    // No tick sent: wait until the sampler has polled the (empty) tick
    // stream, so it has provably reached its tick wait; the gauges MUST
    // still be unset (any sample before the first tick would set them).
    first_poll.notified().await;
    let r = h.report(Instant::now(), &tiny_budget);
    assert_eq!(r.uncompacted_bytes, 0, "no tick, no sample: {r:?}");
    assert_eq!(samples.load(std::sync::atomic::Ordering::SeqCst), 0);

    // One tick → exactly one sample, observed via the re-poll barrier.
    tick_tx.send(()).await.expect("sampler alive");
    landed.notified().await;
    let r = h.report(Instant::now(), &tiny_budget);
    assert!(r.uncompacted_bytes > 1, "one tick, one sample: {r:?}");
    assert_eq!(
        samples.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "one tick, exactly one sample"
    );
    assert_eq!(
        r.quarantined_orphans, 0,
        "the tick's actor query landed too: {r:?}"
    );

    // Closing the channel ends the stream, so the loop returns.
    drop(tick_tx);
    sampler.await.expect("sampler loop returned");
    drop(handle);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[test]
fn disk_space_reads_the_data_volume() {
    let (free, total) = disk_space_bytes(&std::env::temp_dir()).expect("statvfs");
    assert!(total > 0 && free <= total);
    assert_eq!(
        disk_space_bytes(&std::env::temp_dir()).map(|(_, total)| total),
        Some(total)
    );
}

// #4520 review: a Raft snapshot adoption needs the checkpoint permit, so a tick
// does not keep it while it asks an engine that is busy.
#[tokio::test]
async fn a_tick_gives_the_permit_back_before_it_asks_a_busy_engine() {
    let dir = scratch("permit");
    let (journal, recovery) = journal::Journal::open_segmented(&dir).expect("open segmented");
    let shared = Arc::clone(&recovery.shared);
    let handle = DeepthiHandle::spawn(journal, 0, None);
    let (busy, is_busy) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let engine = handle.clone();
    let blocked = tokio::spawn(async move {
        engine
            .with(move |_| {
                let _ = busy.send(());
                let _ = released.recv();
            })
            .await;
    });
    is_busy.await.unwrap();

    let h = snapshot_health::SnapshotHealth::new();
    let permit = shared.checkpoint_permit().await;
    let mut tick = Box::pin(record_snapshot_health_tick(
        &h,
        std::slice::from_ref(&handle),
        &shared,
        Some(permit),
        Err(SNAPSHOT_CAPTURE_ABORTED.to_string()),
    ));
    // One poll takes the tick to its question, which the engine cannot answer.
    assert!(futures_util::poll!(tick.as_mut()).is_pending());
    let free = shared.try_checkpoint_permit().is_some();
    release.send(()).unwrap();
    assert!(free, "the tick kept the permit");
    tick.await;
    blocked.await.unwrap();
    drop(handle);
    let _ = std::fs::remove_dir_all(&dir);
}

// #4520 review: an engine that stays busy does not keep the tick's outcome from
// snapshot health, nor the loop from its next tick.
#[tokio::test]
async fn a_tick_is_recorded_while_the_engine_stays_busy() {
    let dir = scratch("busy-engine");
    let (journal, recovery) = journal::Journal::open_segmented(&dir).expect("open segmented");
    let shared = Arc::clone(&recovery.shared);
    let handle = DeepthiHandle::spawn(journal, 0, None);
    let (busy, is_busy) = tokio::sync::oneshot::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let engine = handle.clone();
    let blocked = tokio::spawn(async move {
        engine
            .with(move |_| {
                let _ = busy.send(());
                let _ = released.recv();
            })
            .await;
    });
    is_busy.await.unwrap();

    let h = snapshot_health::SnapshotHealth::new();
    h.set_quarantined_orphans(3);
    tokio::time::pause();
    let engines = std::slice::from_ref(&handle);
    let mut recorded = true;
    for _ in 0..3 {
        let tick = record_snapshot_health_tick(&h, engines, &shared, None, Err("behind".into()));
        recorded &= tokio::time::timeout(Duration::from_secs(60), tick)
            .await
            .is_ok();
    }
    // The storage sampler asks the same question, and must not wait either.
    let limits = thresholds();
    let sample = storage_usage_sampler_tick(&h, &shared, engines, &limits);
    recorded &= tokio::time::timeout(Duration::from_secs(60), sample)
        .await
        .is_ok();
    let queued = handle
        .stats()
        .hi_depth
        .load(std::sync::atomic::Ordering::Relaxed);
    release.send(()).unwrap();
    assert!(recorded, "a tick waits for the engine");
    assert_eq!(queued, 0, "questions left behind for the engine");
    let report = h.report(Instant::now(), &thresholds());
    assert_eq!(report.consecutive_failures, 3);
    assert_eq!(report.quarantined_orphans, 3);
    blocked.await.unwrap();
    drop(handle);
    let _ = std::fs::remove_dir_all(&dir);
}
