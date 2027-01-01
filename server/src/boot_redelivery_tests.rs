use super::*;
use crate::boot_redelivery::*;

/// A sink that, like the HTTP transport's `blocking_send`, panics when
/// called from inside a Tokio runtime context, and reports a fixed delta.
struct BlockingSink {
    delta: i64,
}

impl ProjectionSink for BlockingSink {
    fn export_at(&self, _base: Option<u64>, events: &[&Event]) -> anyhow::Result<ExportOutcome> {
        assert!(
            tokio::runtime::Handle::try_current().is_err(),
            "boot redelivery ran inside an async context"
        );
        Ok(ExportOutcome {
            terminal_keys: events
                .iter()
                .filter_map(|e| match e {
                    Event::ProcessInstanceCompleted { instance_key } => Some(*instance_key),
                    _ => None,
                })
                .collect(),
            inflight_delta: self.delta,
        })
    }
}

fn tail() -> Vec<Event> {
    vec![Event::ProcessInstanceCompleted { instance_key: 1 }]
}

/// #2634 review: boot redelivery runs on the exporter's plain OS thread,
/// so a blocking sink works even when the server boots under
/// `#[tokio::main]` (startup never runs the export itself).
#[tokio::test(flavor = "multi_thread")]
async fn boot_redelivery_runs_off_the_async_context() {
    let delta = std::thread::spawn(|| {
        redeliver_boot_tail(0, None, tail(), &BlockingSink { delta: 1 }).inflight_delta
    })
    .join()
    .unwrap();
    assert_eq!(delta, 1);
}

/// A sink that is unavailable (like a 503-ing / saturated remote
/// transport) for its first `failures` calls.
struct FlakySink {
    failures: usize,
    calls: AtomicUsize,
}

impl ProjectionSink for FlakySink {
    fn export_at(&self, _base: Option<u64>, _events: &[&Event]) -> anyhow::Result<ExportOutcome> {
        let call = self.calls.fetch_add(1, Ordering::Relaxed);
        if call < self.failures {
            anyhow::bail!("remote sink unavailable");
        }
        Ok(ExportOutcome {
            terminal_keys: vec![7],
            inflight_delta: 0,
        })
    }
}

/// #2634 review: an unavailable remote sink must neither panic (boot-fatal)
/// nor drop the tail — the redelivery retries until it lands, like a live
/// batch on the exporter thread.
#[test]
fn boot_redelivery_retries_an_unavailable_sink() {
    let sink = FlakySink {
        failures: 2,
        calls: AtomicUsize::new(0),
    };
    let outcome = redeliver_boot_tail(0, None, tail(), &sink);
    assert_eq!(outcome.terminal_keys, vec![7]);
    assert_eq!(sink.calls.load(Ordering::Relaxed), 3);
}

/// #2634 review: the boot export's in-flight delta is returned so the
/// gauge accounts for a recovered still-active instance; its later
/// terminal then nets the gauge back to the new work only.
#[test]
fn boot_redelivery_delta_is_applied_to_inflight() {
    let gauge = AtomicUsize::new(0);
    inflight_saturating_add_signed(
        &gauge,
        redeliver_boot_tail(0, None, tail(), &BlockingSink { delta: 1 }).inflight_delta,
    );
    inflight_saturating_add_signed(&gauge, 1); // unrelated new create
    inflight_saturating_add_signed(&gauge, -1); // recovered instance completes
    assert_eq!(gauge.load(Ordering::Relaxed), 1);
    assert_eq!(
        redeliver_boot_tail(0, None, Vec::new(), &BlockingSink { delta: 5 }).inflight_delta,
        0
    );
}

/// #2634 review: in remote mode the gauge is set to the recovered live
/// count up front, so a redelivery that stalls mid-tail leaves it exact and
/// the boot delta is never re-applied when it finally returns.
#[test]
fn remote_boot_delta_is_not_reapplied() {
    let plan = boot_gauge_plan(true, 3); // recovered engine live count
    assert_eq!(
        plan,
        BootGaugePlan {
            seed: Some(3),
            apply_boot_delta: false,
            reconcile_adjusts_gauge: false,
        }
    );
    let gauge = AtomicUsize::new(0);
    if let Some(seed) = plan.seed {
        gauge.store(seed, Ordering::Relaxed);
    }
    // Transport blocked mid-tail: nothing returned yet, gauge already exact.
    assert_eq!(gauge.load(Ordering::Relaxed), 3);
    let delta = redeliver_boot_tail(0, None, tail(), &BlockingSink { delta: 2 }).inflight_delta;
    inflight_saturating_add_signed(&gauge, boot_inflight_delta(plan.apply_boot_delta, delta));
    assert_eq!(gauge.load(Ordering::Relaxed), 3);
}

/// Local modes keep the shard-seeded gauge and apply the boot delta.
#[test]
fn local_boot_delta_is_applied() {
    let plan = boot_gauge_plan(false, 7);
    assert_eq!(
        plan,
        BootGaugePlan {
            seed: None,
            apply_boot_delta: true,
            reconcile_adjusts_gauge: true,
        }
    );
    assert_eq!(boot_inflight_delta(plan.apply_boot_delta, -4), -4);
}

/// #2634 review: after a remote-mode restart a retained local `Active` row
/// whose instance completes is decremented once by the remote sink; the
/// later orphan sweep retires that same local row and must not subtract
/// again. Local modes still reconcile the gauge.
#[test]
fn remote_reconcile_does_not_double_decrement() {
    let plan = boot_gauge_plan(true, 2);
    let gauge = AtomicUsize::new(0);
    if let Some(seed) = plan.seed {
        gauge.store(seed, Ordering::Relaxed);
    }
    inflight_saturating_add_signed(&gauge, -1); // remote sink: completion
    inflight_saturating_add_signed(
        &gauge,
        reconcile_inflight_delta(plan.reconcile_adjusts_gauge, 1), // stale local row
    );
    assert_eq!(gauge.load(Ordering::Relaxed), 1);
    let local = boot_gauge_plan(false, 0);
    assert_eq!(
        reconcile_inflight_delta(local.reconcile_adjusts_gauge, 3),
        -3
    );
}

/// #2634 adversarial review: a journal that does not account exporter
/// traffic in its gauge (non-shared path) reads 0 while terminals are still
/// queued, so it must never count as drained; an accounted gauge does.
#[test]
fn unaccounted_exporter_gauge_never_reads_as_drained() {
    let zero = Arc::new(AtomicU64::new(0));
    assert!(!exporter_queue_drained(
        drain_gauge(false, &zero).as_deref()
    ));
    assert!(exporter_queue_drained(drain_gauge(true, &zero).as_deref()));
    zero.store(42, Ordering::Relaxed);
    assert!(!exporter_queue_drained(drain_gauge(true, &zero).as_deref()));
}

/// #2634 adversarial review: a terminal in the recovered tail must reach
/// the caller so it is evicted/retired like a live batch's terminal.
#[test]
fn boot_redelivery_returns_terminal_keys() {
    let outcome = redeliver_boot_tail(0, None, tail(), &BlockingSink { delta: 0 });
    assert_eq!(outcome.terminal_keys, vec![1]);
    assert!(
        redeliver_boot_tail(0, None, Vec::new(), &BlockingSink { delta: 0 })
            .terminal_keys
            .is_empty()
    );
}
/// A sink recording every export call's batch (as instance keys).
struct RecordingSink {
    calls: std::sync::Mutex<Vec<Vec<u64>>>,
    bases: std::sync::Mutex<Vec<Option<u64>>>,
}

impl ProjectionSink for RecordingSink {
    fn export_at(&self, base: Option<u64>, events: &[&Event]) -> anyhow::Result<ExportOutcome> {
        self.bases.lock().unwrap().push(base);
        let keys: Vec<u64> = events
            .iter()
            .filter_map(|e| match e {
                Event::ProcessInstanceCompleted { instance_key } => Some(*instance_key),
                _ => None,
            })
            .collect();
        self.calls.lock().unwrap().push(keys.clone());
        Ok(ExportOutcome {
            terminal_keys: keys,
            inflight_delta: 1,
        })
    }
}

/// #2634 review: a large recovered tail is exported in bounded windows
/// (bounding the serialized copy), in log order, with outcomes merged.
#[test]
fn boot_redelivery_exports_bounded_windows_in_order() {
    let tail: Vec<Event> = (0..7)
        .map(|k| Event::ProcessInstanceCompleted { instance_key: k })
        .collect();
    let sink = RecordingSink {
        calls: std::sync::Mutex::new(Vec::new()),
        bases: std::sync::Mutex::new(Vec::new()),
    };
    let outcome = redeliver_boot_tail_windowed(0, None, tail, &sink, 3);
    let calls = sink.calls.lock().unwrap().clone();
    assert_eq!(calls, vec![vec![0, 1, 2], vec![3, 4, 5], vec![6]]);
    assert_eq!(outcome.terminal_keys, (0..7).collect::<Vec<u64>>());
    assert_eq!(outcome.inflight_delta, 3);
}

/// #2756: draining a large recovered tail must not reallocate (and copy the
/// remaining suffix) on every window. Simulates the drain loop against the
/// shrink policy and bounds both the number of shrinks and the total elements
/// copied by them, so redelivery stays linear in the tail length.
#[test]
fn boot_tail_shrink_is_geometric_not_per_window() {
    let len0: usize = 1_000_000;
    let window: usize = 1024;
    let mut len = len0;
    let mut cap = len0;
    let mut shrinks = 0usize;
    let mut copied = 0usize;
    while len > 0 {
        len -= window.min(len);
        if let Some(target) = boot_tail_shrink_target(len, cap) {
            assert!(target >= len && target < cap);
            shrinks += 1;
            copied += len;
            cap = target;
        }
    }
    // Geometric halving: O(log n) shrinks, total copy bounded by the tail.
    assert!(shrinks <= 32, "shrank {shrinks} times");
    assert!(copied <= len0, "copied {copied} elements for a {len0} tail");
    // Memory is still released: an emptied tail holds no large buffer.
    assert_eq!(boot_tail_shrink_target(0, 4096), Some(0));
    assert_eq!(boot_tail_shrink_target(100, 4096), Some(200));
    assert_eq!(boot_tail_shrink_target(1500, 4096), None);
}

/// #3611: a positioned boot tail exports each window at its own journal
/// position, so a position-keeping sink can skip an overlapping prefix.
#[test]
fn boot_redelivery_windows_carry_their_journal_position() {
    let tail: Vec<Event> = (0..7)
        .map(|k| Event::ProcessInstanceCompleted { instance_key: k })
        .collect();
    let sink = RecordingSink {
        calls: std::sync::Mutex::new(Vec::new()),
        bases: std::sync::Mutex::new(Vec::new()),
    };
    redeliver_boot_tail_windowed(0, Some(40), tail, &sink, 3);
    assert_eq!(
        *sink.bases.lock().unwrap(),
        vec![Some(40), Some(43), Some(46)]
    );
}

/// #3611: the base of a drained run of exporter batches is derived from the
/// journal's stamped end positions; unstamped or inconsistent runs fall back
/// to appending at the cursor.
#[test]
fn export_batch_base_derives_the_run_start() {
    use crate::export_batch_base;
    assert_eq!(export_batch_base([(3, Some(13)), (2, Some(15))]), Some(10));
    // An unstamped marker (fence) and an unstamped batch before the stamp.
    assert_eq!(
        export_batch_base([(0, None), (2, None), (3, Some(20))]),
        Some(15)
    );
    assert_eq!(export_batch_base([(2, None), (3, None)]), None);
    assert_eq!(export_batch_base(Vec::<(u64, Option<u64>)>::new()), None);
    // Stamps that are not one consecutive run.
    assert_eq!(export_batch_base([(3, Some(13)), (2, Some(30))]), None);
    // A stamp smaller than the events before it.
    assert_eq!(export_batch_base([(5, Some(2))]), None);
}

/// A sink recording the order of exports and what it is told after them.
struct StepSink {
    steps: mpsc::Sender<&'static str>,
}

impl ProjectionSink for StepSink {
    fn export_at(&self, _base: Option<u64>, _events: &[&Event]) -> anyhow::Result<ExportOutcome> {
        self.steps.send("export").unwrap();
        Ok(ExportOutcome {
            terminal_keys: Vec::new(),
            inflight_delta: 0,
        })
    }
    fn set_projection_behind(&self, behind: bool) {
        self.steps
            .send(if behind { "behind" } else { "idle" })
            .unwrap();
    }
}

/// #4495: the exporter thread tells its sink after each exported batch, and
/// when it goes idle, that nothing waits, so the sink's own thread may archive.
#[tokio::test]
async fn the_exporter_tells_the_sink_whether_batches_wait() {
    let server = ServerImpl::default();
    let (steps, seen) = mpsc::channel();
    let (tx, rx) = mpsc::channel::<ExportBatch>();
    tx.send(ExportBatch::events(Arc::new(tail()), 0)).unwrap();
    spawn_exporter(
        0,
        Vec::new(),
        Default::default(),
        false,
        rx,
        Arc::new(StepSink { steps }),
        Arc::new(AtomicU64::new(0)),
        ShardRetention::Off,
        server.engine.downgrade(),
        server.instances_changed.clone(),
        Arc::new(AtomicUsize::new(0)),
        None,
        server.activity.clone(),
        None,
        Default::default(),
        0,
        None,
        None,
        None,
        #[cfg(feature = "console")]
        server.trace_store.clone(),
    );
    let next = || {
        seen.recv_timeout(std::time::Duration::from_secs(60))
            .expect("the exporter takes a step")
    };
    assert_eq!([next(), next(), next()], ["export", "idle", "idle"]);
    drop(tx);
}

/// Runs an exporter for `partition` into `sink` until it has projected every
/// batch in `batches`, and returns the metrics it left. `seen` receives the
/// steps of the sink's [`StepSink`].
fn metrics_after_exporting(
    partition: u64,
    sink: Arc<dyn ProjectionSink>,
    seen: &mpsc::Receiver<&'static str>,
    batches: Vec<ExportBatch>,
) -> String {
    let server = ServerImpl::default();
    let (tx, rx) = mpsc::channel::<ExportBatch>();
    for batch in batches {
        tx.send(batch).unwrap();
    }
    spawn_exporter(
        partition,
        Vec::new(),
        Default::default(),
        false,
        rx,
        sink,
        Arc::new(AtomicU64::new(0)),
        ShardRetention::Off,
        server.engine.downgrade(),
        server.instances_changed.clone(),
        Arc::new(AtomicUsize::new(0)),
        None,
        server.activity.clone(),
        None,
        Default::default(),
        0,
        None,
        None,
        None,
        #[cfg(feature = "console")]
        server.trace_store.clone(),
    );
    // Idle once after the last queued batch, then when it waits for the next:
    // by then everything about the last one is recorded.
    let mut idle = 0;
    while idle < 2 {
        let step = seen
            .recv_timeout(std::time::Duration::from_secs(60))
            .expect("the exporter takes a step");
        idle += usize::from(step == "idle");
    }
    crate::metrics::gather()
}

/// A [`StepSink`] that also reports the base and size of each export.
struct SizeSink {
    steps: StepSink,
    sizes: mpsc::Sender<(Option<u64>, usize)>,
}

impl ProjectionSink for SizeSink {
    fn export_at(&self, base: Option<u64>, events: &[&Event]) -> anyhow::Result<ExportOutcome> {
        self.sizes.send((base, events.len())).unwrap();
        self.steps.export_at(base, events)
    }
    fn set_projection_behind(&self, behind: bool) {
        self.steps.set_projection_behind(behind);
    }
}

/// #4974: one export is one hold of the write lock, so a backlog is projected
/// in batches of limited size, whatever the sink: the history mover competes
/// for the lock with the history split on, the capture worker with it off
/// (#5095). In order and without a gap.
#[tokio::test]
async fn the_exporter_limits_its_batches_for_every_sink() {
    let per_command = tail().len();
    let commands = 3 * 16_000 / per_command;
    let (steps, seen) = mpsc::channel();
    let (sizes, exports) = mpsc::channel();
    let batches = (1..=commands).map(|n| {
        let mut batch = ExportBatch::events(Arc::new(tail()), 1);
        batch.position = Some((n * per_command) as u64);
        batch
    });
    let sink = SizeSink {
        steps: StepSink { steps },
        sizes,
    };
    metrics_after_exporting(4974, Arc::new(sink), &seen, batches.collect());
    let (mut next, mut largest) = (0, 0);
    for (base, events) in exports.try_iter() {
        assert_eq!(base, Some(next as u64));
        next += events;
        largest = largest.max(events);
    }
    assert_eq!(next, commands * per_command);
    assert!(
        (4_000..4_000 + per_command).contains(&largest),
        "{largest} events in one export"
    );
}

/// #4974: a command that reaches the limit alone is exported alone, between
/// the commands queued before and after it.
#[tokio::test]
async fn the_exporter_projects_an_oversized_command_alone() {
    let small = tail().len();
    let large: Vec<Event> = std::iter::repeat_with(tail)
        .take(5_000 / small)
        .flatten()
        .collect();
    let large_len = large.len();
    let (steps, seen) = mpsc::channel();
    let (sizes, exports) = mpsc::channel();
    let mut end = 0;
    let batches = [tail(), tail(), large, tail(), tail()].map(|events| {
        end += events.len();
        let mut batch = ExportBatch::events(Arc::new(events), 1);
        batch.position = Some(end as u64);
        batch
    });
    let sink = SizeSink {
        steps: StepSink { steps },
        sizes,
    };
    metrics_after_exporting(4975, Arc::new(sink), &seen, batches.into());
    let before = 2 * small;
    assert_eq!(
        exports.try_iter().collect::<Vec<_>>(),
        [
            (Some(0), before),
            (Some(before as u64), large_len),
            (Some((before + large_len) as u64), before),
        ]
    );
}

/// The value of the metric line `name` (with its labels), if there is one.
fn metric(metrics: &str, name: &str) -> Option<f64> {
    metrics
        .lines()
        .find_map(|l| l.strip_prefix(name)?.strip_prefix(' ')?.parse().ok())
}

/// A batch the exporter finds after it waited 3 s in the queue.
fn batch_queued_3s_ago() -> ExportBatch {
    let mut batch = ExportBatch::events(Arc::new(tail()), 0);
    batch.queued_at = std::time::Instant::now().checked_sub(std::time::Duration::from_secs(3));
    assert!(batch.queued_at.is_some());
    batch
}

/// #4571: the exporter reports how long each batch took from being queued to
/// being searchable, per partition, so one lagging partition is visible. A
/// marker without events is not a projection and is not counted.
#[tokio::test]
async fn the_exporter_reports_projection_latency_per_partition() {
    let (steps, seen) = mpsc::channel();
    let mut unqueued = ExportBatch::events(Arc::new(tail()), 0);
    unqueued.queued_at = None;
    let metrics = metrics_after_exporting(
        4571,
        Arc::new(StepSink { steps }),
        &seen,
        vec![batch_queued_3s_ago(), unqueued],
    );
    let series = |suffix: &str| {
        let name = format!("nanobpm_projection_latency_seconds_{suffix}{{partition=\"4571\"}}");
        metric(&metrics, &name).unwrap_or_else(|| panic!("no {name}"))
    };
    assert_eq!(series("count"), 1.0);
    assert!(series("sum") >= 3.0);
}

/// A [`StepSink`] whose target acknowledges exports later, like a remote sink.
struct UnacknowledgedSink {
    steps: StepSink,
}

impl ProjectionSink for UnacknowledgedSink {
    fn export_at(&self, base: Option<u64>, events: &[&Event]) -> anyhow::Result<ExportOutcome> {
        self.steps.export_at(base, events)
    }
    fn set_projection_behind(&self, behind: bool) {
        self.steps.set_projection_behind(behind);
    }
    fn acknowledged_watermark(&self) -> Option<u64> {
        Some(0)
    }
}

/// #4619 review: a remote sink's export only queues the batch, so its return
/// does not make the events searchable and is no projection latency. An
/// unreachable target would otherwise look fast.
#[tokio::test]
async fn an_unacknowledged_export_is_not_reported_as_searchable() {
    let (steps, seen) = mpsc::channel();
    let metrics = metrics_after_exporting(
        4573,
        Arc::new(UnacknowledgedSink {
            steps: StepSink { steps },
        }),
        &seen,
        vec![batch_queued_3s_ago()],
    );
    let count = |name: &str| metric(&metrics, &format!("{name}_count{{partition=\"4573\"}}"));
    assert_eq!(count("nanobpm_projection_batch_events"), Some(1.0));
    assert_eq!(count("nanobpm_projection_latency_seconds"), None);
}

/// A [`StepSink`] that reports fixed export stages and WAL sizes (#4571).
struct StagedSink {
    steps: StepSink,
}

impl ProjectionSink for StagedSink {
    fn export_at(&self, base: Option<u64>, events: &[&Event]) -> anyhow::Result<ExportOutcome> {
        self.steps.export_at(base, events)
    }
    fn set_projection_behind(&self, behind: bool) {
        self.steps.set_projection_behind(behind);
    }
    fn last_export_stages(&self) -> Option<nanobpmn_read_model::ExportStages> {
        Some(nanobpmn_read_model::ExportStages {
            lock_wait: std::time::Duration::from_secs(2),
            apply: std::time::Duration::from_millis(3),
            commit: std::time::Duration::from_millis(5),
            after: std::time::Duration::from_millis(1),
            events: 1,
        })
    }
    fn wal_bytes(&self) -> Option<nanobpmn_read_model::WalBytes> {
        Some(nanobpmn_read_model::WalBytes {
            read_model: 4096,
            archive: 8192,
        })
    }
}

/// #4571: the exporter splits each batch's projection time by stage, so one
/// failing run names the stage a lagging partition waits in: here the
/// sink's lock wait and the time the batch waited in the queue. It also
/// reports the batch size and the WAL sizes.
#[tokio::test]
async fn the_exporter_reports_projection_stages_per_partition() {
    let (steps, seen) = mpsc::channel();
    let metrics = metrics_after_exporting(
        4572,
        Arc::new(StagedSink {
            steps: StepSink { steps },
        }),
        &seen,
        vec![batch_queued_3s_ago()],
    );
    let value = |name: &str| metric(&metrics, name).unwrap_or_else(|| panic!("no {name}"));
    let stage = |stage: &str, suffix: &str| {
        value(&format!(
            "nanobpm_projection_stage_seconds_{suffix}{{partition=\"4572\",stage=\"{stage}\"}}"
        ))
    };
    for s in crate::metrics::ProjectionStage::ALL {
        use crate::metrics::ProjectionStage::{Capture, Prune};
        if matches!(s, Capture | Prune) {
            // Retention is off, and archiving is not the exporter's (#4495).
            continue;
        }
        assert_eq!(stage(s.label(), "count"), 1.0, "stage {}", s.label());
    }
    assert!(stage("queue", "sum") >= 3.0);
    assert!(stage("lock_wait", "sum") >= 2.0);
    assert_eq!(
        value("nanobpm_projection_batch_events_count{partition=\"4572\"}"),
        1.0
    );
    assert_eq!(
        value("nanobpm_read_model_wal_bytes{file=\"archive\",partition=\"4572\"}"),
        8192.0
    );
}

/// A real read model whose first retention step finds one more batch arriving,
/// recording how many instances are stored when each batch is projected.
struct ArrivalDuringPrune {
    store: ReadStore,
    arrives: std::sync::Mutex<Option<(mpsc::Sender<ExportBatch>, ExportBatch)>>,
    stored_at_export: mpsc::Sender<usize>,
}

impl ProjectionSink for ArrivalDuringPrune {
    fn export_at(&self, base: Option<u64>, events: &[&Event]) -> anyhow::Result<ExportOutcome> {
        self.stored_at_export
            .send(self.store.instance_count())
            .unwrap();
        ProjectionSink::export_at(&self.store, base, events)
    }
    fn prune_terminal_step(
        &self,
        max_keep: usize,
        sweep: &mut nanobpmn_read_model::RetentionSweep,
    ) -> anyhow::Result<Option<nanobpmn_read_model::EvictionSummary>> {
        if let Some((tx, batch)) = self.arrives.lock().unwrap().take() {
            tx.send(batch).unwrap();
        }
        ProjectionSink::prune_terminal_step(&self.store, max_keep, sweep)
    }
}

/// #4618: a batch that arrives during a fixed-count retention sweep is
/// projected after at most one bounded chunk, not after the whole sweep, and
/// the sweep still finishes.
#[tokio::test]
async fn a_fixed_count_sweep_projects_between_its_chunks() {
    const CHUNK: usize = nanobpmn_read_model::EVICT_HOLD_INSTANCES;
    const INSTANCES: usize = 5 * CHUNK;
    const KEEP: usize = 10;
    let created = |instance_key| Event::ProcessInstanceCreated {
        instance_key,
        process_id: "p".to_string(),
        variables: std::collections::BTreeMap::new(),
        created_at: 1,
        tags: Vec::new(),
        business_id: None,
        process_definition_key: 1,
        version: 1,
        parent_process_instance_key: None,
        parent_element_instance_key: None,
    };
    let history: Vec<Event> = (1..=INSTANCES as u64)
        .flat_map(|k| {
            [
                created(k),
                Event::ProcessInstanceCompleted { instance_key: k },
            ]
        })
        .collect();
    let server = ServerImpl::default();
    let (tx, rx) = mpsc::channel::<ExportBatch>();
    let (stored_at_export, seen) = mpsc::channel();
    let late = ExportBatch::events(Arc::new(vec![created(1_000_000)]), 0);
    let sink = Arc::new(ArrivalDuringPrune {
        store: ReadStore::open(None).unwrap(),
        arrives: std::sync::Mutex::new(Some((tx.clone(), late))),
        stored_at_export,
    });
    tx.send(ExportBatch::events(Arc::new(history), 0)).unwrap();
    spawn_exporter(
        4618,
        Vec::new(),
        Default::default(),
        false,
        rx,
        sink.clone(),
        Arc::new(AtomicU64::new(0)),
        ShardRetention::Fixed(KEEP),
        server.engine.downgrade(),
        server.instances_changed.clone(),
        Arc::new(AtomicUsize::new(0)),
        None,
        server.activity.clone(),
        None,
        Default::default(),
        0,
        None,
        None,
        None,
        #[cfg(feature = "console")]
        server.trace_store.clone(),
    );
    let deadline = std::time::Duration::from_secs(60);
    assert_eq!(seen.recv_timeout(deadline).unwrap(), 0);
    let left = seen.recv_timeout(deadline).unwrap();
    assert!(
        left >= INSTANCES - CHUNK,
        "the arriving batch waited until only {left} of {INSTANCES} were left"
    );
    // The sweep goes on after the batch, down to the cap plus the new instance.
    let started = std::time::Instant::now();
    while sink.store.instance_count() != KEEP + 1 {
        assert!(started.elapsed() < deadline, "the sweep did not finish");
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    drop(tx);
}

/// #4495: a fixed-count sweep never archives. It keeps the instances the
/// capture worker has not archived yet, and the idle exporter evicts them once
/// they are, without another batch. The capture stage reports the worker's
/// holds.
#[tokio::test]
async fn an_idle_exporter_prunes_again_once_the_worker_archived() {
    const INSTANCES: usize = 5 * nanobpmn_read_model::EVICT_HOLD_INSTANCES;
    const KEEP: usize = 10;
    let dir = std::env::temp_dir().join(format!("nanobpm-4495-sweep-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let history: Vec<Event> = (1..=INSTANCES as u64)
        .flat_map(|instance_key| {
            [
                Event::ProcessInstanceCreated {
                    instance_key,
                    process_id: "p".to_string(),
                    variables: std::collections::BTreeMap::new(),
                    created_at: 1,
                    tags: Vec::new(),
                    business_id: None,
                    process_definition_key: 1,
                    version: 1,
                    parent_process_instance_key: None,
                    parent_element_instance_key: None,
                },
                Event::ProcessInstanceCompleted { instance_key },
            ]
        })
        .collect();
    let server = ServerImpl::default();
    let store = Arc::new(ReadStore::open(Some(&dir.join("read-model.sqlite"))).unwrap());
    let worker = crate::start_capture_worker(4495, &store).unwrap();
    assert!(worker.is_some());
    let (tx, rx) = mpsc::channel::<ExportBatch>();
    tx.send(ExportBatch::events(Arc::new(history), 0)).unwrap();
    spawn_exporter(
        4495,
        Vec::new(),
        Default::default(),
        false,
        rx,
        store.clone(),
        Arc::new(AtomicU64::new(0)),
        ShardRetention::Fixed(KEEP),
        server.engine.downgrade(),
        server.instances_changed.clone(),
        Arc::new(AtomicUsize::new(0)),
        None,
        server.activity.clone(),
        None,
        Default::default(),
        0,
        None,
        None,
        worker,
        #[cfg(feature = "console")]
        server.trace_store.clone(),
    );
    let started = std::time::Instant::now();
    while store.exported_position() == 0 || store.instance_count() != KEEP {
        assert!(
            started.elapsed() < std::time::Duration::from_secs(60),
            "{} instances stay without another batch",
            store.instance_count()
        );
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    // The exporter thread stops its worker and releases the store.
    drop(tx);
    while Arc::strong_count(&store) > 1 {
        assert!(started.elapsed() < std::time::Duration::from_secs(60));
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    // Every hold is reported once the worker has stopped.
    let holds = "nanobpm_projection_stage_seconds_count{partition=\"4495\",stage=\"capture\"}";
    assert!(metric(&crate::metrics::gather(), holds).is_some_and(|n| n >= 1.0));
    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

/// #4603: the record that closes a Raft entry dates its events, so a window
/// that ended inside an entry would date them with this node's clock.
#[test]
fn boot_redelivery_windows_never_split_a_raft_entry() {
    #[derive(Default)]
    struct Windows(std::sync::Mutex<Vec<(Option<u64>, Vec<Event>)>>);
    impl ProjectionSink for Windows {
        fn export_at(&self, base: Option<u64>, events: &[&Event]) -> anyhow::Result<ExportOutcome> {
            self.0
                .lock()
                .unwrap()
                .push((base, events.iter().map(|e| (*e).clone()).collect()));
            Ok(ExportOutcome {
                terminal_keys: Vec::new(),
                inflight_delta: 0,
            })
        }
    }
    let event = |instance_key| Event::ProcessInstanceCompleted { instance_key };
    let end = |index| Event::RaftEntryApplied {
        index,
        raft_state: String::new(),
        start_dispatch_rr: 0,
        at_ms: 1_000 * index,
    };
    // One entry longer than a window, one ending on a boundary, and
    // leader-local records behind the last entry.
    let tail = vec![
        event(1),
        event(2),
        event(3),
        event(4),
        end(1),
        event(5),
        end(2),
        event(6),
        event(7),
        event(8),
    ];
    let sink = Windows::default();
    redeliver_boot_tail_windowed(0, Some(100), tail.clone(), &sink, 2);
    let windows = sink.0.into_inner().unwrap();
    let shape: Vec<_> = windows.iter().map(|(b, w)| (b.unwrap(), w.len())).collect();
    assert_eq!(shape, [(100, 5), (105, 2), (107, 2), (109, 1)]);
    let all: Vec<Event> = windows.into_iter().flat_map(|(_, w)| w).collect();
    assert_eq!(all, tail);
}
