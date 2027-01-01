//! #4499: a remote-sink node whose instances arrive through a Raft snapshot
//! install, driven through the real exporter thread, engine actor and sweep.
//! The active-backlog gauge must equal the engine's live count although no
//! create event of the adopted instances was ever exported here.

use super::*;

const PARTITION: u64 = 1;

fn waiting() -> ProcessDefinition {
    ProcessBuilder::new("waiting")
        .start_event("s")
        .user_task("wait")
        .end_event("e")
        .connect("s", "wait")
        .connect("wait", "e")
        .build()
        .expect("valid process")
}

fn create(journal: &mut Journal) -> Key {
    journal
        .apply_synced(Command::create_instance("waiting"))
        .expect("create")
        .iter()
        .find_map(|e| match e {
            Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
            _ => None,
        })
        .expect("a created instance")
}

fn cancel(journal: &mut Journal, key: Key) {
    let _ = journal
        .apply_synced(Command::cancel_instance(key))
        .expect("cancel");
}

/// The replicated prefix both members applied: two parked instances.
fn shared_prefix(journal: &mut Journal) -> (Key, Key) {
    let _ = journal
        .apply_synced(Command::DeployProcess(waiting()))
        .expect("deploy");
    (create(journal), create(journal))
}

/// Waits until the exporter projected everything `handle`'s journal queued.
async fn projected(handle: &DeepthiHandle) {
    handle
        .with(|j| j.projection_fence())
        .await
        .expect("an exporter is wired")
        .await
        .expect("the exporter released the fence");
}

/// Replaces the partition's exporter with one that writes to `sink`.
async fn rewire_exporter(
    server: &ServerImpl,
    handle: &DeepthiHandle,
    sink: Arc<dyn readstore::ProjectionSink>,
    queued: Arc<AtomicU64>,
) {
    let (tx, rx) = mpsc::channel::<ExportBatch>();
    let gauge = queued.clone();
    handle.with(move |j| j.set_exporter(tx, gauge)).await;
    spawn_live_exporter(server, sink, queued, rx);
}

fn spawn_live_exporter(
    server: &ServerImpl,
    sink: Arc<dyn readstore::ProjectionSink>,
    queued: Arc<AtomicU64>,
    rx: mpsc::Receiver<ExportBatch>,
) {
    spawn_exporter(
        PARTITION,
        Vec::new(),
        Vec::new(),
        false,
        rx,
        sink,
        queued,
        ShardRetention::Off,
        server.engine.downgrade(),
        server.instances_changed.clone(),
        server.inflight.clone(),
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
}

/// Reports, when a batch with events is published, whether that batch's fence
/// was still unreleased.
struct FenceProbe {
    fence: std::sync::Mutex<tokio::sync::oneshot::Receiver<()>>,
    exported: AtomicBool,
    held_until_published: tokio::sync::mpsc::UnboundedSender<bool>,
}

impl readstore::ProjectionSink for FenceProbe {
    fn export_at(
        &self,
        _base: Option<u64>,
        events: &[&Event],
    ) -> anyhow::Result<readstore::ExportOutcome> {
        if !events.is_empty() {
            self.exported.store(true, Ordering::Relaxed);
        }
        Ok(readstore::ExportOutcome {
            terminal_keys: Vec::new(),
            inflight_delta: 0,
        })
    }

    fn outcome_published(&self) {
        if self.exported.swap(false, Ordering::Relaxed) {
            let released = self.fence.lock().unwrap().try_recv().is_ok();
            let _ = self.held_until_published.send(!released);
        }
    }
}

/// A projection fence that shares a batch with the events it trails is
/// released only after that batch's in-flight delta is in the gauge. Released
/// earlier, its waiter could read a backlog without those events.
#[tokio::test]
async fn a_projection_fence_is_released_after_the_backlog_is_updated() {
    let server = crate::subscription_placement_tests::single_node_multi_partition();
    let queued = Arc::new(AtomicU64::new(0));
    // Queue events and fence before the exporter starts, so it drains them as
    // one batch.
    let (tx, rx) = mpsc::channel::<ExportBatch>();
    let mut journal = Journal::in_memory_partition(PARTITION);
    journal.set_exporter(tx, queued.clone());
    shared_prefix(&mut journal);
    let fence = journal.projection_fence().expect("an exporter is wired");
    let (report, mut held) = tokio::sync::mpsc::unbounded_channel();
    let probe = FenceProbe {
        fence: std::sync::Mutex::new(fence),
        exported: AtomicBool::new(false),
        held_until_published: report,
    };
    spawn_live_exporter(&server, Arc::new(probe), queued, rx);
    assert_eq!(held.recv().await, Some(true));
}

/// Rewires the partition's exporter to a remote-only sink, as `build_server`
/// does under NANOBPMN_READ_EXPORTER=remote.
async fn export_to_remote_only(server: &ServerImpl, handle: &DeepthiHandle) {
    let sink = remote_sink::RemoteSink::new(
        PARTITION,
        Arc::new(ReadStore::open(None).expect("watermark store")),
        Arc::new(remote_sink::NullTransport::default()),
    );
    let queued = Arc::new(AtomicU64::new(0));
    server
        .remote_inflight_indexes
        .lock()
        .unwrap()
        .push((sink.index_handle(), Some(queued.clone())));
    server.inflight_remote_owned.store(true, Ordering::Relaxed);
    rewire_exporter(server, handle, Arc::new(sink), queued).await;
}

#[tokio::test]
async fn instances_adopted_from_a_snapshot_install_are_in_the_active_backlog() {
    let server = crate::subscription_placement_tests::single_node_multi_partition();
    let handle = server.engine_handle_for(PARTITION).expect("hosted");
    export_to_remote_only(&server, &handle).await;
    let backlog = || server.inflight.load(Ordering::Relaxed);

    let (_, cancelled) = handle.with(shared_prefix).await;
    projected(&handle).await;
    assert_eq!(backlog(), 2, "creates that arrive by log are counted");

    // The leader moves on while this member is away: one shared instance is
    // cancelled, two more are created. The member gets it all as a snapshot.
    let mut leader = Journal::in_memory_partition(PARTITION);
    assert_eq!(shared_prefix(&mut leader).1, cancelled);
    cancel(&mut leader, cancelled);
    let adopted = create(&mut leader);
    create(&mut leader);
    let snapshot = leader.engine_snapshot();
    handle
        .with(move |j| j.adopt_snapshot_as_base(snapshot, None))
        .await
        .expect("install the snapshot");
    projected(&handle).await;
    assert_eq!(
        backlog(),
        3,
        "the backlog must count every live instance the adopted state holds"
    );

    // The sweep agrees with the adopted index, and an adopted instance's own
    // terminal still decrements exactly once.
    server.reconcile_orphans_once().await;
    assert_eq!(backlog(), 3);
    handle.with(move |j| cancel(j, adopted)).await;
    projected(&handle).await;
    server.reconcile_orphans_once().await;
    assert_eq!(backlog(), 2);
}

/// #5179: the engine does not hold a counted instance when the sweep collects
/// the live set, and a snapshot brings it back before the sweep retires. The
/// verdict is then out of date: the instance runs, so it must stay counted. In
/// remote-only mode the SQLite scan is empty, so no second live set corrects it.
#[tokio::test]
async fn a_snapshot_adopted_during_the_sweep_keeps_its_live_instances_counted() {
    let server = crate::subscription_placement_tests::single_node_multi_partition();
    let handle = server.engine_handle_for(PARTITION).expect("hosted");
    export_to_remote_only(&server, &handle).await;
    let backlog = || server.inflight.load(Ordering::Relaxed);

    // The engine goes back to a state without the second instance.
    let (behind, returning, ahead) = handle
        .with(|j| {
            let _ = j
                .apply_synced(Command::DeployProcess(waiting()))
                .expect("deploy");
            create(j);
            let behind = j.engine_snapshot();
            let returning = create(j);
            (behind, returning, j.engine_snapshot())
        })
        .await;
    let again = behind.clone();
    handle
        .with(move |j| j.adopt_snapshot_as_base(behind, None))
        .await
        .expect("install the older state");
    projected(&handle).await;
    assert_eq!(backlog(), 2, "a dropped instance is left to the sweep");

    let engine = handle.clone();
    *server.after_orphan_scan_for_test.lock().unwrap() = Some(Box::pin(async move {
        engine
            .with(move |j| j.adopt_snapshot_as_base(ahead, None))
            .await
            .expect("install the newer state");
        projected(&engine).await;
    }));
    server.reconcile_orphans_once().await;
    assert!(
        server.after_orphan_scan_for_test.lock().unwrap().is_none(),
        "the snapshot was adopted inside the sweep"
    );
    assert_eq!(backlog(), 2, "the sweep retired an instance that runs");

    // Its own terminal is still the one decrement.
    handle.with(move |j| cancel(j, returning)).await;
    projected(&handle).await;
    server.reconcile_orphans_once().await;
    assert_eq!(backlog(), 1);

    // A sweep that skipped leaves the work to the next one: with no adoption
    // inside it, an instance the engine really dropped is retired.
    let dropped = handle.with(create).await;
    projected(&handle).await;
    assert_eq!(backlog(), 2);
    handle
        .with(move |j| {
            j.adopt_snapshot_as_base(again, None)
                .expect("install the older state");
            assert!(!j.engine().state().instances.contains_key(&dropped));
        })
        .await;
    projected(&handle).await;
    assert_eq!(backlog(), 2);
    server.reconcile_orphans_once().await;
    assert_eq!(backlog(), 1);
}

/// Accepts every batch and acknowledges none until told to.
#[derive(Default)]
struct UnreachableTarget {
    held: std::sync::Mutex<Vec<remote_sink::Ack>>,
}

impl remote_sink::BatchTransport for UnreachableTarget {
    fn send(&self, _partition: u64, _payload: Vec<u8>, ack: remote_sink::Ack) {
        self.held.lock().unwrap().push(ack);
    }
}

/// #5018 review: a remote sink's export only queues the batch. The engine keeps
/// the ended elements until the remote target has it, not until it is queued.
#[tokio::test]
async fn ended_elements_stay_until_the_remote_target_acknowledged_them() {
    let server = crate::subscription_placement_tests::single_node_multi_partition();
    let handle = server.engine_handle_for(PARTITION).expect("hosted");
    let target = Arc::new(UnreachableTarget::default());
    let sink = remote_sink::RemoteSink::new(
        PARTITION,
        Arc::new(ReadStore::open(None).expect("watermark store")),
        target.clone(),
    );
    rewire_exporter(
        &server,
        &handle,
        Arc::new(sink),
        Arc::new(AtomicU64::new(0)),
    )
    .await;
    handle
        .with(|j| {
            let commands = [
                Command::DeployProcess(waiting()),
                Command::create_instance("waiting"),
            ];
            for (index, command) in (1..).zip(commands) {
                j.begin_raft_entry();
                let _ = j.apply_command_at(command, 0).expect("applies");
                let _ = j.commit_raft_entry(index, String::new()).expect("commits");
            }
        })
        .await;
    // The second fence is a later batch: the first is then fully handled.
    projected(&handle).await;
    projected(&handle).await;
    let kept = || handle.with(|j| j.engine().state().ended_elements.len());
    assert!(!target.held.lock().unwrap().is_empty(), "queued");
    assert!(kept().await > 0, "queued is not delivered");

    let held = std::mem::take(&mut *target.held.lock().unwrap());
    held.into_iter().for_each(remote_sink::Ack::ack);
    assert_eq!(kept().await, 0, "delivered");
}

/// The `nanobpm_active_backlog` a scrape of `server` returns.
async fn scraped_backlog(server: &ServerImpl) -> usize {
    crate::metrics_body(server)
        .await
        .lines()
        .find_map(|l| l.strip_prefix("nanobpm_active_backlog "))
        .expect("/metrics exposes nanobpm_active_backlog")
        .trim()
        .parse()
        .expect("an integer gauge")
}

/// #4500: a scrape reports the backlog as it is now. It used to return the
/// 1 Hz monitor tick's copy, so the gauge appeared to rise up to a second
/// after the last create had been counted, with nothing created or completed.
/// No monitor runs here: only the scrape itself can read the counter.
#[tokio::test]
async fn a_scrape_reports_the_live_active_backlog() {
    let server = crate::subscription_placement_tests::single_node_multi_partition();
    let handle = server.engine_handle_for(PARTITION).expect("hosted");
    assert_eq!(scraped_backlog(&server).await, 0);

    let (_, cancelled) = handle.with(shared_prefix).await;
    projected(&handle).await;
    assert_eq!(scraped_backlog(&server).await, 2);

    handle.with(move |j| cancel(j, cancelled)).await;
    projected(&handle).await;
    assert_eq!(scraped_backlog(&server).await, 1);
}

/// #4603 (review): the exporter of an owned partition records missing history
/// only for a snapshot that skipped entries, not for one that adds blank ones.
#[tokio::test]
async fn an_owned_store_misses_history_only_after_a_snapshot_that_skipped_entries() {
    let server = crate::subscription_placement_tests::single_node_multi_partition();
    let handle = server.engine_handle_for(PARTITION).expect("hosted");
    let store = Arc::new(ReadStore::open(None).expect("a store"));
    rewire_exporter(&server, &handle, store.clone(), Arc::default()).await;
    handle
        .with(|j| {
            j.begin_raft_entry();
            j.apply_command(Command::DeployProcess(waiting())).is_ok()
                && j.commit_raft_entry(10, String::new()).is_ok()
        })
        .await
        .then_some(())
        .expect("entry 10 commits");
    for (index, state, incomplete) in [(11, r#"{"journaled_index":10}"#, false), (12, "{}", true)] {
        handle
            .with(move |j| {
                let mut snapshot = j.engine_snapshot();
                snapshot.raft_applied = Some((index, state.to_string()));
                j.adopt_snapshot_as_base(snapshot, None)
            })
            .await
            .expect("install the snapshot");
        projected(&handle).await;
        let recorded = store.history_incomplete().expect("reads");
        assert_eq!(recorded, incomplete, "a snapshot at entry {index}");
    }
}
