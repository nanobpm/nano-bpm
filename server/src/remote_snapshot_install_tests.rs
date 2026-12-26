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

#[tokio::test]
async fn instances_adopted_from_a_snapshot_install_are_in_the_active_backlog() {
    let server = crate::subscription_placement_tests::single_node_multi_partition();
    let handle = server.engine_handle_for(PARTITION).expect("hosted");

    // Rewire the partition's exporter to a remote-only sink, as `build_server`
    // does under NANOBPMN_READ_EXPORTER=remote.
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
    let (tx, rx) = mpsc::channel::<ExportBatch>();
    let gauge = queued.clone();
    handle.with(move |j| j.set_exporter(tx, gauge)).await;
    spawn_exporter(
        PARTITION,
        Vec::new(),
        Vec::new(),
        false,
        rx,
        Arc::new(sink),
        queued,
        ShardRetention::Off,
        server.engine.clone(),
        server.instances_changed.clone(),
        server.inflight.clone(),
        None,
        server.activity.clone(),
        None,
        Default::default(),
        0,
        None,
        None,
        #[cfg(feature = "console")]
        server.trace_store.clone(),
    );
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
