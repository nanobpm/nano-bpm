//! #5177: a dropped server gives back what it started. Each engine thread
//! owns its journal, each exporter thread its read-model shard: if either
//! outlives the server, so do its whole engine and database.

use std::sync::Weak;

use super::*;

const PARTITIONS: u64 = 3;

/// What outlives a dropped server only through a leak.
struct Started<T> {
    engines: Vec<Arc<crate::deepthi::ActorStats>>,
    shards: Vec<Weak<ReadStore>>,
    model: Weak<ReadModel>,
    maintenance: Weak<T>,
}

fn started_by(server: &ServerImpl) -> Started<impl Sized + use<>> {
    Started {
        engines: (server.engine.all().iter())
            .map(|h| Arc::clone(h.stats()))
            .collect(),
        shards: (server.store.shards().iter())
            .map(|(_, shard)| Arc::downgrade(shard))
            .collect(),
        model: Arc::downgrade(&server.store),
        maintenance: server.maintenance.threads(),
    }
}

impl<T> Started<T> {
    /// What is still held, by name.
    fn held(&self) -> Vec<String> {
        let engines = (self.engines.iter())
            .filter(|s| s.alive.load(Ordering::Relaxed))
            .map(|s| format!("engine thread {}", s.partition));
        // An exporter thread holds its shard until it ends.
        let shards = (self.shards.iter().enumerate())
            .filter(|(_, s)| s.strong_count() > 0)
            .map(|(i, _)| format!("exporter or shard {i}"));
        let model = (self.model.strong_count() > 0).then(|| "read model".to_string());
        let maintenance =
            (self.maintenance.strong_count() > 0).then(|| "maintenance threads".to_string());
        (engines.chain(shards).chain(model).chain(maintenance)).collect()
    }

    async fn assert_released(self) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while !self.held().is_empty() {
            assert!(
                std::time::Instant::now() < deadline,
                "the dropped server still holds {:?}",
                self.held()
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }
}

fn server() -> ServerImpl {
    let journals = (0..PARTITIONS).map(Journal::in_memory_partition).collect();
    build_server_in_memory(journals, cluster::Topology::single(PARTITIONS))
}

#[tokio::test]
async fn an_unused_server_releases_its_threads_and_stores() {
    let server = server();
    let started = started_by(&server);
    assert_eq!(started.engines.len(), PARTITIONS as usize);
    assert_eq!(started.shards.len(), PARTITIONS as usize);
    drop(server);
    started.assert_released().await;
}

/// The layout group reaches the partitions through the server, which holds the
/// group: neither may keep the other. The same for a node that only asks the
/// others for their layout.
#[tokio::test]
async fn a_clustered_server_releases_its_threads_and_stores() {
    let dir = tempfile::tempdir().expect("a data directory");
    let first = layout_group::tests::first_start(dir.path());
    for start in [Some(first), None] {
        let has_group = start.is_some();
        let topology = cluster::Topology::genesis(cluster::ClusterSettings {
            node_id: 1,
            peers: (1..=3).map(|p| format!("http://127.0.0.1:{p}")).collect(),
            num_partitions: PARTITIONS,
            replication_factor: 2,
            observers: vec![2],
        });
        let owned = (0..PARTITIONS).filter(|p| topology.owner_of(*p) == topology.node_id);
        let journals = owned.map(Journal::in_memory_partition).collect();
        let server = build_server_in_memory(journals, topology);
        let started = started_by(&server);
        server.start_layout_group(start);
        assert_eq!(server.layout_group.get().is_some(), has_group);
        assert_eq!(server.origin_watch.get().is_some(), !has_group);
        // The task runs, and waits for the other members.
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        drop(server);
        started.assert_released().await;
    }
}

/// The exporter hands work back to the engines (eviction), so it must be able
/// to reach them without keeping them running.
#[tokio::test]
async fn a_server_that_exported_events_releases_its_threads_and_stores() {
    let server = server();
    let started = started_by(&server);
    let mut fences = Vec::new();
    for engine in server.engine.all() {
        let fence = engine.with(|journal| {
            let (events, commit) = journal
                .apply_command(Command::create_instance("demo"))
                .expect("create");
            commit.detach();
            let key = (events.iter())
                .find_map(|e| match e {
                    Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
                    _ => None,
                })
                .expect("an instance");
            (journal.apply_command(Command::cancel_instance_including_suspended(key)))
                .expect("cancel")
                .1
                .detach();
            (key, journal.projection_fence().expect("an exporter"))
        });
        fences.push(fence.await);
    }
    for (engine, (key, fence)) in server.engine.all().iter().zip(fences) {
        fence.await.expect("projected");
        // The exporter reached the engine: it evicted the ended instance.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while engine.with(move |j| j.instance(key).is_some()).await {
            assert!(std::time::Instant::now() < deadline, "{key} not evicted");
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }
    drop(server);
    started.assert_released().await;
}

/// The tombstone sweeper runs only with a directory archive, so the servers
/// above have none. It waits an hour between sweeps: it must neither hold the
/// read model nor sleep on meanwhile.
#[tokio::test]
async fn a_server_with_an_archive_directory_releases_its_tombstone_sweeper() {
    const DELETED: u64 = 7;
    let archive = tempfile::tempdir().expect("an archive directory");
    let server = server();
    let started = started_by(&server);
    let (_, shard) = server.store.shards().remove(0);
    assert!((shard.bind_instance_history_deletion_coverage_archive(1)).expect("bind the archive"));
    (shard.export(&[&Event::ProcessInstanceHistoryDeleted {
        instance_key: DELETED,
    }]))
    .expect("export the deletion");
    let deleted = || (shard.try_is_instance_history_deleted(DELETED)).expect("read the tombstone");
    assert!(deleted());
    let holders = Arc::strong_count(&server.store);
    spawn_tombstone_sweeper(
        &server.store,
        archive.path().to_path_buf(),
        0,
        server.maintenance.pause(),
    );
    // The first sweep drops the tombstone, which no archive segment covers.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while deleted() {
        assert!(std::time::Instant::now() < deadline, "no sweep ran");
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    while Arc::strong_count(&server.store) > holders {
        assert!(
            std::time::Instant::now() < deadline,
            "the sweeper holds the read model between sweeps"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    drop(shard);
    drop(server);
    started.assert_released().await;
}

/// A Raft member keeps its engine, and that the exporter and its shard. The
/// history thread ends with the shard, so neither it nor the thread that opens
/// its archive may hold the members. The tasks of the Raft member end with the
/// runtime, threads do not.
#[test]
fn a_raft_server_releases_its_stores_while_its_archive_cannot_open() {
    let runtime = tokio::runtime::Runtime::new().expect("a runtime");
    let dir = tempfile::tempdir().expect("a directory");
    // No directory can be made where a file is.
    let target = dir.path().join("archive");
    std::fs::write(&target, "in the way").expect("a file");
    let started = runtime.block_on(async {
        let (server, _) = falcon::undelivered_tests::raft_node_with_a_job().await;
        let started = started_by(&server);
        let (pid, shard) = server.store.shards().remove(0);
        let open = split_history_tasks::archive_opener(
            &shard,
            pid,
            ArchiveTarget::Dir(target),
            Arc::new(split_history_tasks::leadership_check(&server, pid)),
        );
        split_history_tasks::spawn_worker(shard, pid, Some(open)).expect("the history thread");
        started
    });
    drop(runtime);
    let checker = tokio::runtime::Runtime::new().expect("a runtime");
    checker.block_on(started.assert_released());
}
