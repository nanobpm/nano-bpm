//! #3960: lifecycle validation of the scoped orphan sweep (#3915) on a
//! multi-partition node, driving the real boot-settle and sweep entrypoints
//! (`settle_raft_orphan_reconcile`, `reconcile_orphans_once`) against the
//! real read model and engine actors through a clustered restart, a delayed
//! member recovery and a receiver rebuild in flight during the sweep.
//!
//! Invariants: an instance the engine still runs is never left retired as
//! `Completed`, and a genuinely completed instance is never reactivated.

use nanobpmn_engine_core::ProcessInstanceState as S;

use super::*;

async fn eventually(what: &str, mut ok: impl FnMut() -> bool) {
    for _ in 0..3000 {
        if ok() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for: {what}");
}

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

fn instant() -> ProcessDefinition {
    ProcessBuilder::new("instant")
        .start_event("s")
        .end_event("e")
        .connect("s", "e")
        .build()
        .expect("valid process")
}

fn state(server: &ServerImpl, key: Key) -> Option<S> {
    server.store.process_instance(key).map(|r| r.state)
}

/// Retires `key`'s Active row as `Completed` with an empty live set: the
/// pre-#3915 defect (a sweep judging a partition it never collected).
fn wrongly_retire(server: &ServerImpl, key: Key) {
    let candidates = server.store.orphan_suspects(&|k| k == key);
    let scope = std::collections::BTreeSet::from([nanobpmn_engine_core::partition_of(key)]);
    let n = server.store.reconcile_orphaned_active_scoped(
        &candidates,
        &std::collections::BTreeSet::new(),
        &scope,
        &|_| (),
    );
    assert_eq!(n, 1, "the running instance is wrongly retired");
    assert_eq!(state(server, key), Some(S::Completed));
}

#[tokio::test]
async fn running_instances_survive_restart_delayed_recovery_and_rebuild_and_completions_stay_completed()
 {
    let server = crate::subscription_placement_tests::single_node_multi_partition();
    // A clustered restart: Raft bootstrap has not hosted every member yet,
    // so the sweep is not authoritative (as at boot with Raft enabled).
    server
        .orphan_sweep_authoritative
        .store(false, Ordering::Relaxed);

    let mut names = std::collections::HashMap::new();
    names.insert("waiting".to_string(), "waiting.bpmn".to_string());
    names.insert("instant".to_string(), "instant.bpmn".to_string());
    server
        .deploy_resources_locally(
            vec![waiting(), instant()],
            &names,
            Vec::new(),
            &std::collections::HashMap::new(),
            "<default>",
        )
        .await
        .expect("deploy succeeds");

    let mut running: std::collections::BTreeMap<u64, Vec<Key>> = Default::default();
    let mut completed = Vec::new();
    // One type at a time, so round-robin placement puts both running and
    // genuinely completed instances on every partition (a mixed shard is the
    // one whose repair could wrongly reactivate a Completed row).
    for (id, out) in [("waiting", true), ("instant", false)] {
        for _ in 0..16 {
            let key = server
                .create_for_stream(Some(id.into()), None, std::collections::BTreeMap::new())
                .await
                .expect("create the instance")
                .0;
            if out {
                running
                    .entry(nanobpmn_engine_core::partition_of(key))
                    .or_default()
                    .push(key);
            } else {
                completed.push(key);
            }
        }
    }
    // Two partitions holding running instances: `p0` stays hosted, `p1`
    // goes through a receiver rebuild.
    let mut parts = running.keys().copied();
    let (Some(p0), Some(p1)) = (parts.next(), parts.next()) else {
        panic!("running instances span two partitions: {running:?}");
    };
    let (r0, r1) = (running[&p0][0], running[&p1][0]);
    for p in [p0, p1] {
        assert!(
            completed
                .iter()
                .any(|&k| nanobpmn_engine_core::partition_of(k) == p),
            "partition {p} also holds a genuinely completed instance"
        );
    }
    let all_running: Vec<Key> = running.values().flatten().copied().collect();
    for &k in &all_running {
        eventually("running instance projects Active", || {
            state(&server, k) == Some(S::Active)
        })
        .await;
    }
    for &k in &completed {
        eventually("instant instance projects Completed", || {
            state(&server, k) == Some(S::Completed)
        })
        .await;
    }

    // Rows an earlier sweep wrongly retired while their instances still run.
    wrongly_retire(&server, r0);
    wrongly_retire(&server, r1);

    // Before bootstrap settles, the sweep judges nothing.
    assert_eq!(server.reconcile_orphans_once().await, 0);
    assert_eq!(state(&server, r0), Some(S::Completed), "no repair yet");

    // A receiver rebuild is in flight on the rebuilding partition (its engine lifecycle
    // held exclusive) when bootstrap settles: the rebuilding partition's recovery is
    // delayed, so it stays repair-pending and out of the sweep.
    let rebuild = server
        .engine_handle_for(p1)
        .expect("p1 is hosted")
        .lifecycle_exclusive()
        .await;
    server.settle_raft_orphan_reconcile().await;
    assert_eq!(
        state(&server, r0),
        Some(S::Active),
        "the hosted partition's wrongly retired running instance is restored"
    );
    assert_eq!(
        state(&server, r1),
        Some(S::Completed),
        "the partition mid-rebuild is not repaired before it is hosted"
    );
    assert!(
        server
            .raft_repair_pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&p1)
    );
    // The sweep runs during the rebuild: nothing running is retired.
    assert_eq!(server.reconcile_orphans_once().await, 0);
    for &k in &all_running {
        if k != r1 {
            assert_eq!(state(&server, k), Some(S::Active), "running {k} retired");
        }
    }

    // The rebuild completes: the next sweep repairs the rebuilding partition first.
    drop(rebuild);
    assert_eq!(server.reconcile_orphans_once().await, 0);
    assert!(
        server
            .raft_repair_pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty()
    );
    for &k in &all_running {
        assert_eq!(state(&server, k), Some(S::Active), "running {k} not Active");
    }
    for &k in &completed {
        assert_eq!(
            state(&server, k),
            Some(S::Completed),
            "completed {k} was reactivated"
        );
    }
}

/// #4988: while the sweep waits for the read model, first for the shared
/// connection to read its suspects and then for the write lock to retire them,
/// the runtime's only worker keeps running other tasks. In both phases the
/// blocking pool has no thread left to take that worker over.
///
/// The server has no exporter or maintenance thread, so the only caller that
/// can wait for the shard's locks is the sweep.
#[test]
fn a_sweep_waiting_for_the_read_model_stops_no_other_task() {
    use std::sync::mpsc::channel;
    use std::time::Duration;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let server = rt
        .block_on(rt.spawn(async {
            // Not `build_server`, which starts those threads.
            let server = ServerImpl::new(
                vec![Journal::in_memory()],
                Arc::new(ReadModel::in_memory_partitions(&[0])),
                cluster::Topology::single(1),
            );
            assert_eq!(server.reconcile_orphans_once().await, 0);
            server
        }))
        .unwrap();
    let (probe, uses_read_model) = channel();
    *server.sweep_uses_read_model_for_test.lock().unwrap() = Some(probe);
    // Only from here on would a wait for the read model show on the worker.
    let sweep_reaches_read_model = || {
        uses_read_model
            .recv_timeout(Duration::from_secs(30))
            .is_ok()
    };
    let shard = server.store.shard_for_partition(0).unwrap();
    let (write, connection) = (shard.hold_write_lock(), shard.hold_connection());

    // Queues a job that keeps the pool's only thread until `free` is dropped,
    // and reports when it has started.
    let fill_pool = || {
        let (free, busy) = channel::<()>();
        let (started, has_started) = channel();
        rt.spawn_blocking(move || {
            let _ = started.send(());
            let _ = busy.recv();
        });
        (free, has_started)
    };
    // Whether the worker runs other tasks, and the sweep waits for no lock on
    // it: with the pool full, that wait could only be on the worker.
    let worker_is_free = || {
        let responsive = (0..100).all(|_| {
            let (ran, other) = channel();
            rt.spawn(async move { ran.send(()) });
            std::thread::sleep(Duration::from_millis(5));
            other.recv_timeout(Duration::from_secs(10)).is_ok()
        });
        responsive && shard.lock_waiters() == 0
    };
    let sweep_waits = || {
        let started = std::time::Instant::now();
        while shard.lock_waiters() == 0 && started.elapsed().as_secs() < 30 {
            std::thread::yield_now();
        }
        shard.lock_waiters() > 0
    };

    let (free, has_started) = fill_pool();
    let pool_full = has_started.recv_timeout(Duration::from_secs(30)).is_ok();
    let sweep = rt.spawn({
        let server = server.clone();
        async move { server.reconcile_orphans_once().await }
    });
    let read_reached = sweep_reaches_read_model();
    let free_while_reading = pool_full && worker_is_free();
    drop(free);
    let read_waited = sweep_waits();

    // The next job in the pool's queue fills it again as soon as the suspects
    // are read, so before the sweep can queue their retirement.
    let (free, has_started) = fill_pool();
    drop(connection);
    let pool_full = has_started.recv_timeout(Duration::from_secs(30)).is_ok();
    let retire_reached = sweep_reaches_read_model();
    let free_while_retiring = pool_full && worker_is_free();
    drop(free);
    let retire_waited = sweep_waits();

    drop(write);
    assert_eq!(rt.block_on(sweep).unwrap(), 0);
    assert!(
        read_reached && retire_reached,
        "the sweep did not reach the read model with the pool full"
    );
    assert!(
        free_while_reading,
        "reading the suspects blocked the worker"
    );
    assert!(read_waited, "the sweep never waited for the connection");
    assert!(
        free_while_retiring,
        "retiring the orphans blocked the worker"
    );
    assert!(retire_waited, "the sweep never waited for the write lock");
}
