//! #3404: the P3 interim log-retention window, end to end on an in-process
//! openraft group. The pure `log_retention` tests check the formula; these
//! check what openraft actually does with the config the partition builds:
//! no purge below the batch threshold, the real purge point, a follower whose
//! next entry is the first retained one catching up by log, and a follower
//! behind the purge point falling back to a snapshot install.

use super::*;
use crate::raft_net::LocalCluster;

/// A partition id no other test uses, so the per-partition retention override
/// cannot leak into a concurrently running test.
const PID: u64 = 3404;
/// `keep + retain`: the retained in-snapshot window.
const KEEP: u64 = 2;
const RETAIN: u64 = 10;
const WINDOW: u64 = KEEP + RETAIN;
/// openraft purges only once this many entries are eligible.
const BATCH: u64 = 8;

/// Clears the override even when the test panics.
struct RetentionOverride;

impl Drop for RetentionOverride {
    fn drop(&mut self) {
        set_test_log_retention(PID, None);
    }
}

fn metrics(p: &RaftPartition) -> openraft::RaftMetrics<RaftConfig> {
    p.raft.metrics().borrow_watched().clone()
}

fn last_log(p: &RaftPartition) -> u64 {
    metrics(p).last_log_index.unwrap_or(0)
}

fn purged(p: &RaftPartition) -> Option<u64> {
    metrics(p).purged.map(|l| l.index)
}

async fn boot(
    node: NodeId,
    dir: &std::path::Path,
    transport: &Arc<dyn RaftTransport>,
    cluster: &LocalCluster,
    evict_eligible: bool,
) -> RaftPartition {
    let part = RaftPartition::bootstrap_member(
        node,
        PID,
        DeepthiHandle::spawn(Journal::in_memory_partition(PID), PID, None),
        transport.clone(),
        Some(dir.to_path_buf()),
        evict_eligible,
    )
    .await
    .expect("boot member");
    cluster.register(PID, node, part.raft.clone());
    part
}

/// Grows the leader's log to `target` exactly. The starting index is read from
/// the Raft core (its committed index: every earlier proposal has returned, so
/// nothing is in flight), not from metrics, which can trail a returned
/// `propose`; a fixed number of proposals is submitted, then the metrics are
/// awaited (#3404 review).
async fn grow_to(leader: &RaftPartition, target: u64) {
    let start = leader
        .raft
        .with_raft_state(|st| st.local_committed().map(|l| l.index).unwrap_or(0))
        .await
        .expect("read raft state");
    assert!(start <= target, "log at {start} is already past {target}");
    for _ in start..target {
        leader
            .propose(deploy_command(), 2_000)
            .await
            .expect("propose");
    }
    assert!(
        wait_until(5_000, || last_log(leader) == target).await,
        "one entry per proposal: log at {}, want {target}",
        last_log(leader)
    );
}

/// Snapshots the leader at its applied index `at` and waits for it.
async fn snapshot_at(leader: &RaftPartition, at: u64) {
    assert!(
        wait_until(5_000, || metrics(leader).last_applied.map(|l| l.index)
            == Some(at))
        .await,
        "applied {at}"
    );
    leader
        .raft
        .trigger()
        .snapshot()
        .await
        .expect("trigger snapshot");
    assert!(
        wait_until(5_000, || metrics(leader).snapshot.map(|l| l.index)
            == Some(at))
        .await,
        "snapshot at {at}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_retention_window_purges_in_batches_and_serves_a_follower_at_its_boundary() {
    set_test_log_retention(PID, Some(log_retention(KEEP, RETAIN, Some(BATCH))));
    let _reset = RetentionOverride;
    let dirs: Vec<_> = (0..3)
        .map(|n| unique_log_dir(&format!("3404-retention-{n}")))
        .collect();
    let cluster = LocalCluster::default();
    let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());

    let leader = boot(0, &dirs[0], &transport, &cluster, false).await;
    let mut members = BTreeMap::new();
    members.insert(0, BasicNode::new("local-0"));
    leader.initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || metrics(&leader).current_leader == Some(0)).await,
        "leader elected"
    );
    let lagging = [
        boot(1, &dirs[1], &transport, &cluster, true).await,
        boot(2, &dirs[2], &transport, &cluster, true).await,
    ];
    for (i, _) in lagging.iter().enumerate() {
        let id = i as u64 + 1;
        leader
            .add_learner(id, BasicNode::new(format!("local-{id}")))
            .await
            .expect("add learner");
    }

    // Both learners hold the log through `stop_at`, then go down.
    let stop_at: u64 = 10;
    grow_to(&leader, stop_at).await;
    for l in &lagging {
        assert!(
            wait_until(10_000, || last_log(l) == stop_at).await,
            "learner replicated through {stop_at}"
        );
    }
    for l in lagging {
        l.raft.shutdown().await.ok();
    }

    // 1. Below the batch threshold: a snapshot at 18 leaves 18 + 1 - 12 = 7
    //    eligible entries, fewer than the batch of 8, so nothing is purged.
    let below = BATCH - 1 + WINDOW - 1;
    assert!(below > stop_at);
    assert_eq!(below + 1 - WINDOW, BATCH - 1);
    grow_to(&leader, below).await;
    snapshot_at(&leader, below).await;
    assert!(
        !wait_until(1_000, || purged(&leader).is_some()).await,
        "no purge below the batch threshold"
    );

    // 2. The purge point: a snapshot at `stop_at + WINDOW` purges exactly
    //    through `stop_at`, so a learner whose log ends there needs the
    //    first retained entry next.
    let boundary = stop_at + WINDOW;
    grow_to(&leader, boundary).await;
    snapshot_at(&leader, boundary).await;
    assert!(
        wait_until(10_000, || purged(&leader) == Some(stop_at)).await,
        "purged through {stop_at}, got {:?}",
        purged(&leader)
    );

    // 3. Log catch-up at the retained boundary: learner 1 restarts with its
    //    log ending at the purge point and streams the retained tail. It
    //    never installs a snapshot.
    let caught_up = boot(1, &dirs[1], &transport, &cluster, true).await;
    assert!(
        wait_until(15_000, || last_log(&caught_up) == boundary).await,
        "the learner at the boundary catches up by log"
    );
    assert_eq!(
        metrics(&caught_up).snapshot,
        None,
        "a learner within the window must not install a snapshot"
    );

    // 4. Snapshot fallback: purge past learner 2's log (a second full batch),
    //    then restart it; its next entry is purged, so it installs a snapshot.
    let past = boundary + BATCH; // purge_end = past + 1 - WINDOW = stop_at + 1 + BATCH
    grow_to(&leader, past).await;
    snapshot_at(&leader, past).await;
    assert!(
        wait_until(10_000, || purged(&leader) == Some(past - WINDOW)).await,
        "purged through {}, got {:?}",
        past - WINDOW,
        purged(&leader)
    );
    assert!(past - WINDOW > stop_at);
    let behind = boot(2, &dirs[2], &transport, &cluster, true).await;
    assert!(
        wait_until(15_000, || metrics(&behind)
            .snapshot
            .is_some_and(|s| s.index >= past))
        .await,
        "a learner behind the purge point falls back to a snapshot install"
    );
    assert!(wait_until(10_000, || last_log(&behind) == past).await);

    for p in [leader, caught_up, behind] {
        p.raft.shutdown().await.ok();
    }
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}
