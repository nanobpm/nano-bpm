//! #3404: the log-retention windows, end to end on an in-process
//! openraft group. The pure `log_retention` tests check the formula; these
//! check what openraft actually does with the config the partition builds:
//! no purge below the batch threshold, the real purge point, a follower whose
//! next entry is the first retained one catching up by log, and a follower
//! behind the purge point falling back to a snapshot install.

use std::sync::atomic::{AtomicU64, Ordering};

use super::*;
use crate::raft_net::{BoxFuture, LocalCluster, RaftRpcRequest, RaftRpcResponse, TransportError};

/// A partition id no other test uses, so the per-partition retention override
/// cannot leak into a concurrently running test.
const PID: u64 = 3404;
/// `keep + retain`: the retained in-snapshot window.
const KEEP: u64 = 2;
const RETAIN: u64 = 10;
const WINDOW: u64 = KEEP + RETAIN;
/// openraft purges only once this many entries are eligible.
const BATCH: u64 = 8;

/// Delays and loses the first answer to an append that carries entry `at` to
/// learner 1, and every answer to an empty append there: the learner holds the
/// entry well before the leader knows. Counts the snapshots sent to learner 1.
struct LateAck {
    cluster: LocalCluster,
    at: u64,
    lost: AtomicU64,
    snapshots: AtomicU64,
}

impl RaftTransport for LateAck {
    fn send<'a>(
        &'a self,
        target: NodeId,
        partition: u64,
        req: RaftRpcRequest,
    ) -> BoxFuture<'a, Result<RaftRpcResponse, TransportError>> {
        let (mut empty, mut carries) = (false, false);
        if target == 1 {
            match &req {
                RaftRpcRequest::AppendEntries(r) => {
                    empty = r.entries.is_empty();
                    carries = r.entries.iter().any(|e| e.log_id.index == self.at);
                }
                RaftRpcRequest::InstallSnapshot(_) => {
                    self.snapshots.fetch_add(1, Ordering::SeqCst);
                }
                _ => {}
            }
        }
        Box::pin(async move {
            let answer = self.cluster.send(target, partition, req).await;
            let first = carries && self.lost.fetch_add(1, Ordering::SeqCst) == 0;
            if first {
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
            if first || empty {
                return Err(TransportError("the answer was lost".into()));
            }
            answer
        })
    }
}

/// Clears the override even when the test panics.
struct RetentionOverride(u64);

impl Drop for RetentionOverride {
    fn drop(&mut self) {
        set_test_log_retention(self.0, None);
    }
}

fn metrics(p: &RaftPartition) -> openraft::RaftMetrics<RaftConfig> {
    p.raft.metrics().borrow_watched().clone()
}

fn last_log(p: &RaftPartition) -> u64 {
    metrics(p).last_log_index.unwrap_or(0)
}

/// Whether the leader knows that every target holds its log through `at`.
fn level_at(leader: &RaftPartition, at: u64) -> bool {
    metrics(leader)
        .replication
        .is_some_and(|r| r.values().all(|m| m.as_ref().map(|l| l.index) == Some(at)))
}

fn purged(p: &RaftPartition) -> Option<u64> {
    metrics(p).purged.map(|l| l.index)
}

async fn boot(
    node: NodeId,
    dir: &std::path::Path,
    transport: &Arc<dyn RaftTransport>,
    cluster: &LocalCluster,
) -> RaftPartition {
    boot_as(PID, node, dir, transport, cluster).await
}

async fn boot_as(
    pid: u64,
    node: NodeId,
    dir: &std::path::Path,
    transport: &Arc<dyn RaftTransport>,
    cluster: &LocalCluster,
) -> RaftPartition {
    let part = RaftPartition::bootstrap_member(
        node,
        pid,
        DeepthiHandle::spawn(Journal::in_memory_partition(pid), pid, None),
        transport.clone(),
        Some(dir.to_path_buf()),
    )
    .await
    .expect("boot member");
    cluster.register(pid, node, part.raft.clone());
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
    set_test_log_retention(PID, Some(log_retention(WINDOW, 0, Some(BATCH))));
    let _reset = RetentionOverride(PID);
    let dirs: Vec<_> = (0..3)
        .map(|n| unique_log_dir(&format!("3404-retention-{n}")))
        .collect();
    let cluster = LocalCluster::default();
    let stop_at: u64 = 10;
    let late_ack = Arc::new(LateAck {
        cluster: cluster.clone(),
        at: stop_at,
        lost: AtomicU64::new(0),
        snapshots: AtomicU64::new(0),
    });
    let transport: Arc<dyn RaftTransport> = late_ack.clone();

    let leader = boot(0, &dirs[0], &transport, &cluster).await;
    let mut members = BTreeMap::new();
    members.insert(0, BasicNode::new("local-0"));
    leader.initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || metrics(&leader).current_leader == Some(0)).await,
        "leader elected"
    );
    let lagging = [
        boot(1, &dirs[1], &transport, &cluster).await,
        boot(2, &dirs[2], &transport, &cluster).await,
    ];
    for (i, _) in lagging.iter().enumerate() {
        let id = i as u64 + 1;
        leader
            .add_learner(id, BasicNode::new(format!("local-{id}")))
            .await
            .expect("add learner");
    }

    // Both learners hold the log through `stop_at`, then go down.
    grow_to(&leader, stop_at - 1).await;
    assert!(
        wait_until(10_000, || level_at(&leader, stop_at - 1)).await,
        "level at {}",
        stop_at - 1
    );
    grow_to(&leader, stop_at).await;
    for l in &lagging {
        assert!(
            wait_until(10_000, || last_log(l) == stop_at).await,
            "learner replicated through {stop_at}"
        );
    }
    // The leader must know it too. It counts a learner whose answer it never
    // got as behind the purge point below, and rightly sends it a snapshot.
    assert!(
        wait_until(10_000, || level_at(&leader, stop_at)).await,
        "the leader knows that the learners hold {stop_at}"
    );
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
    let caught_up = boot(1, &dirs[1], &transport, &cluster).await;
    assert!(
        wait_until(15_000, || last_log(&caught_up) == boundary).await,
        "the learner at the boundary catches up by log"
    );
    // Counted on the wire: the learner's metrics show an installed snapshot only
    // some time after its log index.
    assert_eq!(
        late_ack.snapshots.load(Ordering::SeqCst),
        0,
        "a learner within the window must not be sent a snapshot"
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
    let behind = boot(2, &dirs[2], &transport, &cluster).await;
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

/// Its own partition id, so its override cannot reach the test above.
const CONDITIONAL_PID: u64 = 3_405;

/// The long tail is kept only while a replication target needs it (#3404): with
/// every target level, a snapshot purges down to `keep`, far below the lagging
/// window. While a target is down the tail stays, so the target streams it on
/// return, and the next snapshot releases it. The config-only interim kept the
/// whole window at all times, about 3 GB per partition replica under load.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_lagging_tail_is_kept_only_while_a_target_is_behind() {
    const LONG: u64 = 30;
    set_test_log_retention(CONDITIONAL_PID, Some(log_retention(KEEP, LONG, None)));
    let _reset = RetentionOverride(CONDITIONAL_PID);
    let dirs: Vec<_> = (0..2)
        .map(|n| unique_log_dir(&format!("3404-conditional-{n}")))
        .collect();
    let cluster = LocalCluster::default();
    let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
    let leader = boot_as(CONDITIONAL_PID, 0, &dirs[0], &transport, &cluster).await;
    let mut members = BTreeMap::new();
    members.insert(0, BasicNode::new("local-0"));
    leader.initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || metrics(&leader).current_leader == Some(0)).await,
        "leader elected"
    );
    let learner = boot_as(CONDITIONAL_PID, 1, &dirs[1], &transport, &cluster).await;
    leader
        .add_learner(1, BasicNode::new("local-1"))
        .await
        .expect("add learner");

    // 1. Every target is level: only `keep` entries stay below the snapshot.
    grow_to(&leader, 20).await;
    assert!(
        wait_until(10_000, || level_at(&leader, 20)).await,
        "learner level"
    );
    snapshot_at(&leader, 20).await;
    assert!(
        wait_until(5_000, || purged(&leader) == Some(20 - KEEP)).await,
        "a level group keeps only {KEEP} entries: purged {:?}",
        purged(&leader)
    );

    // 2. A follower or learner has no targets: it keeps only `keep` too.
    snapshot_at(&learner, 20).await;
    assert!(
        wait_until(5_000, || purged(&learner) == Some(20 - KEEP)).await,
        "a learner keeps only {KEEP} entries: purged {:?}",
        purged(&learner)
    );

    // 3. The target is down: nothing it still needs is purged.
    learner.raft.shutdown().await.ok();
    grow_to(&leader, 40).await;
    snapshot_at(&leader, 40).await;
    assert!(
        wait_until(5_000, || purged(&leader) == Some(20)).await,
        "purged up to what the target holds: {:?}",
        purged(&leader)
    );
    assert!(
        !wait_until(1_000, || purged(&leader) > Some(20)).await,
        "the tail the target needs stays"
    );

    // 4. It returns, streams the tail, and the next snapshot releases it.
    let back = boot_as(CONDITIONAL_PID, 1, &dirs[1], &transport, &cluster).await;
    assert!(
        wait_until(15_000, || level_at(&leader, 40)).await,
        "caught up"
    );
    assert_eq!(
        metrics(&back).snapshot.map(|s| s.index),
        Some(20),
        "it caught up by log, without installing the snapshot at 40"
    );
    grow_to(&leader, 41).await;
    assert!(
        wait_until(10_000, || level_at(&leader, 41)).await,
        "level again"
    );
    snapshot_at(&leader, 41).await;
    assert!(
        wait_until(5_000, || purged(&leader) == Some(41 - KEEP)).await,
        "the tail is released once the target is level: {:?}",
        purged(&leader)
    );

    // 5. A target that stays down pins the tail only up to the hard cap.
    back.raft.shutdown().await.ok();
    grow_to(&leader, 81).await;
    snapshot_at(&leader, 81).await;
    let capped = 81 - (KEEP + LONG);
    assert!(
        wait_until(5_000, || purged(&leader) == Some(capped)).await,
        "the cap bounds the tail of a dead target: {:?}",
        purged(&leader)
    );

    leader.raft.shutdown().await.ok();
    for d in dirs {
        let _ = std::fs::remove_dir_all(d);
    }
}
