//! #4797: a deposed leader with writes still waiting catches up by snapshot.
//! The snapshot carries no per-entry result, so a write it covers may or may
//! not have been applied. Its waiter must be told exactly that. It used to wait
//! forever, and the partition's serial proposal batcher with it, or was told
//! "not applied" when the snapshot replaced a later entry.

use std::time::Duration;

use openraft::CommittedLeaderId;
use openraft::error::ClientWriteError;
use openraft::raft::InstallSnapshotRequest;

use super::log_gap::build_snapshot;
use super::*;
use crate::raft_net::LocalCluster;

const ANSWER_BOUND: Duration = Duration::from_secs(10);

/// Member 0 leads a two-voter group whose other voter is gone, so nothing it
/// writes commits any more.
struct DeposedLeader {
    part: Arc<RaftPartition>,
    dir: PathBuf,
    /// Its last log index before any write of the test.
    last: u64,
}

async fn boot(tag: &str) -> DeposedLeader {
    let cluster = LocalCluster::default();
    let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
    let dir = unique_log_dir(tag);
    let mut parts = Vec::new();
    for (id, log_dir) in [(0, Some(dir.clone())), (1, None)] {
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let part = RaftPartition::bootstrap_member(id, 0, engine, transport.clone(), log_dir)
            .await
            .expect("boot member");
        cluster.register(0, id, part.raft.clone());
        parts.push(Arc::new(part));
    }
    let members = (0..2)
        .map(|id| (id, BasicNode::new(format!("local-{id}"))))
        .collect::<BTreeMap<_, _>>();
    parts[0].initialize(members).await.expect("form group");
    let leads = || parts[0].raft.metrics().borrow().current_leader == Some(0);
    assert!(wait_until(5_000, leads).await, "member 0 leads");
    parts[0]
        .propose(deploy_command(), 1_000)
        .await
        .expect("a write commits while both voters are up");
    parts[1]
        .raft
        .shutdown()
        .await
        .expect("stop the other voter");
    let last = last_index(&parts[0]);
    DeposedLeader {
        part: parts.swap_remove(0),
        dir,
        last,
    }
}

fn last_index(part: &RaftPartition) -> u64 {
    part.raft.metrics().borrow().last_log_index.unwrap_or(0)
}

impl DeposedLeader {
    async fn await_last_index(&self, index: u64) {
        let written = || last_index(&self.part) == index;
        assert!(wait_until(5_000, written).await, "entry {index} is written");
    }

    /// Installs a newer leader's snapshot up to `index`.
    async fn install_snapshot(&self, index: u64) {
        let donor_dir = unique_log_dir("4797-donor");
        let upto = LogId::new(CommittedLeaderId::new(50, 1), index);
        let donor = build_snapshot(&donor_dir, upto).await;
        let request = InstallSnapshotRequest {
            vote: Vote::new_committed(50, 1),
            meta: donor.meta().clone(),
            offset: 0,
            data: std::fs::read(donor.path()).expect("snapshot body"),
            done: true,
        };
        let installed = self.part.raft.install_snapshot(request).await;
        installed.expect("install");
        let applied = || self.part.raft.metrics().borrow().last_applied == Some(upto);
        assert!(wait_until(5_000, applied).await, "snapshot installed");
        let _ = std::fs::remove_dir_all(&donor_dir);
    }

    async fn stop(self) {
        self.part.raft.shutdown().await.ok();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Through the batcher: the covered proposal is answered "unknown", neither
/// left waiting nor reported as the retryable "not applied" ([`ProposeError::
/// Leader`]), and the next proposal is no longer stuck behind it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_proposal_a_snapshot_covers_is_answered_as_unknown() {
    let leader = boot("4797-batcher").await;
    let part = Arc::clone(&leader.part);
    let pending = tokio::spawn(async move { part.propose(deploy_command(), 2_000).await });
    leader.await_last_index(leader.last + 1).await;

    leader.install_snapshot(leader.last + 10).await;
    let answer = tokio::time::timeout(ANSWER_BOUND, pending)
        .await
        .expect("the covered proposal is answered")
        .expect("join");
    let error = answer.expect_err("no result is known").to_string();
    assert!(error.contains("outcome is unknown"), "{error}");

    let next = leader.part.propose(deploy_command(), 3_000);
    let next = tokio::time::timeout(ANSWER_BOUND, next)
        .await
        .expect("the batcher is free again");
    assert!(next.is_err(), "member 0 leads no more");
    leader.stop().await;
}

/// The snapshot conflicts with a later local entry, so the local tail is
/// truncated. A write below the conflict may still be part of the snapshot:
/// "not applied" would let its caller send it twice. Only the write above the
/// snapshot is provably lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_truncating_snapshot_does_not_report_covered_writes_as_lost() {
    let leader = boot("4797-conflict").await;
    let mut pending = Vec::new();
    for i in 1..=3 {
        let raft = leader.part.raft.clone();
        pending.push(tokio::spawn(async move {
            raft.client_write(ReplicatedBatch::new(vec![])).await
        }));
        leader.await_last_index(leader.last + i).await;
    }

    leader.install_snapshot(leader.last + 2).await;
    let mut unknown = Vec::new();
    for write in pending {
        let answer = tokio::time::timeout(ANSWER_BOUND, write)
            .await
            .expect("every write is answered")
            .expect("join");
        let error = answer.expect_err("none has a result");
        let error = error.into_api_error().expect("the core still runs");
        unknown.push(!matches!(error, ClientWriteError::ForwardToLeader(_)));
    }
    assert_eq!(unknown, [true, true, false]);
    leader.stop().await;
}
