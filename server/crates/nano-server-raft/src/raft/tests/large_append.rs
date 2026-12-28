//! #4711: a large command must not cost a healthy leader its leadership while
//! one member writes it to its own Raft log. The write is held here in place of
//! a slow disk, for longer than any election timeout.

use std::time::Duration;

use super::*;
use crate::raft_logstore::append_gate;
use crate::raft_net::LocalCluster;

/// Longer than an election timeout after a committed vote (at most the 1 s
/// lease plus 1 s).
const HELD: Duration = Duration::from_secs(5);

struct Group {
    cluster: LocalCluster,
    parts: Vec<Arc<RaftPartition>>,
    dirs: Vec<PathBuf>,
    term: u64,
}

/// A durable three-voter group led by member 0, every member on one lineage.
async fn boot_group(tag: &str) -> Group {
    let cluster = LocalCluster::default();
    let transport: Arc<dyn RaftTransport> = Arc::new(cluster.clone());
    let (mut parts, mut dirs) = (Vec::new(), Vec::new());
    for id in 0..3 {
        let dir = unique_log_dir(&format!("{tag}-{id}"));
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let log_dir = Some(dir.clone());
        let part = RaftPartition::bootstrap_member(id, 0, engine, transport.clone(), log_dir)
            .await
            .expect("boot member");
        cluster.register(0, id, part.raft.clone());
        parts.push(Arc::new(part));
        dirs.push(dir);
    }
    let members = (0..3)
        .map(|id| (id, BasicNode::new(format!("local-{id}"))))
        .collect::<BTreeMap<_, _>>();
    parts[0].initialize(members).await.expect("form group");
    let leads = || parts[0].raft.metrics().borrow().current_leader == Some(0);
    assert!(wait_until(5_000, leads).await, "member 0 leads");
    parts[0]
        .propose(deploy_command(), 1_000)
        .await
        .expect("deploy");
    let index = last_index(&parts[0]);
    let caught_up = || parts.iter().all(|p| applied_index(p) >= index);
    assert!(wait_until(5_000, caught_up).await, "every member applied");
    let term = parts[0].raft.metrics().borrow().current_term;
    Group {
        cluster,
        parts,
        dirs,
        term,
    }
}

fn last_index(part: &RaftPartition) -> u64 {
    part.raft.metrics().borrow().last_log_index.unwrap_or(0)
}

fn applied_index(part: &RaftPartition) -> u64 {
    let applied = part.raft.metrics().borrow().last_applied;
    applied.map_or(0, |l| l.index)
}

/// A create carrying 4 MiB of variables.
fn large_command() -> Command {
    let blob = nanobpmn_engine_core::Value::Str("x".repeat(4 << 20));
    Command::CreateInstance {
        process_id: "p".into(),
        variables: BTreeMap::from([("blob".to_string(), blob)]),
        tags: Vec::new(),
        business_id: None,
        process_definition_key: None,
        version: None,
    }
}

impl Group {
    fn assert_leader_kept(&self, what: &str) {
        for (id, part) in self.parts.iter().enumerate() {
            let m = part.raft.metrics().borrow().clone();
            assert_eq!(
                (m.current_term, m.current_leader),
                (self.term, Some(0)),
                "member {id}: {what}"
            );
        }
    }

    /// Every member applies `index` and still follows the same leader.
    async fn assert_converges(self, index: u64) {
        let applied = || self.parts.iter().all(|p| applied_index(p) >= index);
        assert!(wait_until(10_000, applied).await, "every member applies");
        tokio::time::sleep(Duration::from_secs(3)).await;
        self.assert_leader_kept("after the append finished");
        self.stop().await;
    }

    async fn stop(self) {
        for part in self.parts {
            part.raft.shutdown().await.ok();
        }
        for dir in self.dirs {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

/// The leader's core awaits its own append, so its tick (and with it every
/// heartbeat) used to wait for the write, and the followers elected a new
/// leader. The held entry must stay invisible to everyone until it is durable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_keeps_its_leadership_during_its_own_large_append() {
    let group = boot_group("4711-leader").await;
    let before = last_index(&group.parts[1]);
    let gate = append_gate::close(&group.dirs[0]);
    let leader = Arc::clone(&group.parts[0]);
    let proposal = tokio::spawn(async move { leader.propose(large_command(), 2_000).await });
    assert!(wait_until(5_000, || gate.reached()).await, "append started");

    tokio::time::sleep(HELD).await;
    group.assert_leader_kept("while the leader appends");
    assert!(
        !proposal.is_finished(),
        "acknowledged before it was durable"
    );
    for follower in &group.parts[1..] {
        assert_eq!(
            last_index(follower),
            before,
            "an entry was replicated before the leader's append finished"
        );
    }

    drop(gate);
    let events = proposal.await.expect("join").expect("the command commits");
    assert!(
        events
            .iter()
            .any(|e| matches!(e, Event::ProcessInstanceCreated { .. }))
    );
    let index = last_index(&group.parts[0]);
    group.assert_converges(index).await;
}

/// A follower's core awaits its append too. The ticks that queued up meanwhile
/// used to start an election as soon as the write finished, because its last
/// contact with the leader was older than the election timeout by then.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_never_campaigns_after_its_own_large_append() {
    let group = boot_group("4711-follower").await;
    let gate = append_gate::close(&group.dirs[1]);
    let leader = Arc::clone(&group.parts[0]);
    let proposal = tokio::spawn(async move { leader.propose(large_command(), 2_000).await });
    assert!(wait_until(5_000, || gate.reached()).await, "append started");
    // Whatever the leader sends from here on is still in transit when the
    // append finishes, so a tick is the first thing the follower handles.
    group.cluster.unregister(0, 1);
    let committed = proposal.await.expect("join");
    committed.expect("the other two members commit it");

    tokio::time::sleep(HELD).await;
    group.assert_leader_kept("while the follower appends");
    let index = last_index(&group.parts[0]);
    drop(gate);
    let appended = || last_index(&group.parts[1]) >= index;
    assert!(wait_until(20_000, appended).await, "append finished");
    // The queued ticks are handled by now; the leader gets through again well
    // within the follower's fresh election timeout (at least 1.5 s).
    tokio::time::sleep(Duration::from_millis(200)).await;
    group.assert_leader_kept("right after the follower's append");
    group.cluster.register(0, 1, group.parts[1].raft.clone());
    group.assert_converges(index).await;
}

/// The heartbeats sent during an append are bounded: a leader whose disk hangs
/// loses its leadership to a member that can still write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_whose_append_hangs_is_replaced() {
    let group = boot_group("4711-hung").await;
    let gate = append_gate::close(&group.dirs[0]);
    let leader = Arc::clone(&group.parts[0]);
    let proposal = tokio::spawn(async move { leader.propose(deploy_command(), 2_000).await });
    assert!(wait_until(5_000, || gate.reached()).await, "append started");
    let replaced = || {
        let m = group.parts[1].raft.metrics().borrow().clone();
        m.current_term > group.term && m.current_leader.is_some_and(|id| id != 0)
    };
    assert!(wait_until(40_000, replaced).await, "another member leads");
    drop(gate);
    // Its fate is the new leader's business: only that it resolves matters.
    let _ = proposal.await.expect("join");
    group.stop().await;
}

/// The replication of one entry reads it from the log, and that read can queue
/// behind the append of the next entry. The replication tasks used to send no
/// heartbeat while they waited for it, whatever the leader's core asked for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_keeps_its_leadership_while_replication_reads_wait_for_an_append() {
    let group = boot_group("4711-reads").await;
    let before = last_index(&group.parts[1]);
    // Written directly: the batcher sends one entry at a time.
    let write = || {
        let raft = group.parts[0].raft.clone();
        let item = ReplicatedCommand::new(deploy_command(), 2_000);
        tokio::spawn(async move { raft.client_write(ReplicatedBatch::new(vec![item])).await })
    };
    // The reads of the first entry queue once the second append holds the log.
    let reads = append_gate::hold_reads(&group.dirs[0]);
    let first = write();
    let appended = || last_index(&group.parts[0]) > before;
    assert!(wait_until(5_000, appended).await, "first entry appended");
    let gate = append_gate::close(&group.dirs[0]);
    let second = write();
    assert!(wait_until(5_000, || gate.reached()).await, "append started");
    drop(reads);

    tokio::time::sleep(HELD).await;
    group.assert_leader_kept("while the replication reads wait");
    for follower in &group.parts[1..] {
        assert_eq!(last_index(follower), before, "the reads did not wait");
    }

    drop(gate);
    first.await.expect("join").expect("the first commits");
    second.await.expect("join").expect("the second commits");
    let index = last_index(&group.parts[0]);
    group.assert_converges(index).await;
}

/// A slow replication read costs no leadership while the leader's core is idle
/// either (it asks for no heartbeat then), but these heartbeats are bounded too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_whose_replication_reads_hang_is_replaced() {
    let group = boot_group("4711-hung-reads").await;
    let reads = append_gate::hold_reads(&group.dirs[0]);
    let leader = Arc::clone(&group.parts[0]);
    let proposal = tokio::spawn(async move { leader.propose(deploy_command(), 2_000).await });
    tokio::time::sleep(HELD).await;
    group.assert_leader_kept("while the replication reads are merely slow");
    let replaced = || {
        let m = group.parts[1].raft.metrics().borrow().clone();
        m.current_term > group.term && m.current_leader.is_some_and(|id| id != 0)
    };
    assert!(wait_until(40_000, replaced).await, "another member leads");
    drop(reads);
    // Its fate is the new leader's business: only that it resolves matters.
    let _ = proposal.await.expect("join");
    group.stop().await;
}
