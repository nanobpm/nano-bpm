//! #4711: a large command must not cost a healthy leader its leadership while
//! one member writes it to its own Raft log. The write is held here in place of
//! a slow disk, for longer than any election timeout.
//!
//! #4793: the same slow log I/O while the membership changes, a member restarts
//! or the network fails.

use std::time::Duration;

use super::*;
use crate::raft_logstore::append_gate;
use crate::raft_net::{LocalCluster, RaftRpcRequest, RaftRpcResponse, TransportError};

/// Longer than an election timeout after a committed vote (at most the 1 s
/// lease plus 1 s).
const HELD: Duration = Duration::from_secs(5);

/// The members whose traffic is dropped, in both directions.
type Isolated = Arc<Mutex<BTreeSet<NodeId>>>;

/// The transport of member `from`.
struct Link {
    from: NodeId,
    cluster: LocalCluster,
    isolated: Isolated,
}

impl RaftTransport for Link {
    fn send<'a>(
        &'a self,
        target: NodeId,
        partition: u64,
        req: RaftRpcRequest,
    ) -> futures_util::future::BoxFuture<'a, Result<RaftRpcResponse, TransportError>> {
        let cut = {
            let isolated = self.isolated.lock().expect("isolated");
            isolated.contains(&self.from) || isolated.contains(&target)
        };
        if cut {
            return Box::pin(async { Err(TransportError("isolated".into())) });
        }
        self.cluster.send(target, partition, req)
    }
}

struct Group {
    cluster: LocalCluster,
    isolated: Isolated,
    /// The member with id `n` is at index `n`.
    parts: Vec<Arc<RaftPartition>>,
    engines: Vec<DeepthiHandle>,
    dirs: Vec<PathBuf>,
    term: u64,
}

/// Boots member `id` on the log in `dir` with an empty engine, and connects it.
async fn boot_member(
    id: NodeId,
    dir: &Path,
    cluster: &LocalCluster,
    isolated: &Isolated,
) -> (Arc<RaftPartition>, DeepthiHandle) {
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let transport = Arc::new(Link {
        from: id,
        cluster: cluster.clone(),
        isolated: isolated.clone(),
    });
    let log_dir = Some(dir.to_path_buf());
    let part = RaftPartition::bootstrap_member(id, 0, engine.clone(), transport, log_dir)
        .await
        .expect("boot member");
    cluster.register(0, id, part.raft.clone());
    (Arc::new(part), engine)
}

/// A durable three-voter group led by member 0, every member on one lineage.
async fn boot_group(tag: &str) -> Group {
    let cluster = LocalCluster::default();
    let isolated = Isolated::default();
    let (mut parts, mut engines, mut dirs) = (Vec::new(), Vec::new(), Vec::new());
    for id in 0..3 {
        let dir = unique_log_dir(&format!("{tag}-{id}"));
        let (part, engine) = boot_member(id, &dir, &cluster, &isolated).await;
        parts.push(part);
        engines.push(engine);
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
        isolated,
        parts,
        engines,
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

/// A deployment of process `id`, which [`Group::assert_same_state`] looks for.
fn deploy_named(id: &str) -> Command {
    let process = ProcessBuilder::new(id)
        .start_event("s")
        .end_event("e")
        .connect("s", "e")
        .build()
        .expect("valid process");
    Command::DeployProcess(process)
}

fn voters(part: &RaftPartition) -> Vec<NodeId> {
    let metrics = part.raft.metrics().borrow().clone();
    metrics.membership_config.membership().voter_ids().collect()
}

impl Group {
    /// Proposes on member `at` in the background.
    fn propose(
        &self,
        at: usize,
        command: Command,
    ) -> tokio::task::JoinHandle<anyhow::Result<Arc<Vec<Event>>>> {
        let part = Arc::clone(&self.parts[at]);
        tokio::spawn(async move { part.propose(command, 2_000).await })
    }

    fn isolate(&self, id: NodeId) {
        self.isolated.lock().expect("isolated").insert(id);
    }

    fn reconnect(&self, id: NodeId) {
        self.isolated.lock().expect("isolated").remove(&id);
    }

    /// Waits until `members` follow one of them in a later term; returns it.
    async fn new_leader_among(&self, members: [usize; 2]) -> usize {
        let elected = || {
            let [a, b] = members.map(|id| self.parts[id].raft.metrics().borrow().clone());
            let leader = usize::try_from(a.current_leader?).ok()?;
            (a.current_term > self.term
                && (a.current_term, a.current_leader) == (b.current_term, b.current_leader)
                && members.contains(&leader))
            .then_some(leader)
        };
        assert!(
            wait_until(30_000, || elected().is_some()).await,
            "members {members:?} elect a new leader"
        );
        elected().expect("the new leader stays")
    }

    /// Boots member `id` again on its own log, after a crash.
    async fn restart(&mut self, id: usize) {
        drop(self.parts.remove(id));
        drop(self.engines.remove(id));
        let node = id as NodeId;
        let (part, engine) = boot_member(node, &self.dirs[id], &self.cluster, &self.isolated).await;
        self.parts.insert(id, part);
        self.engines.insert(id, engine);
    }

    /// Every member follows one leader and applied the same log to the same
    /// state, which holds each process in `acknowledged` and none in `absent`.
    async fn assert_same_state(&self, acknowledged: &[&'static str], absent: &[&'static str]) {
        let settled = || {
            let all = self.parts.iter().map(|p| p.raft.metrics().borrow().clone());
            let mut views = all.map(|m| {
                let applied_all = m.last_applied.map(|l| l.index) == m.last_log_index;
                let view = (m.current_term, m.current_leader, m.last_applied);
                (applied_all && m.current_leader.is_some()).then_some(view)
            });
            let first = views.next().flatten();
            first.is_some() && views.all(|view| view == first)
        };
        assert!(wait_until(30_000, settled).await, "every member catches up");
        for (id, engine) in self.engines.iter().enumerate() {
            let (_, present) = staged_view(engine, acknowledged).await;
            assert!(
                present.iter().all(|p| *p),
                "member {id} lost an acknowledged entry: {acknowledged:?} -> {present:?}"
            );
            let (_, present) = staged_view(engine, absent).await;
            assert!(
                !present.contains(&true),
                "member {id} applied an entry that never committed: {absent:?} -> {present:?}"
            );
        }
        let engines: Vec<_> = self.engines.iter().collect();
        assert_byte_identical(&engines, "after the fault").await;
    }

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

/// Slow append x membership change: the leader's own append of the membership
/// entry is held. No one adopts the change early, and it completes afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_membership_change_completes_after_the_leaders_slow_append_of_it() {
    let group = boot_group("4793-membership").await;
    let gate = append_gate::close(&group.dirs[0]);
    let leader = Arc::clone(&group.parts[0]);
    let change = tokio::spawn(async move { leader.change_voters_to(vec![0, 1]).await });
    assert!(wait_until(5_000, || gate.reached()).await, "append started");

    tokio::time::sleep(HELD).await;
    group.assert_leader_kept("while the leader appends the membership entry");
    assert!(!change.is_finished(), "changed before it was durable");
    for follower in &group.parts[1..] {
        // The held entry is the joint configuration, whose voters are the union
        // of the old and the new ones: the voters alone would not show it.
        assert!(!follower.in_joint_config(), "replicated before durable");
        assert_eq!(voters(follower), [0, 1, 2], "replicated before durable");
    }

    drop(gate);
    let changed = tokio::time::timeout(Duration::from_secs(20), change).await;
    let changed = changed.expect("the change completes").expect("join");
    changed.expect("the change commits");
    // The rebuilt replication tasks reach the voter and the new learner.
    let write = group.propose(0, deploy_named("after"));
    write.await.expect("join").expect("the new voters commit");
    group.assert_same_state(&["p", "after"], &[]).await;
    for part in &group.parts {
        assert_eq!(voters(part), [0, 1]);
        assert!(!part.in_joint_config());
    }
    let index = last_index(&group.parts[0]);
    group.assert_converges(index).await;
}

/// Slow read x membership change: a member is removed while the replication
/// task that serves it waits for a read. The leader joins that task before it
/// goes on, so a task that kept waiting would block the whole group.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_is_removed_while_its_replication_read_is_held() {
    let mut group = boot_group("4793-removal").await;
    // Member 2 misses one entry. It must not raise its term meanwhile, or its
    // return would depose the leader.
    group.parts[2].raft.runtime_config().elect(false);
    group.isolate(2);
    let missed = group.propose(0, deploy_named("missed"));
    missed.await.expect("join").expect("members 0 and 1 commit");
    let index = last_index(&group.parts[0]);
    let passed = || {
        applied_index(&group.parts[0]) >= index
            && group.parts[0]
                .learner_matched(1)
                .is_some_and(|m| m >= index)
    };
    assert!(wait_until(5_000, passed).await, "member 1 has the entry");
    // From here on only member 2 needs a read that starts this early.
    let reads = append_gate::hold_reads_up_to(&group.dirs[0], index);
    // Member 2 stays cut off until its read is held: a read that passed before
    // the hold would otherwise still deliver the entry.
    assert!(
        wait_until(10_000, || reads.waiting() == 1).await,
        "read held"
    );
    group.reconnect(2);
    tokio::time::sleep(HELD).await;
    group.assert_leader_kept("while the read for member 2 waits");
    assert_eq!(reads.waiting(), 1, "the read still waits");

    let raft = group.parts[0].raft.clone();
    let change = raft.change_membership(BTreeSet::from([0, 1]), false);
    let changed = tokio::time::timeout(Duration::from_secs(20), change).await;
    changed
        .expect("the change does not wait for the removed member's read")
        .expect("the change commits");
    let none_waiting = || reads.waiting() == 0;
    assert!(
        wait_until(5_000, none_waiting).await,
        "a replication task is left waiting for the removed member's read"
    );
    drop(reads);

    // The removed member is decommissioned; the other two carry on.
    let removed = group.parts.pop().expect("member 2");
    drop(group.engines.pop());
    group.cluster.unregister(0, 2);
    assert!(last_index(&removed) < index, "the held read reached it");
    removed.raft.shutdown().await.expect("shut down");
    let write = group.propose(0, deploy_named("after"));
    write.await.expect("join").expect("the new voters commit");
    group
        .assert_same_state(&["p", "missed", "after"], &[])
        .await;
    for part in &group.parts {
        assert_eq!(voters(part), [0, 1]);
    }
    let replication = raft.metrics().borrow().replication.clone();
    let targets: Vec<_> = replication.expect("leader").into_keys().collect();
    assert!(!targets.contains(&2), "still replicates to member 2");
    let index = last_index(&group.parts[0]);
    group.assert_converges(index).await;
}

/// Slow append x higher term: the leader is replaced while it appends and hears
/// of the new term before the append ends. It steps down once it can, and what
/// it appended is never acknowledged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_replaced_during_its_slow_append_steps_down() {
    let group = boot_group("4793-term").await;
    let gate = append_gate::close(&group.dirs[0]);
    let lost = group.propose(0, deploy_named("lost"));
    assert!(wait_until(5_000, || gate.reached()).await, "append started");
    group.isolate(0);
    let leader = group.new_leader_among([1, 2]).await;
    let write = group.propose(leader, deploy_named("kept"));
    write.await.expect("join").expect("the new leader commits");

    // Long enough for the old leader's next heartbeats to meet the new term.
    group.reconnect(0);
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(!lost.is_finished(), "answered before the append finished");
    assert_eq!(group.new_leader_among([1, 2]).await, leader);

    drop(gate);
    let answer = tokio::time::timeout(Duration::from_secs(20), lost).await;
    let answer = answer.expect("the proposal is answered").expect("join");
    assert!(answer.is_err(), "acknowledged without a quorum: {answer:?}");
    group.assert_same_state(&["p", "kept"], &["lost"]).await;
    let old = group.parts[0].raft.metrics().borrow().clone();
    assert!(old.current_term > group.term);
    assert_ne!(old.current_leader, Some(0), "it did not step down");
    group.stop().await;
}

/// Slow append x restart of a follower: the crash is already waiting when the
/// append finishes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_restarted_after_its_slow_append_rejoins() {
    let mut group = boot_group("4793-restart-follower").await;
    let gate = append_gate::close(&group.dirs[1]);
    let write = group.propose(0, deploy_named("held"));
    assert!(wait_until(5_000, || gate.reached()).await, "append started");
    write.await.expect("join").expect("members 0 and 2 commit");
    tokio::time::sleep(HELD).await;
    group.assert_leader_kept("while the follower appends");

    let member = Arc::clone(&group.parts[1]);
    let crash = tokio::spawn(async move { member.crash().await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!crash.is_finished(), "crashed in the middle of the append");
    drop(gate);
    crash.await.expect("join").expect("a joined crash");
    group.cluster.unregister(0, 1);
    let write = group.propose(0, deploy_named("down"));
    write.await.expect("join").expect("members 0 and 2 commit");

    group.restart(1).await;
    group.assert_same_state(&["p", "held", "down"], &[]).await;
    group.stop().await;
}

/// Slow append x restart of the leader: it crashes as soon as the entry it held
/// is acknowledged, and rejoins under its successor.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_restarted_after_its_slow_append_rejoins() {
    let mut group = boot_group("4793-restart-leader").await;
    let gate = append_gate::close(&group.dirs[0]);
    let write = group.propose(0, deploy_named("held"));
    assert!(wait_until(5_000, || gate.reached()).await, "append started");
    tokio::time::sleep(HELD).await;
    group.assert_leader_kept("while the leader appends");
    drop(gate);
    write.await.expect("join").expect("the held entry commits");
    group.parts[0].crash().await.expect("a joined crash");
    group.cluster.unregister(0, 0);

    let leader = group.new_leader_among([1, 2]).await;
    let write = group.propose(leader, deploy_named("down"));
    write.await.expect("join").expect("the successor commits");
    group.restart(0).await;
    group.assert_same_state(&["p", "held", "down"], &[]).await;
    group.stop().await;
}

/// Slow append x network fault: the leader has one reachable follower left while
/// it appends. That follower's answers alone keep its leadership.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_keeps_its_leadership_with_one_follower_cut_off_during_its_append() {
    let group = boot_group("4793-network").await;
    let gate = append_gate::close(&group.dirs[0]);
    let write = group.propose(0, deploy_named("held"));
    assert!(wait_until(5_000, || gate.reached()).await, "append started");
    group.isolate(2);
    let kept = |what: &str| {
        for part in &group.parts[..2] {
            let m = part.raft.metrics().borrow().clone();
            let view = (m.current_term, m.current_leader);
            assert_eq!(view, (group.term, Some(0)), "{what}");
        }
    };
    tokio::time::sleep(HELD).await;
    kept("while the leader appends");
    assert!(!write.is_finished(), "acknowledged before it was durable");

    drop(gate);
    write.await.expect("join").expect("members 0 and 1 commit");
    let write = group.propose(0, deploy_named("cut"));
    write.await.expect("join").expect("members 0 and 1 commit");
    kept("after the append finished");
    assert!(last_index(&group.parts[2]) < last_index(&group.parts[0]));

    // Member 2 campaigned alone, so its higher term may cost an election now.
    group.reconnect(2);
    group.assert_same_state(&["p", "held", "cut"], &[]).await;
    group.stop().await;
}
