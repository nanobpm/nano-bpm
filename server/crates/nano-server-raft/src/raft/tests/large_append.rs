//! #4711: a large command must not cost a healthy leader its leadership while
//! one member writes it to its own Raft log. The write is held here in place of
//! a slow disk, for longer than any election timeout.
//!
//! #4793: the same slow log I/O while the membership changes, a member restarts
//! or the network fails.

use std::time::{Duration, Instant};

use super::*;
use crate::raft_logstore::append_gate;
use crate::raft_net::{LocalCluster, RaftRpcRequest, RaftRpcResponse, TransportError};

/// Longer than an election timeout after a committed vote (at most the 1 s
/// lease plus 1 s).
const HELD: Duration = Duration::from_secs(5);

/// How long to wait for something that must happen. Only a hang reaches it: a
/// debug build needs seconds of CPU for one large command, and the tests share
/// the CPUs, so no shorter time tells a slow host from a defect (#5049).
const PATIENCE: Duration = Duration::from_secs(60);

/// What happens to a request from or to an isolated member.
#[derive(Clone, Copy)]
enum Cut {
    /// It fails at once.
    Refused,
    /// It is never answered.
    Unanswered,
}

/// The members whose traffic is dropped, in both directions.
type Isolated = Arc<Mutex<BTreeMap<NodeId, Cut>>>;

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
            [self.from, target]
                .iter()
                .find_map(|id| isolated.get(id).copied())
        };
        match cut {
            Some(Cut::Refused) => Box::pin(async { Err(TransportError("isolated".into())) }),
            Some(Cut::Unanswered) => Box::pin(std::future::pending()),
            None => self.cluster.send(target, partition, req),
        }
    }
}

/// What the members did since the group booted, for the failure messages (#5049).
#[derive(Clone)]
struct History {
    start: Instant,
    lines: Arc<Mutex<Vec<String>>>,
}

impl History {
    /// How often the lateness of the runtime is sampled, and what is worth noting.
    const SAMPLE: Duration = Duration::from_millis(20);
    const LATE: Duration = Duration::from_millis(250);

    /// Starts a history that notes when the test's runtime runs its tasks late.
    fn start() -> Self {
        let history = Self {
            start: Instant::now(),
            lines: Arc::default(),
        };
        let lines = Arc::downgrade(&history.lines);
        let start = history.start;
        tokio::spawn(async move {
            loop {
                let before = Instant::now();
                tokio::time::sleep(Self::SAMPLE).await;
                let late = before.elapsed().saturating_sub(Self::SAMPLE);
                let Some(lines) = lines.upgrade() else { return };
                if late >= Self::LATE {
                    Self { start, lines }.note(format!("the runtime was {late:?} late"));
                }
            }
        });
        history
    }

    fn note(&self, what: impl std::fmt::Display) {
        let line = format!("{:>10.3?} {what}", self.start.elapsed());
        self.lines.lock().expect("history").push(line);
    }

    /// Waits until `cond` holds, and notes when it did.
    async fn wait_for(&self, cond: impl FnMut() -> bool, what: &str) {
        let held = wait_until(PATIENCE.as_millis() as u64, cond).await;
        assert!(held, "{what}: not within {PATIENCE:?}\n{self}");
        self.note(what);
    }

    /// Notes every change of member `id`'s term, vote, leader or role.
    fn watch(&self, id: NodeId, part: &RaftPartition) {
        let mut metrics = part.raft.metrics();
        let history = self.clone();
        tokio::spawn(async move {
            let mut last = None;
            loop {
                let m = metrics.borrow_and_update().clone();
                let view = (m.current_term, m.vote, m.current_leader, m.state);
                if last != Some(view) {
                    history.note(format!("member {id}: {}", describe(&m)));
                    last = Some(view);
                }
                if metrics.changed().await.is_err() {
                    return;
                }
            }
        });
    }
}

impl std::fmt::Display for History {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(f, "history, now {:.3?}:", self.start.elapsed())?;
        for line in self.lines.lock().expect("history").iter() {
            writeln!(f, "  {line}")?;
        }
        Ok(())
    }
}

fn describe(m: &openraft::RaftMetrics<RaftConfig>) -> String {
    format!(
        "term {}, vote {}, leader {:?}, {:?}, last log {:?}, applied {:?}",
        m.current_term,
        m.vote,
        m.current_leader,
        m.state,
        m.last_log_index,
        m.last_applied.map(|l| l.index)
    )
}

struct Group {
    history: History,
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
    let history = History::start();
    let (mut parts, mut engines, mut dirs) = (Vec::new(), Vec::new(), Vec::new());
    for id in 0..3 {
        let dir = unique_log_dir(&format!("{tag}-{id}"));
        let (part, engine) = boot_member(id, &dir, &cluster, &isolated).await;
        history.watch(id, &part);
        parts.push(part);
        engines.push(engine);
        dirs.push(dir);
    }
    let members = (0..3)
        .map(|id| (id, BasicNode::new(format!("local-{id}"))))
        .collect::<BTreeMap<_, _>>();
    parts[0].initialize(members).await.expect("form group");
    let leads = || parts[0].raft.metrics().borrow_watched().current_leader == Some(0);
    history.wait_for(leads, "member 0 leads").await;
    parts[0]
        .propose(deploy_command(), 1_000)
        .await
        .expect("deploy");
    let index = last_index(&parts[0]);
    let caught_up = || parts.iter().all(|p| applied_index(p) >= index);
    history.wait_for(caught_up, "every member applied").await;
    let term = parts[0].raft.metrics().borrow_watched().current_term;
    Group {
        history,
        cluster,
        isolated,
        parts,
        engines,
        dirs,
        term,
    }
}

fn last_index(part: &RaftPartition) -> u64 {
    part.raft
        .metrics()
        .borrow_watched()
        .last_log_index
        .unwrap_or(0)
}

fn applied_index(part: &RaftPartition) -> u64 {
    let applied = part.raft.metrics().borrow_watched().last_applied;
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
    let metrics = part.raft.metrics().borrow_watched().clone();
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

    /// Waits until `cond` holds; the failure message shows what happened so far.
    async fn wait_for(&self, cond: impl FnMut() -> bool, what: &str) {
        self.history.wait_for(cond, what).await;
    }

    fn isolate(&self, id: NodeId) {
        self.cut(id, Cut::Refused);
    }

    fn cut(&self, id: NodeId, how: Cut) {
        self.isolated.lock().expect("isolated").insert(id, how);
    }

    fn reconnect(&self, id: NodeId) {
        self.isolated.lock().expect("isolated").remove(&id);
    }

    /// Waits until `members` follow one of them in a later term; returns it.
    async fn new_leader_among(&self, members: [usize; 2]) -> usize {
        let elected = || {
            let [a, b] = members.map(|id| self.parts[id].raft.metrics().borrow_watched().clone());
            let leader = usize::try_from(a.current_leader?).ok()?;
            (a.current_term > self.term
                && (a.current_term, a.current_leader) == (b.current_term, b.current_leader)
                && members.contains(&leader))
            .then_some(leader)
        };
        self.wait_for(
            || elected().is_some(),
            &format!("members {members:?} elect a new leader"),
        )
        .await;
        elected().expect("the new leader stays")
    }

    /// Boots member `id` again on its own log, after a crash.
    async fn restart(&mut self, id: usize) {
        drop(self.parts.remove(id));
        drop(self.engines.remove(id));
        let node = id as NodeId;
        let (part, engine) = boot_member(node, &self.dirs[id], &self.cluster, &self.isolated).await;
        self.history.watch(node, &part);
        self.parts.insert(id, part);
        self.engines.insert(id, engine);
    }

    /// Every member follows one leader and applied the same log to the same
    /// state, which holds each process in `acknowledged` and none in `absent`.
    async fn assert_same_state(&self, acknowledged: &[&'static str], absent: &[&'static str]) {
        let settled = || {
            let all = self
                .parts
                .iter()
                .map(|p| p.raft.metrics().borrow_watched().clone());
            let mut views = all.map(|m| {
                let applied_all = m.last_applied.map(|l| l.index) == m.last_log_index;
                let view = (m.current_term, m.current_leader, m.last_applied);
                (applied_all && m.current_leader.is_some()).then_some(view)
            });
            let first = views.next().flatten();
            first.is_some() && views.all(|view| view == first)
        };
        self.wait_for(settled, "every member catches up").await;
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
        self.assert_followed_leader(&self.parts, what);
    }

    /// Each of `parts` still follows the leader the group booted with.
    fn assert_followed_leader(&self, parts: &[Arc<RaftPartition>], what: &str) {
        self.history.note(format!("check: {what}"));
        for (id, part) in parts.iter().enumerate() {
            let m = part.raft.metrics().borrow_watched().clone();
            assert_eq!(
                (m.current_term, m.current_leader),
                (self.term, Some(0)),
                "member {id}: {what}: {}\n{}",
                describe(&m),
                self.history
            );
        }
    }

    /// Every member applies `index` and still follows the same leader.
    async fn assert_converges(self, index: u64) {
        let applied = || self.parts.iter().all(|p| applied_index(p) >= index);
        self.wait_for(applied, "every member applies").await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        self.assert_leader_kept("after the append finished");
        self.stop().await;
    }

    async fn assert_committed(
        &self,
        proposal: tokio::task::JoinHandle<anyhow::Result<Arc<Vec<Event>>>>,
    ) {
        if let Err(e) = proposal.await.expect("join") {
            panic!("members 0 and 2 commit: {e}\n{}", self.history);
        }
    }

    /// Prepares [`Self::assert_queued_ticks_start_no_election`]; call it before
    /// the I/O of member 1 is held.
    ///
    /// No follower may elect before that, since a starved one can miss the
    /// leader's heartbeats for longer than its election timeout.
    ///
    /// Member 1 is cut off by the held I/O itself. A heartbeat that queued up
    /// behind the I/O would be handled before the ticks, and hide the defect.
    fn only_queued_ticks_may_elect(&self) {
        for follower in &self.parts[1..] {
            follower.raft.runtime_config().elect(false);
        }
        let cluster = self.cluster.clone();
        append_gate::when_held(&self.dirs[1], move || cluster.unregister(0, 1));
    }

    /// Member 1, cut off, is about to finish an I/O its core has waited for since
    /// before the last ticks: `finish` ends it, and `finished` tells when it has.
    /// The ticks that queued up meanwhile must not make it campaign.
    ///
    /// No further tick is emitted until the leader got through again. A starved
    /// test can take longer to reconnect the member than its election timeout,
    /// and then an election on a later tick would be right (#5049).
    async fn assert_queued_ticks_start_no_election(
        self,
        finish: impl FnOnce(),
        finished: impl Fn(&RaftPartition) -> bool,
    ) {
        let member = Arc::clone(&self.parts[1]);
        member.raft.runtime_config().tick(false);
        // Its core is busy, so this is for the queued ticks.
        member.raft.runtime_config().elect(true);
        self.history.note("the I/O of member 1 may finish");
        finish();
        self.wait_for(|| finished(&member), "the I/O of member 1 finished")
            .await;
        // The queued ticks are handled by now. An election they started raised
        // the term for good, so the checks below can not miss it.
        tokio::time::sleep(Duration::from_millis(200)).await;
        self.assert_leader_kept("right after the I/O of member 1");
        self.cluster.register(0, 1, member.raft.clone());
        // An entry member 1 lacks: once it applies that, it heard the leader.
        let write = self.propose(0, deploy_named("reconnected"));
        self.assert_committed(write).await;
        let index = last_index(&self.parts[0]);
        self.wait_for(|| applied_index(&member) >= index, "member 1 catches up")
            .await;
        member.raft.runtime_config().tick(true);
        self.assert_converges(index).await;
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
    group.wait_for(|| gate.reached(), "append started").await;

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
    group.only_queued_ticks_may_elect();
    let gate = append_gate::close(&group.dirs[1]);
    let proposal = group.propose(0, large_command());
    group.wait_for(|| gate.reached(), "append started").await;
    group.assert_committed(proposal).await;

    tokio::time::sleep(HELD).await;
    group.assert_leader_kept("while the follower appends");
    let index = last_index(&group.parts[0]);
    group
        .assert_queued_ticks_start_no_election(|| drop(gate), |m| last_index(m) >= index)
        .await;
}

/// The same for the other log I/O a follower's core awaits: it reads committed
/// entries back to apply them, and a large one takes as long as its append.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_never_campaigns_after_reading_a_large_entry_to_apply() {
    let group = boot_group("5049-apply").await;
    group.only_queued_ticks_may_elect();
    let reads = append_gate::hold_reads(&group.dirs[1]);
    let proposal = group.propose(0, large_command());
    group.assert_committed(proposal).await;
    group.wait_for(|| reads.waiting() == 1, "read held").await;

    tokio::time::sleep(HELD).await;
    group.assert_leader_kept("while the follower reads");
    let index = last_index(&group.parts[0]);
    group
        .assert_queued_ticks_start_no_election(|| drop(reads), |m| applied_index(m) >= index)
        .await;
}

/// The heartbeats sent during an append are bounded: a leader whose disk hangs
/// loses its leadership to a member that can still write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_whose_append_hangs_is_replaced() {
    let group = boot_group("4711-hung").await;
    let gate = append_gate::close(&group.dirs[0]);
    let leader = Arc::clone(&group.parts[0]);
    let proposal = tokio::spawn(async move { leader.propose(deploy_command(), 2_000).await });
    group.wait_for(|| gate.reached(), "append started").await;
    let replaced = || {
        let m = group.parts[1].raft.metrics().borrow_watched().clone();
        m.current_term > group.term && m.current_leader.is_some_and(|id| id != 0)
    };
    group.wait_for(replaced, "another member leads").await;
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
    group.wait_for(appended, "first entry appended").await;
    let gate = append_gate::close(&group.dirs[0]);
    let second = write();
    group.wait_for(|| gate.reached(), "append started").await;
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
        let m = group.parts[1].raft.metrics().borrow_watched().clone();
        m.current_term > group.term && m.current_leader.is_some_and(|id| id != 0)
    };
    group.wait_for(replaced, "another member leads").await;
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
    group.wait_for(|| gate.reached(), "append started").await;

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
/// task that serves it waits for a read. The leader closes that task and goes
/// on: it must not wait for the read, which ends the task only when it returns.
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
    group.wait_for(passed, "member 1 has the entry").await;
    // From here on only member 2 needs a read that starts this early.
    let reads = append_gate::hold_reads_up_to(&group.dirs[0], index);
    // Member 2 stays cut off until its read is held: a read that passed before
    // the hold would otherwise still deliver the entry.
    group.wait_for(|| reads.waiting() == 1, "read held").await;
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
    // The group also commits while the closed task still waits for its read.
    let write = group.propose(0, deploy_named("during"));
    write.await.expect("join").expect("the new voters commit");
    assert_eq!(reads.waiting(), 1, "the read still waits");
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
        .assert_same_state(&["p", "missed", "during", "after"], &[])
        .await;
    for part in &group.parts {
        assert_eq!(voters(part), [0, 1]);
    }
    let replication = raft.metrics().borrow_watched().replication.clone();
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
    group.wait_for(|| gate.reached(), "append started").await;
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
    let old = group.parts[0].raft.metrics().borrow_watched().clone();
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
    group.wait_for(|| gate.reached(), "append started").await;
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
    group.wait_for(|| gate.reached(), "append started").await;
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
    group.wait_for(|| gate.reached(), "append started").await;
    group.isolate(2);
    let kept = |what: &str| {
        group.assert_followed_leader(&group.parts[..2], what);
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

/// Every AppendEntries request of the replication that is not answered in time
/// is counted by its kind, a heartbeat sent during a log read included: that
/// one is reported in no other way than a log line.
///
/// The counters are shared by every Raft group of the process, so the test runs
/// itself in a child process, where no other test can count a timeout.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unanswered_append_requests_are_counted() {
    const CHILD: &str = "NANO_TEST_APPEND_TIMEOUTS_CHILD";
    const NAME: &str = "raft::tests::large_append::unanswered_append_requests_are_counted";
    if std::env::var_os(CHILD).is_none() {
        let child = std::process::Command::new(std::env::current_exe().expect("test binary"))
            .args([NAME, "--exact"])
            .env(CHILD, "1")
            .output()
            .expect("run the child");
        let stdout = String::from_utf8_lossy(&child.stdout);
        // A child that found no test of this name succeeds too.
        assert!(
            child.status.success() && stdout.contains("1 passed"),
            "{}\n{stdout}\n{}",
            child.status,
            String::from_utf8_lossy(&child.stderr)
        );
        return;
    }

    let group = boot_group("4988-timeouts").await;
    let (heartbeats, _) = crate::raft::append_timeouts::counts();
    group.cut(1, Cut::Unanswered);
    let more_heartbeats = |than: u64| crate::raft::append_timeouts::counts().0 >= than + 2;
    group
        .wait_for(|| more_heartbeats(heartbeats), "idle heartbeats time out")
        .await;

    // Both replication tasks wait for the entry, so they send no other request.
    let reads = append_gate::hold_reads(&group.dirs[0]);
    let proposal = group.propose(0, deploy_command());
    group
        .wait_for(|| reads.waiting() == 2, "the replication reads are held")
        .await;
    let (heartbeats, _) = crate::raft::append_timeouts::counts();
    group
        .wait_for(
            || more_heartbeats(heartbeats),
            "heartbeats during the log read time out",
        )
        .await;

    // No request with the entry is sent before the reads are released.
    let (_, entries) = crate::raft::append_timeouts::counts();
    drop(reads);
    group
        .wait_for(
            || crate::raft::append_timeouts::counts().1 > entries,
            "a request with the entry times out",
        )
        .await;
    proposal
        .await
        .expect("join")
        .expect("the other two members commit");
    let text = append_timeouts_prometheus_text();
    for kind in ["heartbeat", "entries"] {
        let series = format!("nanobpm_raft_append_timeouts_total{{kind=\"{kind}\"}} ");
        let value = text.lines().find_map(|l| l.strip_prefix(&series));
        assert!(value.is_some_and(|v| v != "0"), "{kind} in:\n{text}");
    }
    group.stop().await;
}
