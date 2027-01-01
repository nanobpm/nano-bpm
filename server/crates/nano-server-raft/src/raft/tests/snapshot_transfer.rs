//! #3675: multi-member validation of the app-side `full_snapshot` sender
//! (#3400, `raft_net.rs`) through real Raft groups, beyond its unit tests
//! (which drive the sender against a fake transport):
//!
//! - a **multi-chunk catch-up**: a fresh learner joining a leader whose log is
//!   compacted can only catch up from a snapshot larger than one
//!   `snapshot_max_chunk_size` chunk; it must arrive as ONE transfer of
//!   contiguous chunks and install identical state;
//! - a **slow final install within the scaled deadline**: the final chunk's
//!   RPC (which returns only after the whole snapshot is applied) takes longer
//!   than one `install_snapshot_timeout`, but less than the size-scaled final
//!   deadline, so the transfer completes without a restart;
//! - an **interrupted transfer**: a chunk is lost mid-stream, either before
//!   the follower sees it (a dropped request) or after the follower
//!   buffered it (a lost answer). The leader must retry the whole transfer under
//!   a FRESH snapshot id from offset 0, and the follower converges.
//!
//! The mixed 0.9/0.10-binary cases run against real processes in
//! `server/tests/upgrade_e2e.rs`
//! (`snapshot_install_crosses_a_real_mixed_binary_cluster`).
use std::sync::Mutex;
use std::time::Duration;

use nanobpmn_engine_core::{ProcessBuilder, Value};

use super::*;
use crate::raft_net::{LocalCluster, RaftRpcRequest, RaftRpcResponse, TransportError};

/// One `InstallSnapshot` chunk RPC as the leader sent it.
#[derive(Clone, Debug)]
struct SentChunk {
    snapshot_id: String,
    offset: u64,
    len: u64,
    done: bool,
    /// Whether the transport delivered it and returned the answer.
    answered: bool,
}

/// How [`Faulty`] interferes with the `n`-th (0-based) `InstallSnapshot` RPC.
#[derive(Clone, Copy, Debug)]
enum Fault {
    /// Pass every RPC through.
    None,
    /// Fail the `n`-th chunk RPC before it reaches the follower (a dropped
    /// request or a connection reset).
    DropRequest(usize),
    /// Deliver the `n`-th chunk RPC, then fail it (the follower buffered the
    /// chunk but the answer was lost).
    DropAnswer(usize),
    /// Hold every final (`done`) chunk RPC for this long before delivering it
    /// (a slow final install).
    DelayFinal(Duration),
    /// Deliver the final chunk RPC at once, but hold its answer for this long.
    DelayFinalAnswer(Duration),
}

/// An in-process transport that records every `InstallSnapshot` chunk and
/// injects one [`Fault`].
struct Faulty {
    inner: LocalCluster,
    fault: Fault,
    sent: Mutex<Vec<SentChunk>>,
}

impl Faulty {
    fn chunks(&self) -> Vec<SentChunk> {
        self.sent.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
}

impl RaftTransport for Faulty {
    fn send<'a>(
        &'a self,
        target: NodeId,
        partition: u64,
        req: RaftRpcRequest,
    ) -> futures_util::future::BoxFuture<'a, Result<RaftRpcResponse, TransportError>> {
        Box::pin(async move {
            let RaftRpcRequest::InstallSnapshot(r) = &req else {
                return self.inner.send(target, partition, req).await;
            };
            let chunk = SentChunk {
                snapshot_id: r.meta.snapshot_id.clone(),
                offset: r.offset,
                len: r.data.len() as u64,
                done: r.done,
                answered: false,
            };
            let n = {
                let mut sent = self.sent.lock().unwrap_or_else(|e| e.into_inner());
                sent.push(chunk);
                sent.len() - 1
            };
            let lost = || TransportError(format!("injected loss of snapshot chunk {n}"));
            match self.fault {
                Fault::DropRequest(k) if k == n => return Err(lost()),
                Fault::DelayFinal(d) if r.done => tokio::time::sleep(d).await,
                _ => {}
            }
            let resp = self.inner.send(target, partition, req).await;
            if let Fault::DelayFinalAnswer(d) = self.fault
                && self.sent.lock().unwrap_or_else(|e| e.into_inner())[n].done
            {
                tokio::time::sleep(d).await;
            }
            if matches!(self.fault, Fault::DropAnswer(k) if k == n) {
                return Err(lost());
            }
            if resp.is_ok() {
                self.sent.lock().unwrap_or_else(|e| e.into_inner())[n].answered = true;
            }
            resp
        })
    }
}

/// A process whose instances park on a service task, so they (and their
/// variables) stay resident and are carried by the snapshot.
fn parked_process() -> Command {
    let proc = ProcessBuilder::new("w")
        .start_event("s")
        .service_task("t", "demo-work")
        .end_event("e")
        .connect("s", "t")
        .connect("t", "e")
        .build()
        .expect("valid process");
    Command::DeployProcess(proc)
}

/// `len` bytes of deterministic, incompressible-looking text (an LCG), so the
/// snapshot's size follows the variables' size.
fn noise(seed: u64, len: usize) -> String {
    let mut x = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
    let mut out = String::with_capacity(len);
    while out.len() < len {
        x = x
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        out.push(char::from(b'a' + ((x >> 33) % 26) as u8));
    }
    out
}

/// Bytes of variables the leader's state carries: at least three chunks of
/// openraft's default 3 MiB `snapshot_max_chunk_size` (the in-process
/// default; `NANOBPMN_RAFT_MAX_RPC_BYTES` only lowers it).
const STATE_BYTES: usize = 10 * 1024 * 1024;
const INSTANCES: usize = 40;

/// The leader of a 1-voter partition-0 group, holding [`STATE_BYTES`] of
/// parked instances, with its log compacted into a snapshot: a member added
/// later can only catch up through `full_snapshot`. Returns the leader and the
/// compacted index.
async fn compacted_leader(
    cluster: &LocalCluster,
    transport: Arc<dyn RaftTransport>,
) -> (RaftPartition, u64) {
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let leader = RaftPartition::bootstrap_member(0, 0, engine, transport, None)
        .await
        .expect("boot leader");
    cluster.register(0, 0, leader.raft.clone());
    let mut members = BTreeMap::new();
    members.insert(0, BasicNode::new("local-0"));
    leader.initialize(members).await.expect("form group");
    assert!(
        wait_until(3_000, || leader
            .raft
            .metrics()
            .borrow_watched()
            .current_leader
            == Some(0))
        .await,
        "leader elected"
    );
    leader
        .propose(parked_process(), 1_000)
        .await
        .expect("deploy");
    for i in 0..INSTANCES {
        let mut vars = BTreeMap::new();
        vars.insert(
            "blob".to_string(),
            Value::Str(noise(i as u64, STATE_BYTES / INSTANCES)),
        );
        let events = leader
            .propose(Command::create_instance_with("w", vars), 2_000 + i as u64)
            .await
            .expect("create");
        assert!(
            events.iter().any(|e| e.instance_key().is_some()),
            "create {i} minted an instance"
        );
    }
    let applied = leader.compact_to_applied(30_000).await.expect("compact");
    (leader, applied)
}

/// Adds a fresh learner (node 1) to `leader`'s group and waits until it
/// installed a snapshot covering `applied` and holds the leader's instances.
async fn learner_catches_up(
    cluster: &LocalCluster,
    transport: Arc<dyn RaftTransport>,
    leader: &RaftPartition,
    applied: u64,
) -> RaftPartition {
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let learner = RaftPartition::bootstrap_member(1, 0, engine, transport, None)
        .await
        .expect("boot learner");
    cluster.register(0, 1, learner.raft.clone());
    leader
        .add_learner(1, BasicNode::new("local-1"))
        .await
        .expect("add learner");
    assert!(
        wait_until(60_000, || learner
            .raft
            .metrics()
            .borrow_watched()
            .snapshot
            .is_some_and(|s| s.index >= applied))
        .await,
        "the learner installs the leader's snapshot"
    );
    assert!(
        wait_until(10_000, || learner
            .raft
            .metrics()
            .borrow_watched()
            .last_applied
            .is_some_and(|l| l.index >= applied))
        .await,
        "the learner applies up to the compacted index"
    );
    let want: BTreeSet<u64> = leader
        .sm_engine()
        .with(|j| j.state().instances.keys().copied().collect())
        .await;
    let got: BTreeSet<u64> = learner
        .sm_engine()
        .with(|j| j.state().instances.keys().copied().collect())
        .await;
    assert_eq!(want.len(), INSTANCES, "the leader holds every instance");
    assert_eq!(
        got, want,
        "the learner holds exactly the leader's instances"
    );
    learner
}

/// Groups `chunks` into transfers (one per snapshot id, in send order).
fn transfers(chunks: &[SentChunk]) -> Vec<Vec<SentChunk>> {
    let mut out: Vec<Vec<SentChunk>> = Vec::new();
    for c in chunks {
        match out.iter_mut().find(|t| t[0].snapshot_id == c.snapshot_id) {
            Some(t) => t.push(c.clone()),
            None => out.push(vec![c.clone()]),
        }
    }
    out
}

/// A transfer that ran to completion: contiguous chunks from offset 0, every
/// one answered, the last (and only the last) flagged `done`.
fn assert_complete(t: &[SentChunk]) {
    let mut offset = 0;
    for (i, c) in t.iter().enumerate() {
        assert_eq!(c.offset, offset, "chunk {i} is contiguous: {t:?}");
        assert_eq!(
            c.done,
            i + 1 == t.len(),
            "only the last chunk is done: {t:?}"
        );
        assert!(c.answered, "chunk {i} was answered: {t:?}");
        offset += c.len;
    }
}

async fn shutdown(parts: [&RaftPartition; 2]) {
    for p in parts {
        p.raft.shutdown().await.ok();
    }
}

/// Runs the scenario under `fault` and returns the recorded chunks.
async fn run(fault: Fault) -> Vec<SentChunk> {
    let cluster = LocalCluster::default();
    let faulty = Arc::new(Faulty {
        inner: cluster.clone(),
        fault,
        sent: Mutex::new(Vec::new()),
    });
    let transport: Arc<dyn RaftTransport> = faulty.clone();
    let (leader, applied) = compacted_leader(&cluster, transport.clone()).await;
    let learner = learner_catches_up(&cluster, transport, &leader, applied).await;
    // The learner reports the installed snapshot before its answer to the final
    // chunk is back at the leader; stopping it in between loses that answer.
    assert!(
        wait_until(10_000, || faulty
            .chunks()
            .last()
            .is_some_and(|c| c.done && c.answered))
        .await,
        "the final chunk is answered: {:?}",
        faulty.chunks()
    );
    shutdown([&leader, &learner]).await;
    faulty.chunks()
}

/// (1)+(3): a snapshot of several chunks reaches a fresh learner as ONE
/// transfer of contiguous chunks, and the learner holds the leader's state.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fresh_learner_catches_up_from_a_multi_chunk_snapshot() {
    let chunks = run(Fault::None).await;
    let t = transfers(&chunks);
    assert_eq!(t.len(), 1, "one transfer, never restarted: {chunks:?}");
    assert!(
        t[0].len() >= 3,
        "the snapshot spans several chunks: {chunks:?}"
    );
    assert_complete(&t[0]);
}

/// (3): the final chunk's RPC returns only after the follower applied the
/// whole snapshot. When that takes longer than one per-chunk
/// `install_snapshot_timeout` (2 s by default) but less than the size-scaled
/// final deadline (`chunks * 2 s`, at least 6 s here), the transfer must still
/// complete in ONE attempt: a fixed final deadline would abort and restart it
/// forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_final_install_completes_within_the_scaled_deadline() {
    let per_chunk = Duration::from_millis(
        raft_config(log_retention_for(LogBacking::Disk)).install_snapshot_timeout,
    );
    let chunks = run(Fault::DelayFinal(per_chunk + per_chunk / 2)).await;
    let t = transfers(&chunks);
    assert_eq!(
        t.len(),
        1,
        "the slow final install was not restarted: {chunks:?}"
    );
    assert!(
        t[0].len() >= 3,
        "the snapshot spans several chunks: {chunks:?}"
    );
    assert_complete(&t[0]);
}

/// The learner reports the snapshot installed before the leader has the answer
/// to the final chunk: the scenario must wait for that answer, or it stops the
/// group first and sees the transfer as incomplete.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_final_answer_still_completes_the_transfer() {
    let chunks = run(Fault::DelayFinalAnswer(Duration::from_millis(500))).await;
    let t = transfers(&chunks);
    assert_eq!(t.len(), 1, "one transfer: {chunks:?}");
    assert_complete(&t[0]);
}

/// (2): every chunk of an interrupted transfer is discarded. The leader retries
/// the WHOLE snapshot under a fresh id from offset 0, never resumes or reuses
/// the aborted id, and the follower converges, whether the lost chunk never
/// reached it or reached it and only the answer was lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_interrupted_transfer_retries_under_a_fresh_snapshot_id() {
    for fault in [Fault::DropRequest(1), Fault::DropAnswer(1)] {
        let chunks = run(fault).await;
        let t = transfers(&chunks);
        assert!(
            t.len() >= 2,
            "{fault:?}: the transfer was retried: {chunks:?}"
        );
        let first = &t[0];
        assert_eq!(
            first.len(),
            2,
            "{fault:?}: the first transfer stopped at the loss: {chunks:?}"
        );
        assert!(
            !first[1].answered && !first[1].done,
            "{fault:?}: {chunks:?}"
        );
        let last = t.last().expect("a transfer");
        assert_ne!(last[0].snapshot_id, first[0].snapshot_id);
        assert_complete(last);
        assert!(
            last.len() >= 3,
            "{fault:?}: the retry resent every chunk: {chunks:?}"
        );
    }
}
