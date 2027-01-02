//! #4156: a former leader that restarts must follow the leader the others
//! elected meanwhile. openraft 0.10 has it campaign in a higher term at once,
//! without a pre-vote. The others refuse it, but their leader steps down when it
//! meets the higher vote on its replication stream, and the partition has no
//! leader until the next election.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

use openraft::raft::{AppendEntriesRequest, VoteRequest, VoteResponse};

use super::*;
use crate::oraft::LogId;
use crate::raft_net::{
    BoxFuture, LocalCluster, RaftRpcRequest, RaftRpcResponse, TransportError, sender_of,
};

const MEMBERS: u64 = 3;
/// The highest id: its vote is above another member's vote of the same term.
const FORMER: NodeId = 2;

/// Delivers RPCs in-process and counts the votes that [`FORMER`] asks for.
#[derive(Clone, Default)]
struct CountVotes {
    inner: LocalCluster,
    votes_asked: Arc<AtomicU64>,
    /// The others run a release without pre-vote.
    old_peers: Arc<AtomicBool>,
    /// Members that no RPC reaches.
    cut_off: Arc<Mutex<BTreeSet<NodeId>>>,
    /// Answers to [`FORMER`]'s pre-votes that were given before it asked.
    early_answers: Arc<Mutex<BTreeMap<NodeId, VoteResponse<RaftConfig>>>>,
    /// [`FORMER`] hears from the leader with this vote before it gets an early
    /// answer.
    successor: Arc<Mutex<Option<Vote>>>,
}

impl CountVotes {
    fn cut_off(&self, ids: &[NodeId]) {
        *self.cut_off.lock().expect("lock") = ids.iter().copied().collect();
    }
}

impl RaftTransport for CountVotes {
    fn send<'a>(
        &'a self,
        target: NodeId,
        partition: u64,
        req: RaftRpcRequest,
    ) -> BoxFuture<'a, Result<RaftRpcResponse, TransportError>> {
        if sender_of(&req) == Some(FORMER) && matches!(req, RaftRpcRequest::Vote(_)) {
            self.votes_asked.fetch_add(1, Ordering::SeqCst);
        }
        if matches!(req, RaftRpcRequest::PreVote(_)) && self.old_peers.load(Ordering::SeqCst) {
            return Box::pin(async { Err(TransportError("cannot decode a pre-vote".into())) });
        }
        if self.cut_off.lock().expect("lock").contains(&target) {
            return Box::pin(async { Err(TransportError("cut off".into())) });
        }
        if sender_of(&req) == Some(FORMER)
            && matches!(req, RaftRpcRequest::PreVote(_))
            && let Some(early) = self.early_answers.lock().expect("lock").get(&target)
        {
            let early = RaftRpcResponse::PreVote(early.clone());
            let Some(vote) = *self.successor.lock().expect("lock") else {
                return Box::pin(async { Ok(early) });
            };
            self.cut_off(&[]);
            return Box::pin(async move {
                let heartbeat = AppendEntriesRequest {
                    vote,
                    prev_log_id: None,
                    entries: Vec::new(),
                    leader_commit: None,
                };
                let heartbeat = RaftRpcRequest::AppendEntries(heartbeat);
                self.inner.send(FORMER, partition, heartbeat).await?;
                Ok(early)
            });
        }
        self.inner.send(target, partition, req)
    }

    fn peer_lacks<'a>(&'a self, _target: NodeId, _feature: &'static str) -> BoxFuture<'a, bool> {
        Box::pin(async { self.old_peers.load(Ordering::SeqCst) })
    }
}

async fn boot(dir: &Path, id: NodeId, transport: &CountVotes) -> (RaftPartition, DeepthiHandle) {
    let dir = dir.join(id.to_string());
    std::fs::create_dir_all(&dir).expect("a directory");
    let engine = durable_engine(&dir.join("journal"));
    let part = RaftPartition::bootstrap_member(
        id,
        0,
        engine.clone(),
        Arc::new(transport.clone()),
        Some(dir.join("raft")),
    )
    .await
    .expect("boot member");
    transport.inner.register(0, id, part.raft.clone());
    (part, engine)
}

fn leader_of(part: &RaftPartition) -> Option<NodeId> {
    part.raft.metrics().borrow_watched().current_leader
}

type Members = Vec<(RaftPartition, DeepthiHandle)>;

/// Three members led by [`FORMER`], the last of them.
async fn led_by_former(dir: &Path, transport: &CountVotes) -> Members {
    let mut members = Vec::new();
    for id in 0..MEMBERS {
        members.push(boot(dir, id, transport).await);
    }
    let nodes = (0..MEMBERS).map(|id| (id, BasicNode::new(format!("local-{id}"))));
    let former = usize::try_from(FORMER).expect("an index");
    members[former]
        .0
        .initialize(nodes.collect())
        .await
        .expect("form group");
    // A member learns who leads before it gets the membership. Without that it is
    // no voter, and could not replace the leader.
    let applied = |p: &RaftPartition| p.raft.metrics().borrow_watched().last_applied;
    let leads = || {
        let end = applied(&members[former].0);
        end.is_some_and(|end| end.index > 0)
            && members
                .iter()
                .all(|(p, _)| leader_of(p) == Some(FORMER) && applied(p) == end)
    };
    assert!(wait_until(20_000, leads).await, "the first leader");
    members
}

/// Kills [`FORMER`], the last member.
async fn kill_former(members: &mut Members, transport: &CountVotes) {
    let (part, engine) = members.pop().expect("the former leader");
    transport.inner.unregister(0, FORMER);
    part.crash().await.expect("crash");
    drop(part);
    shutdown_engine(engine).await;
}

async fn stop(members: Members, dir: &Path) {
    for (part, engine) in members {
        part.crash().await.expect("crash");
        drop(part);
        shutdown_engine(engine).await;
    }
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_former_leader_follows_the_new_leader() {
    let dir = unique_log_dir("4156-restarted-leader");
    let transport = CountVotes::default();
    let mut members = led_by_former(&dir, &transport).await;
    kill_former(&mut members, &transport).await;
    let former = members.len();
    let replaced = || {
        let leader = leader_of(&members[0].0);
        leader.is_some_and(|l| l != FORMER) && leader_of(&members[1].0) == leader
    };
    assert!(wait_until(20_000, replaced).await, "a new leader");

    transport.votes_asked.store(0, Ordering::SeqCst);
    members.push(boot(&dir, FORMER, &transport).await);
    let follows = || {
        let leader = leader_of(&members[former].0);
        leader.is_some_and(|l| l != FORMER) && leader_of(&members[0].0) == leader
    };
    assert!(wait_until(20_000, follows).await, "it follows");
    assert_eq!(
        transport.votes_asked.load(Ordering::SeqCst),
        0,
        "the restarted member campaigned against a working leader"
    );

    stop(members, &dir).await;
}

/// Restarts [`FORMER`] while nobody has an election timer, so that only the
/// member's own question to the voters can make it lead. Answers how long it
/// took to ask for its first vote.
async fn restart_without_timers(
    members: &mut Members,
    dir: &Path,
    transport: &CountVotes,
) -> std::time::Duration {
    for (part, _) in members.iter() {
        part.raft.runtime_config().elect(false);
    }
    kill_former(members, transport).await;
    transport.votes_asked.store(0, Ordering::SeqCst);
    let started = std::time::Instant::now();
    members.push(boot(dir, FORMER, transport).await);
    let former = &members.last().expect("the former leader").0;
    former.raft.runtime_config().elect(false);
    let asked = || transport.votes_asked.load(Ordering::SeqCst) > 0;
    assert!(wait_until(20_000, asked).await, "it never campaigned");
    let waited = started.elapsed();
    let leads = || members.iter().all(|(p, _)| leader_of(p) == Some(FORMER));
    assert!(wait_until(20_000, leads).await, "it leads again");
    waited
}

/// #5282: nobody replaced it, so it does not wait for an election timer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_leader_without_a_successor_leads_again_without_a_timer() {
    let dir = unique_log_dir("5282-resumed-leader");
    let transport = CountVotes::default();
    let mut members = led_by_former(&dir, &transport).await;
    restart_without_timers(&mut members, &dir, &transport).await;
    stop(members, &dir).await;
}

/// #5282: members on openraft 0.9 cannot be asked and refuse every vote within
/// the old leader's lease. It campaigns when that lease has ended, before any
/// of them may.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_leader_among_old_members_campaigns_when_its_lease_ended() {
    let dir = unique_log_dir("5282-old-peers");
    let transport = CountVotes::default();
    let mut members = led_by_former(&dir, &transport).await;
    transport.old_peers.store(true, Ordering::SeqCst);
    let waited = restart_without_timers(&mut members, &dir, &transport).await;
    let lease = members[0].0.raft.config().election_timeout_max;
    assert!(
        waited >= std::time::Duration::from_millis(lease),
        "asked for a vote that they refuse, after {waited:?}"
    );
    stop(members, &dir).await;
}

/// #5282: a member that once copied a leader's log keeps the evidence on disk and
/// starts with its elections off until its membership is known to be current.
/// That must not cost it the early campaign.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_leader_with_old_copy_evidence_leads_again_without_a_timer() {
    let dir = unique_log_dir("5282-copy-evidence");
    let transport = CountVotes::default();
    let mut members = led_by_former(&dir, &transport).await;
    for (part, _) in &members {
        part.raft.runtime_config().elect(false);
    }
    kill_former(&mut members, &transport).await;
    let raft_dir = dir.join(FORMER.to_string()).join("raft");
    let state_file = raft_dir.join("state.json");
    let state = std::fs::read(&state_file).expect("the log's state");
    let mut state: serde_json::Value = serde_json::from_slice(&state).expect("JSON");
    state["copy"] = serde_json::json!({ "source": [0, 0], "committed": null });
    std::fs::write(&state_file, state.to_string()).expect("write the evidence");
    let planted = crate::raft_logstore::peek_copy_evidence(&raft_dir).expect("readable");
    assert!(planted.is_some());

    transport.votes_asked.store(0, Ordering::SeqCst);
    members.push(boot(&dir, FORMER, &transport).await);
    let former = &members[2].0;
    assert!(former.raft.runtime_config().is_elect_enabled());
    former.raft.runtime_config().elect(false);
    let leads = || members.iter().all(|(p, _)| leader_of(p) == Some(FORMER));
    assert!(wait_until(20_000, leads).await, "it leads again");
    stop(members, &dir).await;
}

/// Where the log of `part` ends.
async fn last_log(part: &RaftPartition) -> Option<LogId> {
    let end = part.raft.with_raft_state(|s| s.log_ids.last().copied());
    end.await.expect("a running member")
}

/// Both voters answer that they elected nobody since `term`, and then elect
/// member 0, which cannot reach [`FORMER`].
async fn replace_after_early_answers(
    members: &Members,
    transport: &CountVotes,
    term: u64,
    last: Option<LogId>,
) {
    for voter in [0, 1] {
        let ask = VoteRequest::new(Vote::new(term + 1, FORMER), last);
        let reply = transport
            .inner
            .send(voter, 0, RaftRpcRequest::PreVote(ask))
            .await
            .expect("an answer");
        let RaftRpcResponse::PreVote(reply) = reply else {
            panic!("not a pre-vote answer: {reply:?}");
        };
        assert_eq!(reply.vote, Vote::new_committed(term, FORMER));
        let mut early = transport.early_answers.lock().expect("lock");
        early.insert(voter, reply);
    }
    transport.cut_off(&[FORMER]);
    let replaced = async {
        while leader_of(&members[0].0) != Some(0) {
            let elect = members[0].0.raft.trigger().elect(true).await;
            elect.expect("campaign");
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    };
    let replaced = tokio::time::timeout(std::time::Duration::from_secs(20), replaced);
    replaced.await.expect("a successor");
}

/// #5282: the successor reaches the restarted leader while the voters' outdated
/// answers are still on their way. The answers must not make it campaign: its
/// higher term would depose the successor.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outdated_answers_do_not_depose_a_successor_it_already_follows() {
    let dir = unique_log_dir("5282-followed-successor");
    let transport = CountVotes::default();
    let mut members = led_by_former(&dir, &transport).await;
    let term = members[2].0.raft.metrics().borrow_watched().current_term;
    let last = last_log(&members[2].0).await;
    for (part, _) in &members {
        part.raft.runtime_config().elect(false);
    }
    kill_former(&mut members, &transport).await;
    replace_after_early_answers(&members, &transport, term, last).await;
    let vote = members[0].0.raft.metrics().borrow_watched().vote;
    assert!(vote.committed);
    *transport.successor.lock().expect("lock") = Some(vote);

    transport.votes_asked.store(0, Ordering::SeqCst);
    members.push(boot(&dir, FORMER, &transport).await);
    let former = &members[2].0;
    former.raft.runtime_config().elect(false);
    let follows = || leader_of(former) == Some(0);
    assert!(wait_until(20_000, follows).await, "it follows");
    // Past the last moment at which it would campaign by itself.
    let lease = former.raft.config().election_timeout_max;
    tokio::time::sleep(std::time::Duration::from_millis(lease + 500)).await;
    assert_eq!(transport.votes_asked.load(Ordering::SeqCst), 0);
    for (part, _) in &members {
        assert_eq!(part.raft.metrics().borrow_watched().vote, vote);
    }
    stop(members, &dir).await;
}

/// #5282: both voters answer that they elected nobody, and then elect one of
/// them, which commits an entry. The restarted leader campaigns on the outdated
/// answers. The voters refuse it by its log, so the entry survives and no member
/// without it leads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_voter_that_answers_and_then_elects_another_keeps_its_entries() {
    let dir = unique_log_dir("5282-outdated-answers");
    let transport = CountVotes::default();
    let mut members = led_by_former(&dir, &transport).await;
    let term = members[2].0.raft.metrics().borrow_watched().current_term;
    let last = last_log(&members[2].0).await;
    for (part, _) in &members {
        part.raft.runtime_config().elect(false);
    }
    kill_former(&mut members, &transport).await;

    replace_after_early_answers(&members, &transport, term, last).await;
    let write = members[0].0.propose(deploy_command(), 1_000);
    write.await.expect("the successor commits");
    let committed = last_log(&members[0].0).await.expect("an entry");
    assert!(Some(committed) > last);

    transport.votes_asked.store(0, Ordering::SeqCst);
    members.push(boot(&dir, FORMER, &transport).await);
    let former = &members[2].0;
    former.raft.runtime_config().elect(false);
    let asked = || transport.votes_asked.load(Ordering::SeqCst) >= 2;
    assert!(wait_until(20_000, asked).await, "it campaigns");
    let refused = last_log(former).await;
    assert_eq!(refused, last, "it lacks the entry");
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert_ne!(
        leader_of(former),
        Some(FORMER),
        "it leads without the entry"
    );

    transport.cut_off(&[]);
    for (part, _) in &members {
        part.raft.runtime_config().elect(true);
    }
    let agree = || {
        let leader = leader_of(&members[0].0);
        let applied = |p: &RaftPartition| p.raft.metrics().borrow_watched().last_applied;
        leader.is_some()
            && members
                .iter()
                .all(|(p, _)| leader_of(p) == leader && applied(p) >= Some(committed))
    };
    assert!(wait_until(20_000, agree).await, "one leader, one log");
    for (part, _) in &members {
        let kept = part
            .raft
            .with_raft_state(move |s| s.log_ids.get(committed.index));
        // A purged entry was applied, which `agree` has checked.
        let kept = kept.await.expect("a running member");
        assert!(kept.is_none_or(|kept| kept == committed), "{kept:?}");
    }
    stop(members, &dir).await;
}

/// #5282: the leader stops in the middle of a membership change. The majority of
/// the old voters is not enough to lead again; the new voters must agree too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_restarted_in_a_joint_membership_needs_both_majorities() {
    const NEW: [NodeId; 2] = [3, 4];
    let dir = unique_log_dir("5282-joint");
    let transport = CountVotes::default();
    let mut members = led_by_former(&dir, &transport).await;
    let mut new = Vec::new();
    for id in NEW {
        new.push(boot(&dir, id, &transport).await);
        let node = BasicNode::new(format!("local-{id}"));
        let added = members[2].0.raft.add_learner(id, node, true).await;
        added.expect("a caught-up learner");
    }

    // The joint entry reaches the old voters only, so it cannot commit.
    transport.cut_off(&NEW);
    let raft = members[2].0.raft.clone();
    let change = tokio::spawn(async move {
        let voters = BTreeSet::from([FORMER, NEW[0], NEW[1]]);
        raft.change_membership(voters, true).await
    });
    let joint = |p: &RaftPartition| {
        let config = p.raft.metrics().borrow_watched().membership_config.clone();
        config.membership().get_joint_config().len() == 2
    };
    let held = || members.iter().all(|(p, _)| joint(p));
    assert!(wait_until(20_000, held).await, "the joint membership");
    for (part, _) in members.iter().chain(&new) {
        part.raft.runtime_config().elect(false);
    }
    kill_former(&mut members, &transport).await;
    assert!(change.await.expect("join").is_err(), "it never committed");

    transport.votes_asked.store(0, Ordering::SeqCst);
    members.push(boot(&dir, FORMER, &transport).await);
    let former = &members[2].0;
    former.raft.runtime_config().elect(false);
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert_eq!(
        transport.votes_asked.load(Ordering::SeqCst),
        0,
        "it campaigned with a majority of the old voters only"
    );
    assert_eq!(leader_of(former), None);

    transport.cut_off(&[]);
    let leads = || {
        let mut all = members.iter().chain(&new);
        all.all(|(p, _)| leader_of(p) == Some(FORMER) && joint(p))
    };
    assert!(wait_until(20_000, leads).await, "both majorities elect it");
    members.extend(new);
    stop(members, &dir).await;
}
