//! #4020, #4043: bounded admission of client commands to the propose batcher.
//!
//! The native Windows job runs this whole module (`raft-windows.yml`).

use std::collections::BTreeMap;
use std::hash::{BuildHasher, BuildHasherDefault, DefaultHasher};
use std::time::Duration;

use nano_server_storage::caller_scope;
use nanobpmn_engine_core::{Event, ExportingPhase, ProcessInstanceState};

use super::*;

/// #4020: a client command that outlived its queue deadline is never
/// proposed: it gets the retryable `Overloaded` rejection, and its lane's
/// depth and observed wait are kept current for the admission gate.
#[test]
fn admit_submission_sheds_a_client_command_past_its_queue_deadline() {
    let cmd = ReplicatedCommand::new(
        Command::CancelInstance {
            instance_key: 1,
            terminate_suspended: false,
        },
        0,
    );
    let lane = Arc::new(LaneStats::default());
    lane.depth.store(2, Ordering::Relaxed);
    let queued = std::time::Instant::now() - std::time::Duration::from_millis(50);
    let (tx, mut rx) = tokio::sync::oneshot::channel();
    let mut subs = Vec::new();
    let stale = Submission::with_admission(
        cmd.clone(),
        tx,
        queued,
        Some(queued + std::time::Duration::from_millis(10)),
        Some(Arc::clone(&lane)),
    );
    assert_eq!(admit_submission(stale, u64::MAX, &mut subs), 0);
    assert!(subs.is_empty(), "a shed command is never proposed");
    assert!(matches!(rx.try_recv(), Ok(Err(ProposeError::Overloaded))));
    assert_eq!(lane.depth.load(Ordering::Relaxed), 1);
    assert!(lane.last_wait_ms.load(Ordering::Relaxed) >= 50);
    // Engine-generated work (no deadline) is never shed, however old.
    let (tx, _rx) = tokio::sync::oneshot::channel();
    let old = Submission::with_admission(cmd, tx, queued, None, Some(Arc::clone(&lane)));
    assert!(admit_submission(old, u64::MAX, &mut subs) > 0);
    assert_eq!(subs.len(), 1);
    assert_eq!(lane.depth.load(Ordering::Relaxed), 0);
}

/// #4043: at the final proposal boundary an expired or withdrawn command is
/// answered `Overloaded` and left out, the survivors keep their own response
/// slot, and a claimed command can no longer be withdrawn.
#[test]
fn claim_for_proposal_keeps_commands_and_responders_paired() {
    let now = std::time::Instant::now();
    let later = Some(now + std::time::Duration::from_secs(60));
    let (mut subs, mut rxs, mut claims) = (vec![], vec![], vec![]);
    // 0: live, 1: expired, 2: withdrawn, 3: engine work without a deadline.
    for (key, deadline) in [(0, later), (1, Some(now)), (2, later), (3, None)] {
        let item = ReplicatedCommand::new(
            Command::CancelInstance {
                instance_key: key,
                terminate_suspended: false,
            },
            0,
        );
        let (tx, rx) = tokio::sync::oneshot::channel();
        let sub = Submission::with_admission(item, tx, now, deadline, None);
        claims.push(sub.claim());
        subs.push(sub);
        rxs.push(rx);
    }
    assert!(claims[2].try_cancel());
    let (items, subs) = claim_for_proposal(subs);
    let keys: Vec<u64> = items
        .iter()
        .map(|i| match i.command {
            Command::CancelInstance { instance_key, .. } => instance_key,
            _ => u64::MAX,
        })
        .collect();
    assert_eq!(keys, [0, 3]);
    for shed in [1, 2] {
        assert!(matches!(
            rxs[shed].try_recv(),
            Ok(Err(ProposeError::Overloaded))
        ));
    }
    assert!(
        !claims[0].try_cancel(),
        "a proposed command is not withdrawn"
    );
    for sub in subs {
        sub.reject(ProposeError::Leader);
    }
    for kept in [0, 3] {
        assert!(matches!(
            rxs[kept].try_recv(),
            Ok(Err(ProposeError::Leader))
        ));
    }
}

/// #4043: withdrawing a queued command frees it while its lane entry is still
/// stuck behind a stalled write, and the batcher then answers and skips the
/// entry, before or after the gates.
#[test]
fn a_withdrawn_submission_holds_no_command_and_is_never_batched() {
    let submission = || {
        let item = ReplicatedCommand::new(deploy_command(), 0);
        let (tx, rx) = tokio::sync::oneshot::channel();
        (Submission::new(item, tx), rx)
    };
    let (sub, mut rx) = submission();
    assert!(sub.claim().try_cancel());
    assert_eq!(sub.bytes(), None, "the command is gone from the lane");
    let mut subs = Vec::new();
    assert_eq!(admit_submission(sub, u64::MAX, &mut subs), 0);
    assert!(matches!(rx.try_recv(), Ok(Err(ProposeError::Overloaded))));

    // Withdrawn between its admission and the proposal.
    let (kept, _kept_rx) = submission();
    let (sub, mut rx) = submission();
    let claim = sub.claim();
    assert!(admit_submission(sub, u64::MAX, &mut subs) > 0);
    assert!(admit_submission(kept, u64::MAX, &mut subs) > 0);
    assert!(claim.try_cancel());
    let (items, subs) = claim_for_proposal(subs);
    assert_eq!((items.len(), subs.len()), (1, 1));
    assert!(matches!(rx.try_recv(), Ok(Err(ProposeError::Overloaded))));
}

/// #4043: stamping waits on the engine actor, so it is bounded by the queue
/// deadline that started before it, and refuses the command unapplied.
#[tokio::test]
async fn stamping_behind_a_stalled_engine_is_bounded_by_the_deadline() {
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let (gate_tx, gate_rx) = std::sync::mpsc::channel::<()>();
    engine.spawn_job(move |_| {
        let _ = gate_rx.recv();
    });
    let command = Command::CancelInstance {
        instance_key: 1,
        terminate_suspended: false,
    };
    assert!(nanobpmn_engine_core::Engine::command_may_cascade_soft_jobs(
        &command
    ));
    let policy = nano_server_runtime::command_admission::CommandAdmission {
        max_wait_ms: 30,
        max_depth: 0,
    };
    let deadline = std::time::Instant::now() + std::time::Duration::from_millis(30);
    let stamped = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        stamp_for_proposal(&engine, command, policy, Some(deadline)),
    )
    .await
    .expect("answered while the engine is still stalled");
    assert!(matches!(stamped, Err(ProposeError::Overloaded)));
    gate_tx.send(()).expect("release");
}

/// #4043: a client command queued behind a stalled `client_write` is answered
/// `Overloaded` at its deadline, not when the batcher gets back to the lane,
/// and is never applied afterwards.
#[tokio::test]
async fn a_stalled_raft_write_never_delays_the_overload_answer() {
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let part = Arc::new(
        RaftPartition::bootstrap_single(0, 0, "http://self".into(), engine.clone())
            .await
            .expect("bootstrap single-voter raft"),
    );
    let deploy = |id: &str| {
        let proc = ProcessBuilder::new(id)
            .start_event("s")
            .end_event("e")
            .connect("s", "e")
            .build()
            .expect("valid process");
        Command::DeployProcess(proc)
    };
    let (gate_tx, gate_rx) = std::sync::mpsc::channel::<()>();
    engine.spawn_job(move |_| {
        let _ = gate_rx.recv();
    });
    // Engine-generated work occupies the batcher: its apply is stalled.
    let first = tokio::spawn({
        let (part, command) = (part.clone(), deploy("first"));
        async move { part.propose_result(command, 1).await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let budget = nano_server_runtime::command_admission::DEFAULT_MAX_QUEUE_WAIT;
    let shed = tokio::time::timeout(
        budget * 3,
        nano_server_storage::caller_scope::ingress(None, part.propose_result(deploy("shed"), 2)),
    )
    .await
    .expect("answered while the write is still stalled");
    assert!(matches!(shed, Err(ProposeError::Overloaded)));
    assert!(!first.is_finished(), "the earlier write is still stalled");
    gate_tx.send(()).expect("release");
    first.await.expect("join").expect("engine work is not shed");
    part.propose_result(deploy("last"), 3)
        .await
        .expect("the batcher resumes");
    let deployed = engine
        .with(|j| ["first", "shed", "last"].map(|id| j.state().processes.contains_key(id)))
        .await;
    assert_eq!(deployed, [true, false, true]);
}

/// One client command of the race, and how to recognise its effect.
#[derive(Clone, Copy, Debug)]
enum Raced {
    /// Waits on the low lane; starts the instance with business id `create-<n>`.
    Create(usize),
    /// Waits on the high lane; deploys the process `deploy-<n>`.
    Deploy(usize),
    /// Waits on the engine actor for its stamp, then on the high lane.
    Cancel(u64),
}

/// A process whose instances wait in a job, so each one stays observable.
fn waiting_process(id: &str) -> Command {
    let process = ProcessBuilder::new(id)
        .start_event("s")
        .service_task("t", "work")
        .end_event("e")
        .connect("s", "t")
        .connect("t", "e")
        .build()
        .expect("valid process");
    Command::DeployProcess(process)
}

fn create(business_id: String) -> Command {
    Command::CreateInstance {
        process_id: "waiting".into(),
        variables: BTreeMap::new(),
        tags: Vec::new(),
        business_id: Some(business_id),
        process_definition_key: None,
        version: None,
    }
}

impl Raced {
    fn command(self) -> Command {
        match self {
            Raced::Create(n) => create(format!("create-{n}")),
            Raced::Deploy(n) => waiting_process(&format!("deploy-{n}")),
            Raced::Cancel(instance_key) => Command::CancelInstance {
                instance_key,
                terminate_suspended: false,
            },
        }
    }

    /// Whether `events` report this command's own effect, not a neighbour's.
    fn answered_by(self, events: &[Event]) -> bool {
        events.iter().any(|event| match (self, event) {
            (Raced::Create(n), Event::ProcessInstanceCreated { business_id, .. }) => {
                *business_id == Some(format!("create-{n}"))
            }
            (Raced::Deploy(n), Event::ProcessDeployed { process, .. }) => {
                process.id == format!("deploy-{n}")
            }
            (Raced::Cancel(key), Event::ProcessInstanceTerminated { instance_key, .. }) => {
                *instance_key == key
            }
            _ => false,
        })
    }

    /// How often the command was applied, read from the engine.
    fn applied(self, journal: &Journal) -> usize {
        let state = journal.state();
        match self {
            Raced::Create(n) => {
                let id = Some(format!("create-{n}"));
                let started = state.instances.values();
                started.filter(|i| i.business_id == id).count()
            }
            Raced::Deploy(n) => usize::from(state.processes.contains_key(&format!("deploy-{n}"))),
            Raced::Cancel(key) => usize::from(
                state
                    .instances
                    .get(&key)
                    .is_none_or(|i| i.state != ProcessInstanceState::Active),
            ),
        }
    }
}

/// Client commands per partition, a third of each [`Raced`] kind.
const RACED: usize = 240;

/// The window the submissions, and so their queue deadlines, are spread over.
const SPREAD: Duration = Duration::from_millis(300);

/// What one race knows, so that a single failure is enough to diagnose it: each
/// report names the seed, the commands, their answers and what was applied.
struct Race {
    seed: u64,
    part: Arc<RaftPartition>,
    engine: DeepthiHandle,
    raced: Vec<Raced>,
    answers: Vec<Option<Result<ReplicatedItem, ProposeError>>>,
}

impl Race {
    /// How often each command was applied, `None` if the engine does not answer.
    async fn applied(&self) -> Option<Vec<usize>> {
        let commands = self.raced.clone();
        let read = self
            .engine
            .try_with(move |journal| commands.iter().map(|c| c.applied(journal)).collect());
        tokio::time::timeout(Duration::from_secs(10), read)
            .await
            .ok()
            .flatten()
    }

    /// What is wrong with `command`'s `answer`, given how often it was applied.
    fn violation(
        command: Raced,
        answer: Option<&Result<ReplicatedItem, ProposeError>>,
        applied: usize,
    ) -> Option<&'static str> {
        match answer {
            None => Some("never answered"),
            Some(Err(ProposeError::Overloaded)) => (applied != 0).then_some("shed AND applied"),
            Some(Err(_)) => Some("failed"),
            Some(Ok(item)) if item.error.is_some() => Some("rejected"),
            Some(Ok(item)) if !command.answered_by(&item.events) => Some("got another outcome"),
            Some(Ok(_)) => (applied != 1).then_some("not applied exactly once"),
        }
    }

    /// Fails the race. The stall must be released, or nothing can be read.
    async fn fail(&self, what: &str) -> ! {
        use std::fmt::Write as _;

        let applied = self.applied().await;
        let mut report = format!("seed {}: {what}\n", self.seed);
        {
            let metrics = self.part.raft.metrics();
            let m = metrics.borrow_watched();
            let _ = writeln!(
                report,
                "raft: {:?} in term {}, leader {:?}, last log {:?}, applied {:?}, running {:?}; \
                 lanes hold {}",
                m.state,
                m.current_term,
                m.current_leader,
                m.last_log_index,
                m.last_applied,
                m.running_state,
                self.part.batcher().queued(),
            );
        }
        for (n, (command, answer)) in self.raced.iter().zip(&self.answers).enumerate() {
            let times = applied.as_ref().map(|a| a[n]);
            let wrong = times.and_then(|times| Self::violation(*command, answer.as_ref(), times));
            let _ = writeln!(
                report,
                "{} {command:?}: applied {times:?}, answered {answer:?}",
                wrong.unwrap_or("-"),
            );
        }
        panic!("{report}");
    }
}

/// Races the deadlines of [`RACED`] commands against the batcher of a partition
/// whose engine is stalled until a `seed`-chosen part of them has expired.
async fn race_deadlines_against_the_batcher(seed: u64) {
    let random = |n: usize, below: u64| {
        BuildHasherDefault::<DefaultHasher>::default().hash_one((seed, n)) % below
    };
    let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
    let part = Arc::new(
        RaftPartition::bootstrap_single(0, 0, "http://self".into(), engine.clone())
            .await
            .expect("bootstrap single-voter raft"),
    );
    let mut race = Race {
        seed,
        part: Arc::clone(&part),
        engine: engine.clone(),
        raced: Vec::new(),
        answers: Vec::new(),
    };
    if let Err(e) = part.propose_result(waiting_process("waiting"), 1).await {
        race.fail(&format!("the first deploy failed: {e:?}")).await;
    }
    for n in 0..RACED {
        let command = match n % 3 {
            0 => Raced::Create(n),
            1 => Raced::Deploy(n),
            _ => {
                let started = part.propose_result(create(format!("cancel-{n}")), 1).await;
                let key = started.as_ref().ok().and_then(|item| {
                    item.events.iter().find_map(|event| match event {
                        Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
                        _ => None,
                    })
                });
                match key {
                    Some(key) => Raced::Cancel(key),
                    None => {
                        race.fail(&format!("no instance to cancel for {n}: {started:?}"))
                            .await
                    }
                }
            }
        };
        race.raced.push(command);
        race.answers.push(None);
    }

    let (release, stalled) = std::sync::mpsc::channel::<()>();
    engine.spawn_job(move |_| {
        let _ = stalled.recv();
    });
    let (answer, mut answers) = tokio::sync::mpsc::unbounded_channel();
    let mut internal = Vec::new();
    for (n, command) in race.raced.iter().copied().enumerate() {
        let delay = Duration::from_micros(random(n, SPREAD.as_micros() as u64));
        let (submitter, answer) = (Arc::clone(&part), answer.clone());
        tokio::spawn(caller_scope::ingress(None, async move {
            tokio::time::sleep(delay).await;
            let result = submitter.propose_result(command.command(), 2).await;
            let _ = answer.send((n, result));
        }));
        // Engine work is never shed. It takes entries of its own, so it splits
        // the backlog into many writes and the drain overlaps the deadlines.
        if n % 8 == 0 {
            let part = Arc::clone(&part);
            internal.push(tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                let phase = ExportingPhase::Exporting;
                let command = Command::SetExportingPhase { phase, revision: 0 };
                part.propose_result(command, 2).await
            }));
        }
    }
    drop(answer);

    // The release follows the deadlines, not a clock, so that a slow machine
    // still releases the stall among them.
    let expire_first = 1 + random(RACED, RACED as u64 / 2) as usize;
    let mut release = Some(release);
    let mut answered = 0;
    while answered < RACED {
        let (n, result) = match tokio::time::timeout(Duration::from_secs(60), answers.recv()).await
        {
            Ok(Some(answer)) => answer,
            stuck => {
                drop(release.take());
                let what = format!("after {answered} answers, no more: {stuck:?}");
                race.fail(&what).await
            }
        };
        if let Some(first) = race.answers[n].replace(result) {
            drop(release.take());
            race.fail(&format!("command {n} was answered twice, first {first:?}"))
                .await;
        }
        answered += 1;
        if answered == expire_first {
            let early = race.answers.iter().flatten();
            let early = early.filter(|r| !matches!(r, Err(ProposeError::Overloaded)));
            let early = early.count();
            drop(release.take());
            if early > 0 {
                let what = format!("{early} of {answered} answers came not from the deadline");
                race.fail(&format!("{what} during the stall")).await;
            }
        }
    }
    for work in internal {
        match work.await {
            Ok(Ok(ReplicatedItem { error: None, .. })) => {}
            other => race.fail(&format!("engine work got {other:?}")).await,
        }
    }

    // Withdrawn entries leave their lane when the batcher gets to them.
    let drained = tokio::time::timeout(Duration::from_secs(60), async {
        while part.batcher().queued() > 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    if drained.await.is_err() {
        race.fail("lane depth does not return to zero").await;
    }
    // Behind this entry, nothing dequeued before it can still be applied.
    if let Err(e) = part.propose_result(create("last".into()), 3).await {
        race.fail(&format!("the batcher no longer runs: {e:?}"))
            .await;
    }
    if part.batcher().queued() != 0 {
        race.fail("a lane slot leaked").await;
    }

    let Some(applied) = race.applied().await else {
        race.fail("the engine does not answer").await
    };
    for ((command, answer), applied) in race.raced.iter().zip(&race.answers).zip(applied) {
        if let Some(wrong) = Race::violation(*command, answer.as_ref(), applied) {
            race.fail(&format!("{command:?} {wrong}")).await;
        }
    }
}

/// #4781: whichever of the deadline timer and the batcher wins a command, its
/// answer is the truth: `Overloaded` was never applied, anything else carries
/// the command's own outcome, and no lane slot leaks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn racing_deadlines_against_the_batcher_never_misreports_a_command() {
    // Side by side, since each waits out the process-wide queue budget.
    let races = (0..6).map(|seed| tokio::spawn(race_deadlines_against_the_batcher(seed)));
    for race in races.collect::<Vec<_>>() {
        race.await.expect("the race holds");
    }
}

/// #4781: a sole voter leads by the time its bootstrap returns, so the first
/// command is never refused as leaderless. The volatile bootstrap returned while
/// the election was still in flight, which failed the race above now and then.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_single_voter_leads_when_its_bootstrap_returns() {
    for round in 0..200 {
        let engine = DeepthiHandle::spawn(Journal::in_memory_partition(0), 0, None);
        let part = RaftPartition::bootstrap_single(0, 0, "http://self".into(), engine)
            .await
            .expect("bootstrap");
        let leader = part.raft.metrics().borrow_watched().current_leader;
        assert_eq!(leader, Some(0), "round {round}: leaderless after bootstrap");
        part.raft.shutdown().await.expect("shutdown");
    }
}
