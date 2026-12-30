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
    part.propose_result(waiting_process("waiting"), 1)
        .await
        .expect("deploy");
    let mut raced = Vec::new();
    for n in 0..RACED {
        raced.push(match n % 3 {
            0 => Raced::Create(n),
            1 => Raced::Deploy(n),
            _ => {
                let started = part.propose_result(create(format!("cancel-{n}")), 1).await;
                let events = started.expect("create").events;
                let key = events.iter().find_map(|event| match event {
                    Event::ProcessInstanceCreated { instance_key, .. } => Some(*instance_key),
                    _ => None,
                });
                Raced::Cancel(key.expect("an instance key"))
            }
        });
    }

    let (release, stalled) = std::sync::mpsc::channel::<()>();
    engine.spawn_job(move |_| {
        let _ = stalled.recv();
    });
    let (answer, mut answers) = tokio::sync::mpsc::unbounded_channel();
    let mut internal = Vec::new();
    for (n, command) in raced.iter().copied().enumerate() {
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
    let mut results: Vec<Option<_>> = raced.iter().map(|_| None).collect();
    let mut answered = 0;
    while answered < RACED {
        let (n, result) = tokio::time::timeout(Duration::from_secs(60), answers.recv())
            .await
            .expect("every command is answered")
            .expect("every submitter answers");
        assert!(results[n].replace(result).is_none(), "answered twice");
        answered += 1;
        if answered == expire_first {
            assert!(
                results
                    .iter()
                    .flatten()
                    .all(|r| matches!(r, Err(ProposeError::Overloaded))),
                "seed {seed}: only the deadline answers during the stall"
            );
            drop(release.take());
        }
    }
    for work in internal {
        let item = work.await.expect("join").expect("engine work is not shed");
        assert_eq!(item.error, None, "seed {seed}");
    }

    // Withdrawn entries leave their lane when the batcher gets to them.
    tokio::time::timeout(Duration::from_secs(60), async {
        while part.batcher().queued() > 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("lane depth returns to zero");
    // Behind this entry, nothing dequeued before it can still be applied.
    part.propose_result(create("last".into()), 3)
        .await
        .expect("the batcher still runs");
    assert_eq!(part.batcher().queued(), 0, "seed {seed}");

    let commands = raced.clone();
    let applied: Vec<usize> = engine
        .with(move |journal| commands.iter().map(|c| c.applied(journal)).collect())
        .await;
    for ((command, result), applied) in raced.into_iter().zip(results).zip(applied) {
        match result.expect("answered") {
            Err(ProposeError::Overloaded) => {
                assert_eq!(applied, 0, "seed {seed}: {command:?} was shed AND applied");
            }
            Ok(item) => {
                assert_eq!(item.error, None, "seed {seed}: {command:?}");
                assert!(
                    command.answered_by(&item.events),
                    "seed {seed}: {command:?} got another outcome: {:?}",
                    item.events
                );
                assert_eq!(applied, 1, "seed {seed}: {command:?}");
            }
            Err(other) => panic!("seed {seed}: {command:?} failed: {other}"),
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
