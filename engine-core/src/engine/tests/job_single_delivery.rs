//! Single-delivery invariant for activated jobs (#3189).
//!
//! An activated job must not be handed to a worker again until the engine has
//! emitted an event that releases its lock: `JobLockExpired`, or `JobFailed`
//! (a retry returns it to the pool). A second delivery without one of those is a
//! double activation: the same job running on two workers at once.
//!
//! The property drives random sequences of create, activate (volatile and
//! leased), lock expiry, complete and fail over one engine and checks every
//! activation against the set of jobs currently locked.
use std::collections::BTreeMap;

use proptest::prelude::*;

use super::*;

#[derive(Debug, Clone)]
enum Op {
    Create,
    Activate {
        max: usize,
        timeout: u64,
        lease: bool,
    },
    Advance {
        ms: u64,
    },
    Complete {
        pick: usize,
    },
    Fail {
        pick: usize,
        retries: i32,
    },
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        Just(Op::Create),
        (1usize..4, 1u64..50, any::<bool>()).prop_map(|(max, timeout, lease)| Op::Activate {
            max,
            timeout,
            lease
        }),
        (0u64..60).prop_map(|ms| Op::Advance { ms }),
        (0usize..8).prop_map(|pick| Op::Complete { pick }),
        (0usize..8, 0i32..3).prop_map(|(pick, retries)| Op::Fail { pick, retries }),
    ]
}

/// Removes from `locked` every job whose lock an event released.
fn release(locked: &mut BTreeMap<Key, Option<String>>, events: &[Event]) {
    for e in events {
        match e {
            Event::JobLockExpired { job_key, .. }
            | Event::JobFailed { job_key, .. }
            | Event::JobCompleted { job_key, .. } => {
                locked.remove(job_key);
            }
            _ => {}
        }
    }
}

fn run(ops: &[Op]) -> Result<(), TestCaseError> {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(linear_with_task()))
        .map_err(|e| TestCaseError::fail(format!("deploy: {e:?}")))?;
    let mut now = 0u64;
    // Each locked job with the lease token of its current activation, if leased.
    let mut locked: BTreeMap<Key, Option<String>> = BTreeMap::new();
    for op in ops {
        match op {
            Op::Create => {
                let _ = engine.apply_command(Command::create_instance("order"));
            }
            Op::Activate {
                max,
                timeout,
                lease,
            } => {
                let jobs = engine.activate_jobs_with_options(
                    "payment",
                    "w",
                    *max,
                    *timeout,
                    now,
                    crate::JobActivationOptions {
                        fetch_variables: Vec::new(),
                        with_lease: *lease,
                    },
                );
                for job in jobs {
                    prop_assert!(
                        locked.insert(job.key, job.lease_token.clone()).is_none(),
                        "job {} delivered again without a lock release",
                        job.key
                    );
                }
            }
            Op::Advance { ms } => {
                now += ms;
                let events = engine.expire_jobs(now);
                release(&mut locked, &events);
            }
            Op::Complete { pick } => {
                if let Some((&key, token)) = locked.iter().nth(*pick % locked.len().max(1)) {
                    let cmd = Command::complete_job(key).with_lease_token(token.clone());
                    let events = engine
                        .apply_command(cmd)
                        .map_err(|e| TestCaseError::fail(format!("settle {key}: {e:?}")))?;
                    release(&mut locked, &events);
                }
            }
            Op::Fail { pick, retries } => {
                if let Some((&key, token)) = locked.iter().nth(*pick % locked.len().max(1)) {
                    let cmd = Command::fail_job(key, *retries, "x").with_lease_token(token.clone());
                    let events = engine
                        .apply_command(cmd)
                        .map_err(|e| TestCaseError::fail(format!("settle {key}: {e:?}")))?;
                    release(&mut locked, &events);
                }
            }
        }
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn an_activated_job_is_not_delivered_again_until_its_lock_is_released(
        ops in proptest::collection::vec(op(), 1..60)
    ) {
        run(&ops)?;
    }
}

/// The deterministic shape of the perf-matrix redelivery: a completion that
/// reaches the engine after the lock expired. The second delivery is legal only
/// because `JobLockExpired` was emitted first, and the late completion of the
/// first worker then settles the job.
#[test]
fn a_redelivery_is_always_preceded_by_a_lock_expiry() {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(linear_with_task()))
        .unwrap();
    engine
        .apply_command(Command::create_instance("order"))
        .unwrap();
    let first = engine.activate_jobs("payment", "a", 1, 30_000, 0)[0].key;
    assert!(engine
        .activate_jobs("payment", "b", 1, 30_000, 10)
        .is_empty());
    let expired = engine.expire_jobs(30_000);
    assert!(expired
        .iter()
        .any(|e| matches!(e, Event::JobLockExpired { job_key, .. } if *job_key == first)));
    assert_eq!(
        engine.activate_jobs("payment", "b", 1, 30_000, 30_001)[0].key,
        first
    );
}

/// Deploys, creates one instance and returns the engine (#3205).
fn one_payment_job() -> Engine {
    let mut engine = Engine::new();
    engine
        .apply_command(Command::DeployProcess(linear_with_task()))
        .unwrap();
    engine
        .apply_command(Command::create_instance("order"))
        .unwrap();
    engine
}

fn completions(events: &[Event], key: Key) -> usize {
    events
        .iter()
        .filter(|e| matches!(e, Event::JobCompleted { job_key, .. } if *job_key == key))
        .count()
}

/// Zeebe parity (#3205), lease-less: Zeebe's `JobCompleteProcessor` checks only
/// that the job exists and is ACTIVATED, never which worker holds it. So after
/// expiry and redelivery to B, A's late completion is accepted and settles the
/// job; B's completion then targets a consumed job and is rejected NOT_FOUND.
/// Exactly one `JobCompleted` is emitted.
#[test]
fn late_completion_without_lease_settles_once_and_rejects_the_redelivery() {
    let mut engine = one_payment_job();
    let key = engine.activate_jobs("payment", "a", 1, 30_000, 0)[0].key;
    engine.expire_jobs(30_000);
    assert_eq!(
        engine.activate_jobs("payment", "b", 1, 30_000, 30_001)[0].key,
        key
    );
    let late_a = engine.apply_command(Command::complete_job(key)).unwrap();
    assert_eq!(completions(&late_a, key), 1);
    let b = engine.apply_command(Command::complete_job(key));
    assert!(
        matches!(b, Err(EngineError::JobNotFound { job_key }) if job_key == key),
        "{b:?}"
    );
}

/// With a lease (#3205): the redelivery issues a fresh token, so A's late
/// completion under its stale token is rejected (Camunda's job-lease fence) and
/// leaves the job activated for B, whose completion settles it. Exactly one
/// `JobCompleted` is emitted.
#[test]
fn late_completion_with_stale_lease_is_rejected_and_the_redelivery_settles() {
    let mut engine = one_payment_job();
    let lease = |engine: &mut Engine, worker: &str, now: u64| {
        let jobs = engine.activate_jobs_with_options(
            "payment",
            worker,
            1,
            30_000,
            now,
            crate::JobActivationOptions {
                fetch_variables: Vec::new(),
                with_lease: true,
            },
        );
        (jobs[0].key, jobs[0].lease_token.clone())
    };
    let (key, token_a) = lease(&mut engine, "a", 0);
    engine.expire_jobs(30_000);
    let (key_b, token_b) = lease(&mut engine, "b", 30_001);
    assert_eq!(key_b, key);
    assert_ne!(token_a, token_b);
    let late_a = engine.apply_command(Command::complete_job(key).with_lease_token(token_a));
    assert!(
        matches!(late_a, Err(EngineError::JobLeaseMismatch { job_key }) if job_key == key),
        "{late_a:?}"
    );
    let b = engine
        .apply_command(Command::complete_job(key).with_lease_token(token_b))
        .unwrap();
    assert_eq!(completions(&b, key), 1);
}
