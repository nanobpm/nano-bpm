use super::*;

fn run(c: Claim<u32>) -> watch::Sender<Option<u32>> {
    match c {
        Claim::Run(tx) => tx,
        _ => panic!("expected Run"),
    }
}

#[tokio::test]
async fn a_duplicate_waits_for_the_first_outcome_and_never_runs_again() {
    let d = ForwardedEvaluationDedupe::<u32>::default();
    let now = Instant::now();
    let tx = run(d.claim("a", false, now));
    let Claim::Wait(rx) = d.claim("a", false, now) else {
        panic!("a duplicate must not run");
    };
    let waiter = tokio::spawn(await_outcome(rx));
    tx.send_replace(Some(7));
    assert_eq!(waiter.await.unwrap(), Some(7));
}

#[tokio::test]
async fn a_recovery_returns_the_committed_outcome() {
    let d = ForwardedEvaluationDedupe::<u32>::default();
    let now = Instant::now();
    let tx = run(d.claim("a", false, now));
    tx.send_replace(Some(3));
    drop(tx);
    let Claim::Wait(rx) = d.claim("a", true, now) else {
        panic!("recovery must find the outcome");
    };
    assert_eq!(await_outcome(rx).await, Some(3));
}

#[test]
fn a_recovery_for_an_unseen_id_is_never_applied() {
    let d = ForwardedEvaluationDedupe::<u32>::default();
    assert!(matches!(
        d.claim("never-sent", true, Instant::now()),
        Claim::Unknown
    ));
    assert_eq!(d.len(), 0);
}

#[tokio::test]
async fn a_vanished_runner_is_an_unknown_outcome() {
    let d = ForwardedEvaluationDedupe::<u32>::default();
    let now = Instant::now();
    drop(run(d.claim("a", false, now)));
    let Claim::Wait(rx) = d.claim("a", true, now) else {
        panic!("entry kept");
    };
    assert_eq!(await_outcome(rx).await, None);
}

#[test]
fn outcomes_expire_after_the_ttl() {
    let d = ForwardedEvaluationDedupe::<u32>::new(Duration::from_secs(10), 16);
    let t0 = Instant::now();
    drop(run(d.claim("a", false, t0)));
    assert!(matches!(
        d.claim("a", true, t0 + Duration::from_secs(9)),
        Claim::Wait(_)
    ));
    assert!(matches!(
        d.claim("a", true, t0 + Duration::from_secs(10)),
        Claim::Unknown
    ));
    assert_eq!(d.len(), 0);
}

#[test]
fn the_record_is_bounded_and_drops_the_oldest() {
    let d = ForwardedEvaluationDedupe::<u32>::new(Duration::from_secs(600), 2);
    let now = Instant::now();
    for id in ["a", "b", "c"] {
        drop(run(d.claim(id, false, now)));
    }
    assert_eq!(d.len(), 2);
    assert!(matches!(d.claim("a", true, now), Claim::Unknown));
    assert!(matches!(d.claim("c", true, now), Claim::Wait(_)));
}
