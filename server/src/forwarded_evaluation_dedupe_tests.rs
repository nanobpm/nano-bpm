use super::*;

fn run(c: Claim<u32>) -> Runner<u32> {
    match c {
        Claim::Run(r) => r,
        _ => panic!("expected Run"),
    }
}

#[tokio::test]
async fn a_duplicate_waits_for_the_first_outcome_and_never_runs_again() {
    let d = ForwardedEvaluationDedupe::<u32>::default();
    let now = Instant::now();
    let r = run(d.claim("a", false, now));
    let Claim::Wait(rx) = d.claim("a", false, now) else {
        panic!("a duplicate must not run");
    };
    let waiter = tokio::spawn(await_outcome(rx));
    d.publish(r, 7, 4);
    assert_eq!(waiter.await.unwrap(), Some(7));
}

#[tokio::test]
async fn a_recovery_returns_the_committed_outcome() {
    let d = ForwardedEvaluationDedupe::<u32>::default();
    let now = Instant::now();
    d.publish(run(d.claim("a", false, now)), 3, 4);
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

#[tokio::test]
async fn capacity_never_evicts_an_in_flight_claim() {
    let d = ForwardedEvaluationDedupe::<u32>::new(Duration::from_secs(600), 2);
    let now = Instant::now();
    let first = run(d.claim("a", false, now));
    let _second = run(d.claim("b", false, now));
    // Full of in-flight claims: a new id is refused, not run.
    assert!(matches!(d.claim("c", false, now), Claim::Busy));
    // A duplicate of the in-flight id still waits; it never runs again.
    let Claim::Wait(rx) = d.claim("a", false, now) else {
        panic!("in-flight claim evicted");
    };
    d.publish(first, 7, 1);
    assert_eq!(await_outcome(rx).await, Some(7));
    // A finished entry can now make room, the in-flight one cannot.
    assert!(matches!(d.claim("c", false, now), Claim::Run(_)));
    assert!(matches!(d.claim("b", false, now), Claim::Wait(_)));
    assert!(matches!(d.claim("a", true, now), Claim::Unknown));
}

#[test]
fn the_ttl_never_evicts_an_in_flight_claim() {
    let d = ForwardedEvaluationDedupe::<u32>::new(Duration::from_secs(10), 16);
    let t0 = Instant::now();
    let _pending = run(d.claim("a", false, t0));
    assert!(matches!(
        d.claim("a", false, t0 + Duration::from_secs(60)),
        Claim::Wait(_)
    ));
}

#[test]
fn a_recovery_frame_without_an_id_is_never_applied() {
    let d = ForwardedEvaluationDedupe::<u32>::default();
    let now = Instant::now();
    assert!(matches!(
        d.claim_frame(None, true, now),
        Some(Claim::Unknown)
    ));
    assert!(d.claim_frame(None, false, now).is_none());
    assert!(matches!(
        d.claim_frame(Some("a"), false, now),
        Some(Claim::Run(_))
    ));
}

#[tokio::test]
async fn an_outcome_over_the_byte_budget_is_kept_as_unknown_not_reapplied() {
    let d = ForwardedEvaluationDedupe::<u32>::with_byte_budget(Duration::from_secs(600), 16, 10);
    let now = Instant::now();
    let r = run(d.claim("big", false, now));
    let Claim::Wait(waiter) = d.claim("big", false, now) else {
        panic!("a duplicate must not run");
    };
    d.publish(r, 1, 11);
    // A waiter already in flight still gets the outcome.
    assert_eq!(await_outcome(waiter).await, Some(1));
    assert_eq!(d.retained_bytes(), 0);
    // A later duplicate or recovery: unknown, never a re-run.
    for recover_only in [false, true] {
        let Claim::Wait(rx) = d.claim("big", recover_only, now) else {
            panic!("the id must stay recorded");
        };
        assert_eq!(await_outcome(rx).await, None);
    }
}

#[tokio::test]
async fn retained_bytes_stay_within_budget_by_unretaining_the_oldest() {
    let d = ForwardedEvaluationDedupe::<u32>::with_byte_budget(Duration::from_secs(600), 16, 10);
    let now = Instant::now();
    d.publish(run(d.claim("a", false, now)), 1, 6);
    d.publish(run(d.claim("b", false, now)), 2, 6);
    assert_eq!(d.retained_bytes(), 6);
    let Claim::Wait(a) = d.claim("a", false, now) else {
        panic!("evicted outcome keeps its id");
    };
    assert_eq!(await_outcome(a).await, None);
    let Claim::Wait(b) = d.claim("b", true, now) else {
        panic!("b retained");
    };
    assert_eq!(await_outcome(b).await, Some(2));
}

#[test]
fn removing_an_entry_releases_its_retained_bytes() {
    let d = ForwardedEvaluationDedupe::<u32>::with_byte_budget(Duration::from_secs(10), 1, 100);
    let t0 = Instant::now();
    d.publish(run(d.claim("a", false, t0)), 1, 7);
    assert_eq!(d.retained_bytes(), 7);
    // Capacity eviction.
    d.publish(run(d.claim("b", false, t0)), 2, 5);
    assert_eq!(d.retained_bytes(), 5);
    // TTL eviction.
    assert!(matches!(
        d.claim("b", true, t0 + Duration::from_secs(10)),
        Claim::Unknown
    ));
    assert_eq!(d.retained_bytes(), 0);
}
