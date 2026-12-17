use super::*;

fn failed(retries: i32, until: Option<u64>) -> Event {
    Event::JobFailed {
        job_key: 1,
        instance_key: 2,
        retries,
        worker: None,
        error_message: None,
        retry_backoff_until: until,
    }
}

/// #3274 review: a 10 s backoff applied at t=0 whose ack turns durable at
/// t=5 s must wake at the 10 s deadline (5 s remaining), not at 15 s.
#[test]
fn delayed_ack_wakes_at_the_absolute_deadline() {
    let delays = backoff_wake_delays_remaining(&[failed(2, Some(10_000))], 5_000);
    assert_eq!(delays, vec![Duration::from_millis(5_001)]);
}

#[test]
fn deadline_already_passed_wakes_after_slack_only() {
    let delays = backoff_wake_delays_remaining(&[failed(1, Some(10_000))], 20_000);
    assert_eq!(delays, vec![Duration::from_millis(1)]);
}

#[test]
fn no_wake_without_deadline_or_retries() {
    let events = [failed(2, None), failed(0, Some(10_000))];
    assert!(backoff_wake_delays_remaining(&events, 0).is_empty());
}
