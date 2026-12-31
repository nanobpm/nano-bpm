//! Kani harness for the unhandled-error retry kernel (#4839). See
//! `formal/kani/README.md`.
use super::*;

/// A listener's job is created again exactly when a listener threw and the
/// rules are active; otherwise the listener changes nothing, and only an error
/// end event repeats its own throw.
#[kani::proof]
fn unhandled_error_retry_total_and_exact() {
    let active: bool = kani::any();
    let listener: bool = kani::any();
    let end_event: bool = kani::any();
    let retry = unhandled_error_retry(active, listener, end_event);
    assert_eq!(
        retry == UnhandledErrorRetry::ListenerJob,
        active && listener
    );
    if !(active && listener) {
        assert_eq!(retry == UnhandledErrorRetry::ErrorEndThrow, end_event);
        assert!(retry == unhandled_error_retry(!active, false, end_event));
    }
    kani::cover!(retry == UnhandledErrorRetry::ListenerJob && end_event);
    kani::cover!(retry == UnhandledErrorRetry::ErrorEndThrow && listener);
    kani::cover!(retry == UnhandledErrorRetry::ElementJob && listener);
}
