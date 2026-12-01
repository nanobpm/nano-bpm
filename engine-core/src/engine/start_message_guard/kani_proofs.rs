//! Kani harness for the starting-message kernel (#2198). Run with
//! `formal/kani/check.sh start_message_guard_exact`.

use super::is_starting_message;

#[kani::proof]
fn start_message_guard_exact() {
    let start: Option<u64> = kani::any();
    let m: u64 = kani::any();
    let excluded = is_starting_message(start, m);
    // Excluded exactly when the candidate is the instance's starting message.
    assert_eq!(excluded, start == Some(m));
    kani::cover!(excluded);
    kani::cover!(!excluded && start.is_some());
}
