//! Where a leader's log ends, past every write it has acknowledged (#5187).

use std::time::{Duration, Instant};

/// A `last_log` that `read` shows and that was published after this call.
///
/// A single read may miss the last acknowledged write (#5187): openraft answers a
/// write from its state machine task, while its core task publishes `last_log` only
/// at the top of its next loop pass. What it publishes is the log's end at that
/// moment. So a value that differs from one read after the answer was published
/// after the answer too, and covers the write. `write` makes the log grow until
/// there is such a value.
pub fn log_end_after_a_write(
    mut read: impl FnMut() -> Option<i64>,
    mut write: impl FnMut(),
) -> i64 {
    let seen = read().expect("the leader's log");
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        write();
        if let Some(end) = read().filter(|&end| end > seen) {
            return end;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for the leader to report a log that goes on after index {seen}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}
