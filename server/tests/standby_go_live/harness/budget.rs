//! How long a test waits, and for what.

use std::time::{Duration, Instant};

use super::*;

pub(crate) const BUDGET: Duration = Duration::from_secs(60);

pub(crate) fn until(what: &str, done: impl FnMut() -> bool) {
    until_within(BUDGET, what, done);
}

pub(crate) fn until_within(budget: Duration, what: &str, mut done: impl FnMut() -> bool) {
    let started = Instant::now();
    while !done() {
        assert!(started.elapsed() < budget, "{what}");
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// A budget of the manual large-data modes: the variable that sets it, in
/// seconds, and its default.
pub(crate) struct ManualBudget(&'static str, u64);

/// One start of a node in the rehearsal. A large directory can recover for
/// many minutes (ADR 0074 measured 562 s for one first start).
pub(crate) const REHEARSAL_START: ManualBudget =
    ManualBudget("NANOBPMN_REHEARSAL_START_SECS", 3600);

/// The base copy, in the rehearsal and in the write-pause measurement. ADR
/// 0074 measured 45 minutes for 15.9 GB.
pub(crate) const MANUAL_ATTACH: ManualBudget =
    ManualBudget("NANOBPMN_MANUAL_ATTACH_SECS", 4 * 3600);

impl ManualBudget {
    pub(crate) fn get(&self) -> Duration {
        self.of(std::env::var(self.0).ok().as_deref())
    }

    /// The budget `value` names, or the default.
    pub(crate) fn of(&self, value: Option<&str>) -> Duration {
        Duration::from_secs(value.map_or(self.1, |v| {
            v.trim()
                .parse()
                .unwrap_or_else(|e| panic!("{} must be a number of seconds: {e}", self.0))
        }))
    }
}

#[test]
fn a_rehearsal_may_take_longer_than_a_test() {
    assert!(REHEARSAL_START.of(None) > Duration::from_secs(562));
    assert!(MANUAL_ATTACH.of(None) > Duration::from_secs(45 * 60));
    assert_eq!(MANUAL_ATTACH.of(Some("7200")), Duration::from_secs(7200));

    // The attach runs under the budget it is given, not the one of a test. The
    // source takes its connection and never answers, so it cannot end by itself.
    let pair = Pair::new("attach-budget");
    // port-owner: the test, to its end. The port is leased to `pair`.
    let _silent = std::net::TcpListener::bind(("127.0.0.1", pair.internal)).unwrap();
    let attach = std::panic::AssertUnwindSafe(|| pair.attach_within(Duration::ZERO));
    let why = std::panic::catch_unwind(attach).unwrap_err();
    let why = why.downcast_ref::<String>().unwrap();
    assert!(why.contains("not done within 0ns"), "{why}");
}
