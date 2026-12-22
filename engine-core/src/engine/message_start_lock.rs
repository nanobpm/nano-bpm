//! The pure message-start lock kernel (#2137): Zeebe allows only one *active*
//! instance of a process per message-start correlation key
//! (`MessageCorrelationKeyCheck` / `existActiveProcessInstance`). A message
//! published while the lock is held does not start a second instance; with a
//! time-to-live it waits and starts the next instance once the holder ends.
//! An empty correlation key is exempt.
//!
//! The collectors (`CorrelateMessage` and the lock-release path in
//! `engine/mod.rs`) read the lock table and the deferred starts; these kernels
//! only decide, from plain scalars and a slice of deadlines.

/// What a message that matched a message start event does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PublishDecision {
    /// An empty correlation key: start an instance, take no lock.
    StartUnlocked,
    /// The lock is free: start an instance and take the lock.
    StartAndLock,
    /// The lock is held and the message has a time-to-live: defer the start
    /// until the holder ends.
    Defer,
    /// The lock is held and the message has no time-to-live: start nothing.
    Drop,
}

/// Decides a message start for a message with an (empty?) correlation key,
/// whether the (process, key) lock is held, and the message's time-to-live.
pub(crate) fn publish_decision(
    correlation_key_empty: bool,
    lock_held: bool,
    time_to_live: u64,
) -> PublishDecision {
    if correlation_key_empty {
        PublishDecision::StartUnlocked
    } else if !lock_held {
        PublishDecision::StartAndLock
    } else if time_to_live > 0 {
        PublishDecision::Defer
    } else {
        PublishDecision::Drop
    }
}

/// Whether a deferred start whose message expires at `deadline` is still
/// live at `now`.
pub(crate) fn deferred_is_live(deadline: u64, now: u64) -> bool {
    deadline > now
}

/// Whether a deferred start may run on a lock release: still live and its
/// pinned definition not suspended. Every entry the scan passes over (not
/// startable) is dropped.
pub(crate) fn deferred_is_startable(deadline: u64, now: u64, suspended: bool) -> bool {
    !suspended && deferred_is_live(deadline, now)
}

/// On a lock release: the index of the first deferred start (in publish
/// order) that is startable at `now` (see [`deferred_is_startable`]), or
/// `None` when none is. `entries` yields `(deadline, suspended)` per deferred
/// start. Every entry before the returned index (all of them on `None`) is
/// dropped. This is the single selection kernel: the lock-release collector
/// in `engine/mod.rs` feeds it the queue lazily (no copy of the backlog), and
/// the tests and the Kani harness feed it a slice.
pub(crate) fn next_startable_deferred<I>(entries: I, now: u64) -> Option<usize>
where
    I: IntoIterator<Item = (u64, bool)>,
{
    let mut i: usize = 0;
    for (deadline, suspended) in entries {
        if deferred_is_startable(deadline, now, suspended) {
            return Some(i);
        }
        i = i.saturating_add(1);
    }
    None
}

/// Whether a deferred-start drain (#3645) may drop one more expired entry in
/// this command: at most `records` drops, and — when byte-bounded — only
/// while the command's output `spent` plus this record's `cost` fits
/// `bytes`. The first drop of a `fresh` continuation chunk always goes, so a
/// continuation chain always progresses; the releasing command (not
/// `fresh`) never forces one, since its earlier output already counts in
/// `spent` (r4979434084) — it schedules a zero-drop continuation instead.
pub(crate) fn admit_deferred_drop(
    records: usize,
    emitted: usize,
    spent: u64,
    cost: u64,
    bytes: Option<u64>,
    fresh: bool,
) -> bool {
    if emitted >= records {
        return false;
    }
    match bytes {
        None => true,
        Some(budget) => (fresh && emitted == 0) || spent.saturating_add(cost) <= budget,
    }
}

/// Whether a deferred chunk may start its live successor inline (#3737).
/// Unbudgeted (`byte_bounded` false, including continuations disabled) it
/// always may. Under a byte budget the start's output is model-dependent and
/// cannot be estimated, so only a `fresh` continuation chunk that dropped
/// nothing (`emitted == 0`) starts it; any other chunk defers it to a fresh
/// continuation, which then always starts it (forced progress).
pub(crate) fn admit_live_start(byte_bounded: bool, emitted: usize, fresh: bool) -> bool {
    !byte_bounded || (emitted == 0 && fresh)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Exhaustive over bounded/unbounded x fresh/releasing x dropped/none.
    #[test]
    fn admit_live_start_is_exhaustively_correct() {
        for bounded in [false, true] {
            for fresh in [false, true] {
                for emitted in [0usize, 1, 2, usize::MAX] {
                    let expected = match (bounded, fresh, emitted) {
                        (false, _, _) => true,
                        (true, true, 0) => true,
                        (true, _, _) => false,
                    };
                    assert_eq!(
                        admit_live_start(bounded, emitted, fresh),
                        expected,
                        "bounded={bounded} fresh={fresh} emitted={emitted}"
                    );
                }
            }
        }
    }

    /// Exhaustive over the decision inputs.
    #[test]
    fn publish_decision_is_exhaustively_correct() {
        for empty in [false, true] {
            for held in [false, true] {
                for ttl in [0u64, 1, u64::MAX] {
                    let expected = match (empty, held, ttl) {
                        (true, _, _) => PublishDecision::StartUnlocked,
                        (false, false, _) => PublishDecision::StartAndLock,
                        (false, true, 0) => PublishDecision::Drop,
                        (false, true, _) => PublishDecision::Defer,
                    };
                    assert_eq!(publish_decision(empty, held, ttl), expected);
                }
            }
        }
    }

    #[test]
    fn deferred_is_startable_is_exhaustively_correct() {
        for suspended in [false, true] {
            for (deadline, now) in [(0u64, 0u64), (5, 0), (0, 5), (u64::MAX, 0)] {
                assert_eq!(
                    deferred_is_startable(deadline, now, suspended),
                    !suspended && deadline > now
                );
            }
        }
    }

    /// Exhaustive over every (deadline, suspended) vector of length ≤ 4 with
    /// deadlines from {0, 5, 10} at now ∈ {0, 5, 10}, against a closed-form
    /// oracle — covering both expired and suspended entries.
    #[test]
    fn next_startable_deferred_is_first_startable() {
        let values = [
            (0u64, false),
            (5, false),
            (10, false),
            (10, true),
            (0, true),
        ];
        let n = values.len();
        for len in 0..=4usize {
            let combos = n.pow(len as u32);
            for c in 0..combos {
                let mut v = Vec::new();
                let mut x = c;
                for _ in 0..len {
                    v.push(values[x % n]);
                    x /= n;
                }
                for now in [0u64, 5, 10] {
                    let oracle = v.iter().position(|&(d, s)| !s && d > now);
                    assert_eq!(
                        next_startable_deferred(v.iter().copied(), now),
                        oracle,
                        "{v:?} now={now}"
                    );
                }
            }
        }
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::*;

    /// The deferred-drop admission (#3645) never exceeds the record cap,
    /// always admits a chunk's first drop under a non-zero cap, and admits a
    /// later drop only within the byte budget.
    #[kani::proof]
    fn deferred_drop_admission_is_bounded() {
        let records: usize = kani::any();
        let emitted: usize = kani::any();
        let spent: u64 = kani::any();
        let cost: u64 = kani::any();
        let bytes: Option<u64> = kani::any();
        let fresh: bool = kani::any();
        let admitted = admit_deferred_drop(records, emitted, spent, cost, bytes, fresh);
        kani::cover!(admitted && emitted > 0 && bytes.is_some());
        kani::cover!(!admitted && !fresh && emitted == 0 && records > 0);
        if admitted {
            assert!(emitted < records);
            if let Some(b) = bytes {
                assert!((fresh && emitted == 0) || spent.saturating_add(cost) <= b);
            }
        }
        if fresh && emitted == 0 && records > 0 {
            assert!(admitted);
        }
    }

    /// The live-start admission (#3737) never starts a successor inline
    /// under a byte budget after drops or in the releasing command, and
    /// always starts it unbudgeted or in a fresh zero-drop chunk.
    #[kani::proof]
    fn live_start_admission_is_bounded() {
        let bounded: bool = kani::any();
        let emitted: usize = kani::any();
        let fresh: bool = kani::any();
        let admitted = admit_live_start(bounded, emitted, fresh);
        kani::cover!(admitted && bounded);
        kani::cover!(!admitted && fresh);
        if bounded && (emitted > 0 || !fresh) {
            assert!(!admitted);
        }
        if !bounded || (fresh && emitted == 0) {
            assert!(admitted);
        }
    }

    /// The publish decision is total; it locks exactly a non-empty key with a
    /// free lock and defers exactly a held lock with a time-to-live.
    #[kani::proof]
    fn message_start_publish_decision_total_and_sound() {
        let empty: bool = kani::any();
        let held: bool = kani::any();
        let ttl: u64 = kani::any();
        let d = publish_decision(empty, held, ttl);
        kani::cover!(d == PublishDecision::Defer);
        kani::cover!(d == PublishDecision::Drop);
        assert!((d == PublishDecision::StartUnlocked) == empty);
        assert!((d == PublishDecision::StartAndLock) == (!empty && !held));
        assert!((d == PublishDecision::Defer) == (!empty && held && ttl > 0));
        assert!((d == PublishDecision::Drop) == (!empty && held && ttl == 0));
    }

    /// The release scan is total and returns the first startable (live and
    /// not suspended) deferred start.
    #[kani::proof]
    #[kani::unwind(4)]
    fn message_start_next_startable_deferred_is_first_startable() {
        let deadlines: [u64; 3] = kani::any();
        let suspended: [bool; 3] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= 3);
        let now: u64 = kani::any();
        let entries = [
            (deadlines[0], suspended[0]),
            (deadlines[1], suspended[1]),
            (deadlines[2], suspended[2]),
        ];
        let slice = &entries[..len];
        let r = next_startable_deferred(slice.iter().copied(), now);
        kani::cover!(r == Some(1) && slice[0].0 <= now && !slice[0].1);
        kani::cover!(r == Some(1) && slice[0].0 > now && slice[0].1);
        let ok = |j: usize| !slice[j].1 && slice[j].0 > now;
        match r {
            Some(i) => {
                assert!(i < len);
                assert!(ok(i));
                let mut j = 0;
                while j < i {
                    assert!(!ok(j));
                    j += 1;
                }
            }
            None => {
                let mut j = 0;
                while j < len {
                    assert!(!ok(j));
                    j += 1;
                }
            }
        }
    }
}
