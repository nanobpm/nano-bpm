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
/// live at `now`. The lock-release collector applies this lazily to each
/// queued deadline in turn, stopping at the first live one, so it never
/// copies the backlog; [`next_live_deferred`] is the slice form of the same
/// scan, used by the tests and proofs.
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
/// order) whose message is still live at `now` (`deadline > now`), or `None`
/// when every deferred start has expired. Every entry before the returned
/// index (all of them on `None`) has expired and is dropped.
#[cfg(any(test, kani))]
pub(crate) fn next_live_deferred(deadlines: &[u64], now: u64) -> Option<usize> {
    let mut i = 0;
    while i < deadlines.len() {
        if let Some(&deadline) = deadlines.get(i) {
            if deferred_is_live(deadline, now) {
                return Some(i);
            }
        }
        i += 1;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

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

    /// Exhaustive over every deadline vector of length ≤ 4 drawn from
    /// {0, 5, 10} at now ∈ {0, 5, 10}, against a closed-form oracle.
    #[test]
    fn next_live_deferred_is_first_live() {
        let values = [0u64, 5, 10];
        for len in 0..=4usize {
            let combos = 3usize.pow(len as u32);
            for c in 0..combos {
                let mut v = Vec::new();
                let mut x = c;
                for _ in 0..len {
                    v.push(values[x % 3]);
                    x /= 3;
                }
                for now in values {
                    let oracle = v.iter().position(|&d| d > now);
                    assert_eq!(next_live_deferred(&v, now), oracle, "{v:?} now={now}");
                }
            }
        }
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::*;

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

    /// The release scan is total and returns the first live deferred start.
    #[kani::proof]
    #[kani::unwind(4)]
    fn message_start_next_live_deferred_is_first_live() {
        let deadlines: [u64; 3] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= 3);
        let now: u64 = kani::any();
        let slice = &deadlines[..len];
        let r = next_live_deferred(slice, now);
        kani::cover!(r == Some(1));
        match r {
            Some(i) => {
                assert!(i < len);
                assert!(slice[i] > now);
                let mut j = 0;
                while j < i {
                    assert!(slice[j] <= now);
                    j += 1;
                }
            }
            None => {
                let mut j = 0;
                while j < len {
                    assert!(slice[j] <= now);
                    j += 1;
                }
            }
        }
    }
}
