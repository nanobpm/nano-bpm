//! Off-actor off-heap validation for the streaming snapshot capture (#3579).
//!
//! The streaming capture (`Journal::streaming_snapshot_and_rotate`) runs on the
//! engine actor: no command is served while it runs. Peeking every spilled and
//! cold row there costs O(backlog) store reads — minutes at a 700k backlog
//! (#3579) — and an incremental cache does not help while a drain re-spills
//! hundreds of thousands of rows between captures. So the actor does **not**
//! peek rows in the steady state.
//!
//! Fail-closed is kept by the off-actor streaming writer, which reads every
//! captured row anyway: a missing or unreadable row aborts the write (the
//! partial file is removed and the covered prefix never compacts), and the
//! writer records the failing key in the [`RevalidateSignal`]. The next capture
//! re-peeks **only the signalled keys** on the actor. If one is definitively
//! absent, that capture runs the full sweep, which quarantines every lost row
//! and journals its `VariablesLost` incident before the seal, as before (so a
//! mass loss is handled in one capture, not one row per tick).
//!
//! The decision is the pure kernel [`recheck_decision`], shaped per AGENTS.md
//! "Write Provable Code": a borrowed slice of fieldless enums in, a fieldless
//! enum out, total and panic-free. The collector (the journal) does the I/O.

use std::sync::{Arc, Mutex};

use nanobpmn_engine_core::Key;

/// The actor's peek of one signalled key at the next capture.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Probe {
    /// The key is no longer off-heap (completed or rehydrated): nothing to do.
    NotOffheap,
    /// The row is present and readable (the writer's failure was transient).
    Present,
    /// The row is definitively absent: a real loss.
    Absent,
    /// The row or its store could not be read.
    Unreadable,
}

/// What the capture does after re-peeking the signalled keys.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recheck {
    /// No loss: capture without peeking any row.
    Proceed,
    /// A row is lost: peek every row so all losses are quarantined now.
    FullSweep,
    /// A row is unreadable: abort before the seal and retry next tick.
    Abort,
}

/// Decides the capture's validation from the probes of the signalled keys.
/// An unreadable row wins (fail closed); otherwise any absence forces the full
/// sweep; otherwise the capture proceeds with no actor reads.
pub fn recheck_decision(probes: &[Probe]) -> Recheck {
    let mut absent = false;
    let mut i = 0usize;
    while i < probes.len() {
        match probes.get(i) {
            Some(Probe::Unreadable) => return Recheck::Abort,
            Some(Probe::Absent) => absent = true,
            _ => {}
        }
        i = i.saturating_add(1);
    }
    if absent {
        Recheck::FullSweep
    } else {
        Recheck::Proceed
    }
}

/// The keys the off-actor streaming writer could not resolve (missing or
/// unreadable), for the next capture to re-peek. Shared between the journal and
/// every in-flight writer.
#[derive(Clone, Debug, Default)]
pub struct RevalidateSignal(Arc<Mutex<Vec<Key>>>);

impl RevalidateSignal {
    /// Records that the writer failed on `key`.
    pub fn raise(&self, key: Key) {
        let mut keys = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if !keys.contains(&key) {
            keys.push(key);
        }
    }

    /// Consumes the pending keys (empty if no write failed since the last take).
    pub fn take(&self) -> Vec<Key> {
        std::mem::take(&mut *self.0.lock().unwrap_or_else(|e| e.into_inner()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALL: [Probe; 4] = [
        Probe::NotOffheap,
        Probe::Present,
        Probe::Absent,
        Probe::Unreadable,
    ];

    /// Exhaustive up to 4 probes against the specification.
    #[test]
    fn recheck_decision_matches_spec() {
        for n in 0u32..=4 {
            for code in 0..4u32.pow(n) {
                let probes: Vec<Probe> = (0..n)
                    .map(|i| ALL[((code / 4u32.pow(i)) % 4) as usize])
                    .collect();
                let expect = if probes.contains(&Probe::Unreadable) {
                    Recheck::Abort
                } else if probes.contains(&Probe::Absent) {
                    Recheck::FullSweep
                } else {
                    Recheck::Proceed
                };
                assert_eq!(recheck_decision(&probes), expect, "{probes:?}");
            }
        }
    }

    #[test]
    fn revalidate_signal_is_consumed_once_and_dedups() {
        let s = RevalidateSignal::default();
        assert!(s.take().is_empty());
        s.clone().raise(7);
        s.raise(7);
        s.raise(9);
        assert_eq!(s.take(), vec![7, 9]);
        assert!(s.take().is_empty());
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    fn any_probe() -> Probe {
        match kani::any::<u8>() % 4 {
            0 => Probe::NotOffheap,
            1 => Probe::Present,
            2 => Probe::Absent,
            _ => Probe::Unreadable,
        }
    }

    /// No panic; an unreadable probe always aborts; an absence without an
    /// unreadable probe always sweeps; otherwise proceed (bound: 3 probes).
    #[kani::proof]
    #[kani::unwind(5)]
    fn offheap_recheck_decision_fails_closed() {
        let probes = [any_probe(), any_probe(), any_probe()];
        let out = recheck_decision(&probes);
        let unreadable = probes.contains(&Probe::Unreadable);
        let absent = probes.contains(&Probe::Absent);
        if unreadable {
            assert!(out == Recheck::Abort);
        } else if absent {
            assert!(out == Recheck::FullSweep);
        } else {
            assert!(out == Recheck::Proceed);
        }
        kani::cover!(out == Recheck::FullSweep);
    }
}
