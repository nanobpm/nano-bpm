//! Whether a member completed its first copy of a leader's log (#4878).
//!
//! After a restart a leader-durable follower starts with nothing and is sent the
//! partition again. Until it holds what its leader had committed when it joined,
//! it may lack work the leader acknowledged long ago, so the lineage gate does
//! not let it lead in the leader's place.

use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};

/// The commit position an AppendEntries carries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LeaderCommit {
    /// Index + 1.
    pub entries: u64,
    /// The committed entry is of the sending leader's own term. Only then does
    /// it cover everything committed before: a leader that just restarted may
    /// first announce an old position it had saved.
    pub own_term: bool,
}

/// How far an incomplete first copy got.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PartialCopy {
    /// Entries the leader had committed when this member joined; `None`: it did
    /// not say yet.
    pub of: Option<u64>,
    /// The leader the copy comes from.
    pub from: u64,
}

/// Per member, in memory: every member starts as not caught up.
#[derive(Default)]
pub(super) struct FirstCopy {
    /// The first position a leader announced. Fixed for the member, also when
    /// the group elects another leader: the log stays the same one.
    target: OnceLock<u64>,
    complete: AtomicBool,
}

impl FirstCopy {
    /// Raft accepted an AppendEntries that carries `commit`.
    pub(super) fn announced(&self, commit: LeaderCommit) {
        if commit.own_term {
            self.target.get_or_init(|| commit.entries);
        }
    }

    /// The member holds `entries` log entries. A `recovering` one still waits
    /// for the leader's snapshot, whatever its log says.
    pub(super) fn holds(&self, recovering: bool, entries: u64) {
        if !recovering && self.target.get().is_some_and(|&t| entries >= t) {
            self.complete.store(true, Ordering::SeqCst);
        }
    }

    /// The member is its group's only voter and follows nobody: there is
    /// nothing to copy. Not if a leader announced a position: then only
    /// [`holds`](Self::holds) decides, because an old membership in a partial
    /// log can make the member elect itself.
    pub(super) fn led(&self) {
        if self.target.get().is_none() {
            self.complete.store(true, Ordering::SeqCst);
        }
    }

    /// How far the copy got, for a member that can still use `entries` log
    /// entries; `None`: it is complete. A member that stopped before it applied
    /// all it received can use fewer than it held, so having been complete once
    /// is not enough: the copy must still reach the target.
    pub(super) fn partial(&self, from: u64, entries: u64) -> Option<PartialCopy> {
        let of = self.target.get().copied();
        let whole =
            self.complete.load(Ordering::SeqCst) && of.is_none_or(|target| entries >= target);
        (!whole).then_some(PartialCopy { of, from })
    }
}

/// How many entries a log that ends at `last` has.
pub(super) fn entries_through(last: Option<openraft::LogId<u64>>) -> u64 {
    last.map_or(0, |l| l.index.saturating_add(1))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn commit(entries: u64, own_term: bool) -> LeaderCommit {
        LeaderCommit { entries, own_term }
    }

    #[test]
    fn a_copy_is_complete_at_the_first_position_the_leader_announced() {
        let copy = FirstCopy::default();
        copy.holds(false, 1_000);
        assert_eq!(
            copy.partial(7, 1_000),
            Some(PartialCopy { of: None, from: 7 })
        );
        copy.announced(commit(100, true));
        // Later commits do not move it: under load a follower is always behind.
        copy.announced(commit(500, true));
        copy.holds(false, 99);
        assert_eq!(copy.partial(7, 99).and_then(|p| p.of), Some(100));
        copy.holds(true, 100);
        assert!(copy.partial(7, 100).is_some(), "the snapshot is still due");
        copy.holds(false, 100);
        assert_eq!(copy.partial(7, 100), None);
        copy.announced(commit(900, true));
        assert_eq!(copy.partial(7, 100), None, "caught up once is enough");
        assert_eq!(
            copy.partial(7, 99).and_then(|p| p.of),
            Some(100),
            "it can no longer use all it received"
        );
    }

    #[test]
    fn a_position_from_before_the_leaders_term_is_not_a_target() {
        let copy = FirstCopy::default();
        copy.announced(commit(3, false));
        copy.holds(false, 3);
        assert_eq!(copy.partial(0, 3).map(|p| p.of), Some(None));
        copy.announced(commit(100, true));
        assert_eq!(copy.partial(0, 3).and_then(|p| p.of), Some(100));
    }

    #[test]
    fn another_leader_of_the_same_group_does_not_restart_or_shorten_the_copy() {
        let copy = FirstCopy::default();
        copy.announced(commit(100, true));
        copy.holds(false, 50);
        copy.announced(commit(120, true));
        assert_eq!(
            copy.partial(2, 50),
            Some(PartialCopy {
                of: Some(100),
                from: 2
            })
        );
        copy.holds(false, 100);
        assert_eq!(copy.partial(2, 100), None);
    }

    #[test]
    fn a_member_that_led_has_nothing_to_copy() {
        let copy = FirstCopy::default();
        copy.led();
        assert_eq!(copy.partial(0, 0), None);
    }

    #[test]
    fn leading_from_part_of_an_announced_copy_does_not_complete_it() {
        let copy = FirstCopy::default();
        copy.announced(commit(100, true));
        copy.led();
        assert_eq!(copy.partial(1, 0).and_then(|p| p.of), Some(100));
        copy.holds(false, 100);
        assert_eq!(copy.partial(1, 100), None);
    }
}
