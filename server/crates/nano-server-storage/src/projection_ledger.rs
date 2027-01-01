//! Which ended instances still await projection, by the Raft index that ended
//! them (<https://github.com/nanobpm/nano-bpm/issues/4517>).
//!
//! Only one member projects a partition into the read model. Until it has
//! projected an instance's end, every replica must keep that instance's shell:
//! any of them may lead next and serve the snapshot the projecting member
//! catches up from, and with the log compacted that shell is the only copy.
//!
//! Every replica keeps this ledger. On the projecting member an entry leaves
//! once the exporter projected and evicted the instance, so
//! [`projected_through`](ProjectionLedger::projected_through) is the Raft index
//! up to which nothing awaits projection. It broadcasts that index, and the
//! other replicas reap exactly the entries it covers
//! ([`covered_by`](ProjectionLedger::covered_by)).

use std::collections::BTreeMap;

use nanobpmn_engine_core::Key;

/// Entries tolerated before the ledger is first pruned of instances that left
/// the engine by another route (a retirement digest, a history deletion).
const PRUNE_FLOOR: usize = 1024;

/// Ended instances awaiting projection: instance key to the Raft index of the
/// entry that ended it, or a later index when that one is not known.
#[derive(Debug)]
pub struct ProjectionLedger {
    ended_at: BTreeMap<Key, u64>,
    /// The highest index recorded, to detect a restarted log.
    last_index: u64,
    /// Length at which the next [`prune`](Self::prune) is due.
    prune_at: usize,
}

impl ProjectionLedger {
    /// A ledger for an engine that already holds the ended instances `resident`
    /// at applied index `index`.
    pub fn seeded(index: u64, resident: impl IntoIterator<Item = Key>) -> Self {
        let ended_at: BTreeMap<Key, u64> = resident.into_iter().map(|k| (k, index)).collect();
        let prune_at = ended_at.len().saturating_mul(2).max(PRUNE_FLOOR);
        Self {
            ended_at,
            last_index: index,
            prune_at,
        }
    }

    /// Records the instances the entry at `index` ended. An index below the
    /// last one means the partition restarted on a new log, whose indices do not
    /// compare with the old ones: older entries then move to `index`.
    pub fn record(&mut self, index: u64, ended: impl IntoIterator<Item = Key>) {
        if index < self.last_index {
            for at in self.ended_at.values_mut() {
                *at = index;
            }
        }
        self.last_index = index;
        self.ended_at.extend(ended.into_iter().map(|k| (k, index)));
    }

    /// Drops instances the exporter projected.
    pub fn projected(&mut self, keys: &[Key]) {
        for key in keys {
            self.ended_at.remove(key);
        }
    }

    /// How many ended instances await projection. An instance that left the
    /// engine by another route counts until the next [`prune`](Self::prune).
    pub fn pending(&self) -> usize {
        self.ended_at.len()
    }

    /// Whether enough entries accumulated for a [`prune`](Self::prune); keeps
    /// its cost amortized over the entries recorded.
    pub fn prune_due(&self) -> bool {
        self.ended_at.len() >= self.prune_at
    }

    /// Drops instances no longer resident in the engine.
    pub fn prune(&mut self, is_resident: impl Fn(Key) -> bool) {
        self.ended_at.retain(|&k, _| is_resident(k));
        self.prune_at = self.ended_at.len().saturating_mul(2).max(PRUNE_FLOOR);
    }

    /// The highest Raft index at or below which no ended instance awaits
    /// projection, given that `applied` is the last applied index; `None` when
    /// that is no index at all. Index 0 is a real entry (a fresh promotion log
    /// applies its membership there, and a restarted log restamps pending ends
    /// to it), so "through 0" would cover ends that were never projected.
    pub fn projected_through(&self, applied: u64) -> Option<u64> {
        match self.ended_at.values().min() {
            Some(&first) => first.checked_sub(1).map(|p| p.min(applied)),
            None => Some(applied),
        }
        .filter(|&p| p > 0)
    }

    /// At most `limit` instances that ended at or below `projected`, in key
    /// order; the rest are returned once these leave the ledger.
    pub fn covered_by(&self, projected: u64, limit: usize) -> Vec<Key> {
        self.ended_at
            .iter()
            .filter(|&(_, &at)| at <= projected)
            .map(|(&k, _)| k)
            .take(limit)
            .collect()
    }

    /// The smallest key that ended above `projected` (any key for `None`): a
    /// key-ordered low-water mark must not pass it.
    pub fn first_uncovered(&self, projected: Option<u64>) -> Option<Key> {
        self.ended_at
            .iter()
            .find(|&(_, &at)| projected.is_none_or(|p| at > p))
            .map(|(&k, _)| k)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn projected_through_stops_before_the_first_unprojected_end() {
        let mut l = ProjectionLedger::seeded(0, []);
        assert_eq!(l.projected_through(9), Some(9), "nothing awaits projection");
        l.record(4, [40]);
        l.record(7, [30, 31]);
        assert_eq!(l.projected_through(9), Some(3));
        l.projected(&[40]);
        assert_eq!(l.projected_through(9), Some(6));
        l.projected(&[30]);
        assert_eq!(l.projected_through(9), Some(6), "entry 7 is half projected");
        assert_eq!(l.pending(), 1);
        l.projected(&[31]);
        assert_eq!(l.projected_through(9), Some(9));
        assert_eq!(l.pending(), 0);
    }

    #[test]
    fn nothing_is_projected_through_index_zero() {
        // A fresh promotion log applies at index 0, and a restart restamps the
        // pending ends there: no mark may cover them before they are projected.
        let mut l = ProjectionLedger::seeded(500, [1]);
        l.record(0, [2]);
        assert_eq!(l.projected_through(0), None);
        assert_eq!(l.projected_through(3), None);
        let mut l = ProjectionLedger::seeded(0, []);
        assert_eq!(l.projected_through(0), None, "only index 0 applied");
        l.record(1, [7]);
        assert_eq!(l.projected_through(4), None);
        l.projected(&[7]);
        assert_eq!(l.projected_through(4), Some(4));
    }

    #[test]
    fn covers_only_ends_at_or_below_the_projected_index() {
        let mut l = ProjectionLedger::seeded(3, [50]);
        l.record(5, [20]);
        l.record(6, [10]);
        assert_eq!(l.covered_by(2, usize::MAX), Vec::<Key>::new());
        assert_eq!(l.covered_by(5, usize::MAX), vec![20, 50]);
        assert_eq!(l.first_uncovered(Some(5)), Some(10));
        assert_eq!(l.first_uncovered(Some(3)), Some(10));
        assert_eq!(l.first_uncovered(Some(6)), None);
        assert_eq!(l.first_uncovered(None), Some(10));
    }

    #[test]
    fn covered_by_stops_at_the_limit() {
        let mut l = ProjectionLedger::seeded(0, []);
        l.record(1, [3, 1, 2]);
        assert_eq!(l.covered_by(1, 2), vec![1, 2]);
        l.projected(&[1, 2]);
        assert_eq!(l.covered_by(1, 2), vec![3]);
        assert_eq!(l.covered_by(1, 0), Vec::<Key>::new());
    }

    #[test]
    fn a_restarted_log_restamps_older_ends() {
        let mut l = ProjectionLedger::seeded(500, [1]);
        l.record(2, [2]);
        assert_eq!(l.projected_through(2), Some(1));
        assert_eq!(l.covered_by(2, usize::MAX), vec![1, 2]);
    }

    #[test]
    fn pruning_is_amortized_and_keeps_resident_entries() {
        let mut l = ProjectionLedger::seeded(0, []);
        l.record(1, 0..PRUNE_FLOOR as u64 - 1);
        assert!(!l.prune_due());
        l.record(2, [5_000]);
        assert!(l.prune_due());
        l.prune(|k| k == 5_000);
        assert!(!l.prune_due());
        assert_eq!(l.covered_by(2, usize::MAX), vec![5_000]);
    }
}
