//! Conditional lagging retention (#3404; the vendored openraft 0.9 patch P3).
//!
//! openraft 0.10 has one in-snapshot window, kept at all times. Keeping the long
//! lagging window there costs gigabytes per partition replica with every target
//! level. So openraft's window is only the hard cap, and after each snapshot the
//! cadence driver asks openraft to purge down to `keep_logs`, sparing what a
//! replication target still needs. A target that stays behind loses its tail
//! only at the cap, and then installs a snapshot.

/// The window kept below a snapshot when no replication target is behind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LevelPurge {
    /// Entries kept below the snapshot (`NANOBPMN_RAFT_KEEP_LOGS`).
    pub keep_logs: u64,
    /// Purge only once this many entries are eligible.
    pub batch: u64,
}

/// What this node knows about its replication targets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Targets {
    /// No leader is known, or this node leads and has no progress yet: it may
    /// hold the only copy of the tail a target needs, so decide later.
    Unknown,
    /// Another node leads: nothing replicates from this log.
    Follower,
    /// This node leads; the lowest next log index any target needs.
    Leading(u64),
}

/// Pure decision kernel: the last index to purge (inclusive), if any.
/// `snapshot_next` and `purged_next` are the next indexes after the snapshot and
/// after the last purged entry (0 when there is none). Total.
pub(super) fn purge_upto(
    snapshot_next: u64,
    purged_next: u64,
    targets: Targets,
    level: LevelPurge,
) -> Option<u64> {
    let level_end = snapshot_next.saturating_sub(level.keep_logs);
    let end = match targets {
        Targets::Unknown => return None,
        Targets::Follower => level_end,
        Targets::Leading(needed) => level_end.min(needed),
    };
    if end < purged_next.saturating_add(level.batch.max(1)) {
        return None;
    }
    end.checked_sub(1)
}

/// Reads [`Targets`] from the Raft metrics.
pub(super) fn targets(m: &openraft::RaftMetrics<super::RaftConfig>) -> Targets {
    match (super::named_leader(m), m.replication.as_ref()) {
        (Some(leader), _) if leader != m.id => Targets::Follower,
        (Some(_), Some(progress)) => progress
            .values()
            .map(|matched| matched.as_ref().map_or(0, |l| l.index.saturating_add(1)))
            .min()
            .map_or(Targets::Unknown, Targets::Leading),
        _ => Targets::Unknown,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every small input against the rule stated as a predicate per entry.
    #[test]
    fn purges_exactly_the_entries_nobody_needs() {
        for snapshot_next in 0..12_u64 {
            for purged_next in 0..=snapshot_next {
                for keep_logs in 0..5 {
                    for batch in 0..4 {
                        let level = LevelPurge { keep_logs, batch };
                        let cases = (0..14)
                            .map(Targets::Leading)
                            .chain([Targets::Follower, Targets::Unknown]);
                        for t in cases {
                            let free = (purged_next..snapshot_next)
                                .take_while(|i| {
                                    i + keep_logs < snapshot_next
                                        && match t {
                                            Targets::Unknown => false,
                                            Targets::Follower => true,
                                            Targets::Leading(needed) => *i < needed,
                                        }
                                })
                                .count() as u64;
                            let want = (free >= batch.max(1)).then(|| purged_next + free - 1);
                            assert_eq!(
                                purge_upto(snapshot_next, purged_next, t, level),
                                want,
                                "{snapshot_next} {purged_next} {t:?} {level:?}"
                            );
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn saturates_at_the_extremes() {
        let level = LevelPurge {
            keep_logs: 0,
            batch: u64::MAX,
        };
        assert_eq!(
            purge_upto(u64::MAX, 1, Targets::Follower, level),
            Some(u64::MAX - 1)
        );
        assert_eq!(purge_upto(0, u64::MAX, Targets::Follower, level), None);
    }
}
