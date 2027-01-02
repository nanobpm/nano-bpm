//! When a record counts as `acked` although replicas of the target must have
//! it (ADR 0075 section 5). No I/O: the target reads the positions.

use std::collections::VecDeque;
use std::time::Duration;

use super::cursor::Cursor;

/// The settings of section 5, by the names Camunda's RDBMS exporter uses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicaSettings {
    /// `minSyncReplicas`: how many replicas must have a record. `0`: the
    /// primary's commit is enough.
    pub min_sync_replicas: usize,
    /// `maxLag`: a replica further behind than this is unhealthy.
    pub max_lag: Option<Duration>,
    /// `pauseOnMaxLagExceeded`: refuse batches while too few are healthy.
    pub pause_on_max_lag_exceeded: bool,
    /// `pollingInterval`: how often replica progress is read.
    pub polling_interval: Duration,
}

impl Default for ReplicaSettings {
    fn default() -> Self {
        Self {
            min_sync_replicas: 0,
            max_lag: None,
            pause_on_max_lag_exceeded: false,
            polling_interval: Duration::from_secs(1),
        }
    }
}

/// How far one replica is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Replica {
    /// The log position of the target it has made durable.
    pub position: u64,
    pub lag: Duration,
}

/// What the replicas allow at this moment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplicaVerdict {
    /// Every record up to here is on enough replicas.
    pub acked: Cursor,
    /// Fewer replicas than required are within `maxLag`. An alert only.
    pub lagging: bool,
    /// Whether batches are refused until that ends.
    pub paused: bool,
}

/// The commits of one partition that are not on enough replicas yet.
#[derive(Debug, Default)]
pub struct ReplicaGate {
    acked: Cursor,
    /// Ascending in both.
    waiting: VecDeque<(Cursor, u64)>,
}

impl ReplicaGate {
    /// `acked` is what was confirmed before, and `accepted` the last commit,
    /// which is at most at `position`.
    pub fn resume(acked: Cursor, accepted: Cursor, position: u64) -> Self {
        let mut gate = Self {
            acked,
            waiting: VecDeque::new(),
        };
        gate.committed(accepted, position);
        gate
    }

    /// The target committed every record up to `cursor` at `position`.
    pub fn committed(&mut self, cursor: Cursor, position: u64) {
        if cursor > self.waiting.back().map_or(self.acked, |(c, _)| *c) {
            self.waiting.push_back((cursor, position));
        }
    }

    pub fn check(&mut self, settings: &ReplicaSettings, replicas: &[Replica]) -> ReplicaVerdict {
        let required = settings.min_sync_replicas;
        // The position that at least `required` replicas have.
        let mut positions: Vec<u64> = replicas.iter().map(|r| r.position).collect();
        positions.sort_unstable_by(|a, b| b.cmp(a));
        let held = match required.checked_sub(1) {
            None => Some(u64::MAX),
            Some(i) => positions.get(i).copied(),
        };
        if let Some(held) = held {
            while let Some((cursor, _)) = self.waiting.front().filter(|(_, p)| *p <= held) {
                self.acked = *cursor;
                self.waiting.pop_front();
            }
        }
        let healthy = replicas
            .iter()
            .filter(|r| settings.max_lag.is_none_or(|max| r.lag <= max))
            .count();
        let lagging = settings.max_lag.is_some() && healthy < required;
        ReplicaVerdict {
            acked: self.acked,
            lagging,
            paused: lagging && settings.pause_on_max_lag_exceeded,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(position: u64, lag_s: u64) -> Replica {
        Replica {
            position,
            lag: Duration::from_secs(lag_s),
        }
    }

    fn c(position: u64) -> Cursor {
        Cursor::new(1, position, 1)
    }

    fn gate() -> ReplicaGate {
        let mut g = ReplicaGate::default();
        for n in 1..=3 {
            g.committed(c(n), n * 100);
        }
        g
    }

    fn settings(min: usize, max_lag: Option<u64>, pause: bool) -> ReplicaSettings {
        ReplicaSettings {
            min_sync_replicas: min,
            max_lag: max_lag.map(Duration::from_secs),
            pause_on_max_lag_exceeded: pause,
            ..ReplicaSettings::default()
        }
    }

    #[test]
    fn without_required_replicas_a_commit_is_enough() {
        assert_eq!(gate().check(&settings(0, None, false), &[]).acked, c(3));
    }

    #[test]
    fn only_what_enough_replicas_have_is_acked() {
        let mut g = gate();
        let two = settings(2, None, false);
        assert_eq!(g.check(&two, &[]).acked, Cursor::START);
        assert_eq!(g.check(&two, &[at(300, 0)]).acked, Cursor::START);
        assert_eq!(g.check(&two, &[at(300, 0), at(199, 0)]).acked, c(1));
        // A replica that is replaced by an empty one takes nothing back.
        assert_eq!(g.check(&two, &[at(300, 0), at(0, 0)]).acked, c(1));
        assert_eq!(
            g.check(&two, &[at(300, 0), at(0, 0), at(300, 0)]).acked,
            c(3)
        );
    }

    #[test]
    fn lag_alerts_and_pauses_but_never_acks_early() {
        let mut g = gate();
        let replicas = [at(100, 60)];
        let v = g.check(&settings(1, Some(10), false), &replicas);
        assert_eq!((v.acked, v.lagging, v.paused), (c(1), true, false));
        let v = g.check(&settings(1, Some(10), true), &replicas);
        assert_eq!((v.acked, v.lagging, v.paused), (c(1), true, true));
        let v = g.check(&settings(1, Some(10), true), &[at(300, 1)]);
        assert_eq!((v.acked, v.lagging, v.paused), (c(3), false, false));
    }

    #[test]
    fn after_a_restart_unconfirmed_commits_still_wait() {
        let mut g = ReplicaGate::resume(c(1), c(3), 300);
        let one = settings(1, None, false);
        assert_eq!(g.check(&one, &[at(299, 0)]).acked, c(1));
        assert_eq!(g.check(&one, &[at(300, 0)]).acked, c(3));
    }
}
