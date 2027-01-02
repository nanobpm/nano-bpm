//! Where a record is in a partition's history stream (ADR 0075 section 4).

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

/// The position of a record. Ordered field by field, so a higher epoch is after
/// every position of a lower one.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
pub struct Cursor {
    /// The lineage of the log that `position` counts in. It rises whenever
    /// positions start again or stop meaning the same events: a promotion, a
    /// single node that grows to a cluster, a log that lost events.
    pub epoch: u64,
    /// The Raft index of the entry, or the journal position without Raft.
    pub position: u64,
    /// The record's place among those of the same position, from 1. 0 is before
    /// the first one.
    pub ordinal: u32,
}

impl Cursor {
    /// Before every record of every stream.
    pub const START: Self = Self {
        epoch: 0,
        position: 0,
        ordinal: 0,
    };

    pub const fn new(epoch: u64, position: u64, ordinal: u32) -> Self {
        Self {
            epoch,
            position,
            ordinal,
        }
    }
}

impl fmt::Display for Cursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}.{}", self.epoch, self.position, self.ordinal)
    }
}

/// A text that is not `epoch.position.ordinal`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BadCursor(pub String);

impl fmt::Display for BadCursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "'{}' is not a history cursor (epoch.position.ordinal)",
            self.0
        )
    }
}

impl std::error::Error for BadCursor {}

impl FromStr for Cursor {
    type Err = BadCursor;

    fn from_str(s: &str) -> Result<Self, BadCursor> {
        let bad = || BadCursor(s.to_string());
        let mut parts = s.split('.');
        let (Some(e), Some(p), Some(o), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(bad());
        };
        Ok(Self {
            epoch: e.parse().map_err(|_| bad())?,
            position: p.parse().map_err(|_| bad())?,
            ordinal: o.parse().map_err(|_| bad())?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_higher_epoch_is_after_every_position_of_a_lower_one() {
        let grown = Cursor::new(2, 1, 1);
        assert!(grown > Cursor::new(1, u64::MAX, u32::MAX));
        assert!(Cursor::new(1, 7, 2) > Cursor::new(1, 7, 1));
        assert!(Cursor::new(1, 8, 0) > Cursor::new(1, 7, 9));
        assert!(Cursor::START < Cursor::new(0, 0, 1));
    }

    #[test]
    fn the_text_form_round_trips_and_refuses_anything_else() {
        let c = Cursor::new(3, 41, 2);
        assert_eq!(c.to_string().parse(), Ok(c));
        for bad in [
            "",
            "1",
            "1.2",
            "1.2.3.4",
            "1.-2.3",
            "a.b.c",
            "1.2.4294967296",
        ] {
            assert_eq!(bad.parse::<Cursor>(), Err(BadCursor(bad.to_string())));
        }
    }
}
