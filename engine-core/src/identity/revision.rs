//! Identity revision admission (#2803): the pure kernel deciding whether an
//! identity record installed on a partition is fresh or stale.
//!
//! Partition 0 stamps every identity change it commits with a monotonic
//! revision (`Event::IdentityChanged::revision`), and a whole-state
//! [`super::IdentityRecord::Synced`] carries the revision of the state it
//! captured (`IdentityState::revision`). Live copies and reconcile seeds can
//! reach another partition out of order (a seed retried outside the deploy
//! pipeline, a delivery from a deposed leader), so a partition admits a record
//! only when it is newer than what it already holds: an older sync or delta
//! never restores a deleted user, a revoked membership or an old password.
//!
//! Revision 0 is "unstamped" (a record written before #2803, or a seed from an
//! older binary): it is admitted as before, so old journals replay unchanged.

/// How a record relates to the partition's current revision.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Admission {
    /// Apply it; the partition's revision becomes the given value.
    Apply(u64),
    /// Older than (or, for a delta, equal to) what the partition holds:
    /// skip it, leaving the state untouched.
    Stale,
}

/// The shape of the record being admitted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordShape {
    /// One entity change: admitted only when strictly newer.
    Delta,
    /// A whole-state replacement: admitted when not older (re-installing the
    /// same revision is an idempotent re-sync).
    Sync,
    /// A monotonic record (initialization marker, enforcement policy) whose
    /// apply only ever moves forward: always applied.
    Monotonic,
}

/// Decides whether a record stamped `incoming` is admitted on a partition at
/// revision `current`. Total: no panics, no arithmetic.
pub fn admit(current: u64, incoming: u64, shape: RecordShape) -> Admission {
    if incoming == 0 {
        // Unstamped (pre-#2803): applied as before, revision unchanged.
        return Admission::Apply(current);
    }
    match shape {
        RecordShape::Monotonic => Admission::Apply(if incoming > current {
            incoming
        } else {
            current
        }),
        RecordShape::Delta => {
            if incoming > current {
                Admission::Apply(incoming)
            } else {
                Admission::Stale
            }
        }
        RecordShape::Sync => {
            if incoming >= current {
                Admission::Apply(incoming)
            } else {
                Admission::Stale
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unstamped_records_always_apply_and_keep_the_revision() {
        for shape in [
            RecordShape::Delta,
            RecordShape::Sync,
            RecordShape::Monotonic,
        ] {
            assert_eq!(admit(7, 0, shape), Admission::Apply(7));
        }
    }

    #[test]
    fn deltas_need_a_strictly_newer_revision() {
        assert_eq!(admit(3, 4, RecordShape::Delta), Admission::Apply(4));
        assert_eq!(admit(3, 3, RecordShape::Delta), Admission::Stale);
        assert_eq!(admit(3, 2, RecordShape::Delta), Admission::Stale);
    }

    #[test]
    fn syncs_need_a_revision_not_older() {
        assert_eq!(admit(3, 3, RecordShape::Sync), Admission::Apply(3));
        assert_eq!(admit(3, 9, RecordShape::Sync), Admission::Apply(9));
        assert_eq!(admit(3, 2, RecordShape::Sync), Admission::Stale);
    }

    #[test]
    fn monotonic_records_always_apply_and_never_lower_the_revision() {
        assert_eq!(admit(3, 2, RecordShape::Monotonic), Admission::Apply(3));
        assert_eq!(admit(3, 5, RecordShape::Monotonic), Admission::Apply(5));
    }

    /// The revision never decreases, whatever the delivery order.
    #[test]
    fn revision_is_monotonic_exhaustively() {
        let shapes = [
            RecordShape::Delta,
            RecordShape::Sync,
            RecordShape::Monotonic,
        ];
        for current in 0..6u64 {
            for incoming in 0..6u64 {
                for shape in shapes {
                    if let Admission::Apply(next) = admit(current, incoming, shape) {
                        assert!(next >= current);
                    }
                }
            }
        }
    }
}

#[cfg(kani)]
mod verification {
    use super::*;

    /// The admitted revision never moves backwards.
    #[kani::proof]
    fn identity_revision_admission_never_rewinds() {
        let current: u64 = kani::any();
        let incoming: u64 = kani::any();
        let shape = match kani::any::<u8>() % 3 {
            0 => RecordShape::Delta,
            1 => RecordShape::Sync,
            _ => RecordShape::Monotonic,
        };
        match admit(current, incoming, shape) {
            Admission::Apply(next) => assert!(next >= current),
            Admission::Stale => kani::cover!(true),
        }
    }
}
