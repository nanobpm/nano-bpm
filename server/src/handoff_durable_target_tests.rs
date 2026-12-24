//! #4303: the hand-off vote moves only to a durable target.

use super::{handoff_receiver_needs_rebuild, handoff_target_may_confirm};

/// #4303: with a member directory, the vote never moves to a volatile
/// core; without one (in-memory) nothing more durable exists.
#[test]
fn the_vote_moves_only_to_a_durable_target() {
    assert!(handoff_target_may_confirm(true, true));
    assert!(!handoff_target_may_confirm(true, false));
    assert!(handoff_target_may_confirm(false, false));
    assert!(handoff_target_may_confirm(false, true));
}

/// Every hosted, non-leading core the confirmation would refuse is
/// rebuilt, and a durable hand-off receiver is kept (ADR 0019).
#[test]
fn a_volatile_receiver_is_moved_onto_a_durable_log() {
    for hosted in [false, true] {
        for leads in [false, true] {
            for dir in [false, true] {
                for durable in [false, true] {
                    let rebuild = handoff_receiver_needs_rebuild(hosted, leads, dir, durable);
                    if !hosted || leads {
                        assert!(rebuild);
                    } else {
                        assert_eq!(rebuild, !handoff_target_may_confirm(dir, durable));
                    }
                }
            }
        }
    }
}

/// #4303 review: a durable, non-leading core that was NOT built as the
/// hand-off receiver (an old-lineage predecessor whose retirement timed out)
/// is replaced, never confirmed: it would carry the old lineage across a
/// restart as the transferred one.
#[test]
fn a_retained_old_lineage_durable_core_is_replaced_not_confirmed() {
    // hosted, not leading, member dir, durable log but not the receiver.
    assert!(handoff_receiver_needs_rebuild(true, false, true, false));
    assert!(!handoff_target_may_confirm(true, false));
    // The receiver built for the hand-off is kept and confirmed.
    assert!(!handoff_receiver_needs_rebuild(true, false, true, true));
    assert!(handoff_target_may_confirm(true, true));
}
