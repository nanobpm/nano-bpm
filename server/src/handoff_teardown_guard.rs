//! The single decision behind every destructive step of a leadership
//! hand-off on the requester (#4303, operator ruling R9232): retiring the
//! installed receiver core, deleting its member directory, and the
//! confirmation that moves the vote to the rebuilt core.
//!
//! The class it removes: a delayed or overlapping hand-off ACK reaching the
//! rebuild (or the confirmation) after the lineage moved on, and deleting the
//! member directory of a core that is now a current durable voter. Instead of
//! one check per route, the collector
//! ([`crate::ServerImpl::handoff_teardown_decision`]) re-reads every
//! authoritative source under the partition's rebuild lock immediately
//! before the destructive action, and this pure kernel decides. Anything it
//! cannot read refuses.
//!
//! Pure and total: plain inputs, no `ServerImpl`, no I/O, no panics.

/// What the persisted adoption/intent record says about the partition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RecordView {
    /// No entry for the partition.
    NoEntry,
    /// A hand-off reservation bound to `incumbent`'s offer `offered`.
    Reserved { incumbent: u64, offered: u64 },
    /// A completed (unreserved) adoption: a peer promotion was adopted.
    Adopted,
    /// The record could not be read.
    Unreadable,
}

/// The core installed for the partition right now.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum InstalledCore {
    /// No core is installed.
    Absent,
    /// A core that is not a registered durable hand-off receiver (a volatile
    /// receiver, or a durable core of the OLD lineage being replaced).
    Other,
    /// The registered durable hand-off receiver, built for `incumbent`'s
    /// offer `offered` (`None`: unknown binding).
    Receiver {
        incumbent: Option<u64>,
        offered: Option<u64>,
    },
}

/// Which destructive hand-off step is being decided.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Step {
    /// Retire the installed core and delete the member directory.
    Teardown,
    /// Clear the preparation and confirm, which moves the vote to the
    /// installed receiver.
    Confirm,
    /// Reserve the offer: persist a hand-off intent, which marks the member
    /// directory preparing (a restart then discards it) or discards it now.
    /// No reservation exists yet, so the in-memory and seen-register checks
    /// do not apply; the register must not beat the incumbent's own
    /// promotion, and the installed core must not be a durable voter of a
    /// lineage at or past the offer unless the record still reserves this
    /// same offer (an idempotent retry before confirmation).
    Reserve,
}

/// Everything the decision reads, gathered under the rebuild lock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TeardownView {
    /// The in-memory reservation `(incumbent, offered)`, if any.
    pub(crate) reserved: Option<(Option<u64>, u64)>,
    /// The promotion register `(epoch, leader)` the ACK saw when it reserved.
    pub(crate) seen_register: Option<(u64, u64)>,
    /// The promotion register `(epoch, leader)` now.
    pub(crate) register: Option<(u64, u64)>,
    /// Whether a reservation must have left a persisted entry (a
    /// leader-durable target with a data root).
    pub(crate) record_required: bool,
    pub(crate) record: RecordView,
    pub(crate) installed: InstalledCore,
}

/// Why a destructive hand-off step was refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Refusal {
    /// The in-memory reservation is gone or belongs to another offer.
    OfferNotReserved,
    /// A promotion replaced the register since the ACK reserved.
    RegisterMoved,
    /// The register already holds an epoch at or past the offer.
    RegisterAtOrPastOffer,
    /// The persisted record is bound to another offer or a newer adoption.
    RecordMismatch,
    /// The persisted reservation is gone (its hand-off completed).
    RecordRetired,
    /// The persisted record cannot be read.
    RecordUnreadable,
    /// The register holds another promotion at the incumbent's own epoch,
    /// so the incumbent's offer lost the fence ordering.
    RegisterBeatsIncumbent,
    /// The installed core is a durable receiver of a lineage at or past the
    /// offer (or of an unknown one).
    InstalledVoterAtOrPastOffer,
}

/// Whether the hand-off offered by `incumbent` at lineage epoch `offered` may
/// still retire the installed receiver core, delete the member directory, or
/// confirm (#4303, R9232). `Ok(())`: this exact offer is still the reserved
/// one, the register is unchanged and below the offer, the record is bound to
/// it, and the installed core is not a durable receiver of a lineage at or
/// past it. The only difference between the steps: [`Step::Confirm`] accepts
/// this same offer's receiver (it is the core the vote moves to), while
/// [`Step::Teardown`] never retires it (a same-offer retry may find it
/// already holding the vote).
pub(crate) fn handoff_teardown_decision(
    step: Step,
    incumbent: Option<u64>,
    offered: u64,
    v: &TeardownView,
) -> Result<(), Refusal> {
    if step != Step::Reserve {
        match v.reserved {
            Some((node, epoch)) if epoch == offered && node == incumbent => {}
            _ => return Err(Refusal::OfferNotReserved),
        }
        if v.register != v.seen_register {
            return Err(Refusal::RegisterMoved);
        }
    }
    if let Some((epoch, leader)) = v.register {
        if epoch >= offered {
            return Err(Refusal::RegisterAtOrPastOffer);
        }
        // The full fence ordering: another promotion at the incumbent's own
        // epoch (e.g. this node's completed hand-off at (10, me)) beats an
        // epoch-10 offer from a different incumbent.
        if epoch == offered.saturating_sub(1) && incumbent.is_some_and(|n| n != leader) {
            return Err(Refusal::RegisterBeatsIncumbent);
        }
    }
    let record_offer = match v.record {
        RecordView::Unreadable => return Err(Refusal::RecordUnreadable),
        // Reserve supersedes a completed adoption (#4280); the other steps
        // refuse one, as it was written after their reservation.
        RecordView::Adopted if step == Step::Reserve => None,
        RecordView::Adopted => return Err(Refusal::RecordMismatch),
        RecordView::NoEntry => {
            if v.record_required && step != Step::Reserve {
                return Err(Refusal::RecordRetired);
            }
            None
        }
        RecordView::Reserved {
            incumbent: node,
            offered: epoch,
        } => {
            let same = epoch == offered && Some(node) == incumbent;
            if !same && step != Step::Reserve {
                return Err(Refusal::RecordMismatch);
            }
            // Reserve may re-bind an older offer's entry; only this same
            // offer's entry vouches for an installed receiver below.
            same.then_some(epoch)
        }
    };
    if let InstalledCore::Receiver {
        incumbent: node,
        offered: epoch,
    } = v.installed
    {
        // An unknown binding is the receiver the record reserves, if any.
        let Some(epoch) = epoch.or(record_offer) else {
            return Err(Refusal::InstalledVoterAtOrPastOffer);
        };
        let same_node = node.is_none_or(|n| Some(n) == incumbent);
        // Reserve: an idempotent retry may keep its own receiver only while
        // the record still reserves this offer; once the record is retired
        // the receiver is the committed voter (#4303 review).
        let same_offer = epoch == offered
            && same_node
            && match step {
                Step::Confirm => true,
                Step::Reserve => record_offer == Some(offered),
                Step::Teardown => false,
            };
        if epoch >= offered && !same_offer {
            return Err(Refusal::InstalledVoterAtOrPastOffer);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const ME: u64 = 1;
    const INC: Option<u64> = Some(2);
    const OFFER: u64 = 11;

    /// The view of a live, unchanged offer 11 from node 2.
    fn current() -> TeardownView {
        TeardownView {
            reserved: Some((INC, OFFER)),
            seen_register: Some((10, 2)),
            register: Some((10, 2)),
            record_required: true,
            record: RecordView::Reserved {
                incumbent: 2,
                offered: OFFER,
            },
            installed: InstalledCore::Other,
        }
    }

    /// The table R9232 asks for: each row is one route by which a delayed or
    /// overlapping ACK used to reach the rebuild or the confirmation.
    #[test]
    fn teardown_decision_table() {
        let newer_receiver = InstalledCore::Receiver {
            incumbent: INC,
            offered: Some(13),
        };
        use Step::{Confirm, Teardown};
        let own_receiver = InstalledCore::Receiver {
            incumbent: INC,
            offered: Some(OFFER),
        };
        // Before reservation: nothing reserved, record without an entry.
        let fresh = || TeardownView {
            reserved: None,
            seen_register: Some((10, 2)),
            register: Some((10, 2)),
            record_required: true,
            record: RecordView::NoEntry,
            installed: InstalledCore::Other,
        };
        let rows: Vec<(&str, Step, TeardownView, Result<(), Refusal>)> = vec![
            (
                "current offer, old-lineage core",
                Teardown,
                current(),
                Ok(()),
            ),
            ("current offer, confirm", Confirm, current(), Ok(())),
            (
                "same-offer retry on its own receiver",
                Confirm,
                TeardownView {
                    installed: InstalledCore::Receiver {
                        incumbent: INC,
                        offered: Some(OFFER),
                    },
                    ..current()
                },
                Ok(()),
            ),
            (
                "same-offer retry, receiver binding lost but record reserves it",
                Confirm,
                TeardownView {
                    installed: InstalledCore::Receiver {
                        incumbent: None,
                        offered: None,
                    },
                    ..current()
                },
                Ok(()),
            ),
            (
                "same-offer retry never retires its own receiver (it may hold the vote)",
                Teardown,
                TeardownView {
                    installed: InstalledCore::Receiver {
                        incumbent: INC,
                        offered: Some(OFFER),
                    },
                    ..current()
                },
                Err(Refusal::InstalledVoterAtOrPastOffer),
            ),
            (
                "stale offer: the reservation moved to a newer offer",
                Teardown,
                TeardownView {
                    reserved: Some((INC, 13)),
                    record: RecordView::Reserved {
                        incumbent: 2,
                        offered: 13,
                    },
                    installed: newer_receiver,
                    ..current()
                },
                Err(Refusal::OfferNotReserved),
            ),
            (
                "stale offer: another incumbent's offer is reserved",
                Teardown,
                TeardownView {
                    reserved: Some((Some(3), OFFER)),
                    ..current()
                },
                Err(Refusal::OfferNotReserved),
            ),
            (
                "newer offer reserved in the record, in-memory not yet",
                Teardown,
                TeardownView {
                    record: RecordView::Reserved {
                        incumbent: 2,
                        offered: 13,
                    },
                    ..current()
                },
                Err(Refusal::RecordMismatch),
            ),
            (
                "newer offer's receiver installed",
                Teardown,
                TeardownView {
                    installed: newer_receiver,
                    ..current()
                },
                Err(Refusal::InstalledVoterAtOrPastOffer),
            ),
            (
                "newer hand-off completed and its record retired",
                Teardown,
                TeardownView {
                    reserved: None,
                    register: Some((13, ME)),
                    record: RecordView::NoEntry,
                    ..current()
                },
                Err(Refusal::OfferNotReserved),
            ),
            (
                "record retired while the reservation lingers",
                Teardown,
                TeardownView {
                    record: RecordView::NoEntry,
                    ..current()
                },
                Err(Refusal::RecordRetired),
            ),
            (
                "local promotion after the reservation",
                Teardown,
                TeardownView {
                    register: Some((12, ME)),
                    ..current()
                },
                Err(Refusal::RegisterMoved),
            ),
            (
                "local promotion below the offer",
                Teardown,
                TeardownView {
                    seen_register: Some((10, 2)),
                    register: Some((10, ME)),
                    ..current()
                },
                Err(Refusal::RegisterMoved),
            ),
            (
                "adopted peer promotion",
                Teardown,
                TeardownView {
                    register: Some((12, 3)),
                    record: RecordView::Adopted,
                    ..current()
                },
                Err(Refusal::RegisterMoved),
            ),
            (
                "adopted peer promotion, record only",
                Teardown,
                TeardownView {
                    record: RecordView::Adopted,
                    ..current()
                },
                Err(Refusal::RecordMismatch),
            ),
            (
                "register already at the offer when reserved",
                Teardown,
                TeardownView {
                    seen_register: Some((OFFER, ME)),
                    register: Some((OFFER, ME)),
                    ..current()
                },
                Err(Refusal::RegisterAtOrPastOffer),
            ),
            (
                "unreadable record",
                Teardown,
                TeardownView {
                    record: RecordView::Unreadable,
                    ..current()
                },
                Err(Refusal::RecordUnreadable),
            ),
            (
                "unknown receiver binding and no reserved record",
                Teardown,
                TeardownView {
                    record_required: false,
                    record: RecordView::NoEntry,
                    installed: InstalledCore::Receiver {
                        incumbent: None,
                        offered: None,
                    },
                    ..current()
                },
                Err(Refusal::InstalledVoterAtOrPastOffer),
            ),
            (
                "in-memory deployment, no record required",
                Teardown,
                TeardownView {
                    record_required: false,
                    record: RecordView::NoEntry,
                    ..current()
                },
                Ok(()),
            ),
            (
                "reserve: a first ACK, nothing reserved yet",
                Step::Reserve,
                fresh(),
                Ok(()),
            ),
            (
                "reserve: supersedes a completed adoption (#4280)",
                Step::Reserve,
                TeardownView {
                    record: RecordView::Adopted,
                    ..fresh()
                },
                Ok(()),
            ),
            (
                "reserve: idempotent retry before confirmation keeps its receiver",
                Step::Reserve,
                TeardownView {
                    reserved: Some((INC, OFFER)),
                    record: RecordView::Reserved {
                        incumbent: 2,
                        offered: OFFER,
                    },
                    installed: own_receiver,
                    ..fresh()
                },
                Ok(()),
            ),
            (
                "reserve: duplicate ACK after the record retired (the receiver is the voter)",
                Step::Reserve,
                TeardownView {
                    installed: own_receiver,
                    ..fresh()
                },
                Err(Refusal::InstalledVoterAtOrPastOffer),
            ),
            (
                "reserve: a newer offer's receiver is installed",
                Step::Reserve,
                TeardownView {
                    installed: newer_receiver,
                    ..fresh()
                },
                Err(Refusal::InstalledVoterAtOrPastOffer),
            ),
            (
                "reserve: this node completed a hand-off at the incumbent's epoch",
                Step::Reserve,
                TeardownView {
                    register: Some((OFFER - 1, ME)),
                    seen_register: Some((OFFER - 1, ME)),
                    ..fresh()
                },
                Err(Refusal::RegisterBeatsIncumbent),
            ),
            (
                "reserve: register at the offer",
                Step::Reserve,
                TeardownView {
                    register: Some((OFFER, ME)),
                    ..fresh()
                },
                Err(Refusal::RegisterAtOrPastOffer),
            ),
            (
                "reserve: unreadable record",
                Step::Reserve,
                TeardownView {
                    record: RecordView::Unreadable,
                    ..fresh()
                },
                Err(Refusal::RecordUnreadable),
            ),
        ];
        for (name, step, view, want) in rows {
            assert_eq!(
                handoff_teardown_decision(step, INC, OFFER, &view),
                want,
                "{name} ({step:?})"
            );
        }
    }
}
