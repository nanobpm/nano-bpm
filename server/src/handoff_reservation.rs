//! The requester's durable leadership hand-off reservation (#3479 review):
//! which promotion epoch a hand-off may name, and recording it before the vote
//! can transfer. Moved out of `main.rs` (line ratchet #3380).

use crate::{ServerImpl, record_assigned_promotion_epoch, restart_safe_formed_epoch};

/// The hand-off epoch a requester reserves (#3479 review): the incumbent's
/// `offered` epoch (`incumbent + 1`), unless the requester's retained
/// formed-epoch watermark already reaches it. Then the requester formed that
/// lineage itself (a fresh promotion before a restart), so it steps past it,
/// except when the watermark is its own earlier reservation for this hand-off
/// (an idempotent retry reuses it).
pub(crate) fn handoff_reservation_epoch(
    offered: u64,
    retained: Option<u64>,
    prior: Option<u64>,
) -> u64 {
    match retained {
        Some(w) if w >= offered => {
            if prior == Some(w) {
                w
            } else {
                w.saturating_add(1)
            }
        }
        _ => offered,
    }
}

/// A requester's durable hand-off reservation (#3479 review), tagged with the
/// hand-off it belongs to: the incumbent's `offered` epoch and node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct HandoffReservation {
    pub(crate) offered: u64,
    pub(crate) incumbent_node: Option<u64>,
    pub(crate) epoch: u64,
}

/// The epoch of `prior` if it was reserved for the SAME hand-off as `current`
/// (same offer from the same incumbent), else `None` (#3479 review). Only an
/// idempotent retry may reuse a reservation; a different incumbent offering
/// the same epoch is a different inherited log and must step past it.
pub(crate) fn same_handoff_reservation(
    prior: Option<HandoffReservation>,
    current: HandoffReservation,
) -> Option<u64> {
    match prior {
        Some(p)
            if p.offered == current.offered
                && p.incumbent_node.is_some()
                && p.incumbent_node == current.incumbent_node =>
        {
            Some(p.epoch)
        }
        _ => None,
    }
}

impl ServerImpl {
    /// Requester side: durably reserve the hand-off promotion epoch, at least
    /// `offered` but above any lineage this node already formed (#3479 review;
    /// see [`handoff_reservation_epoch`]), and return it (a test hook can force
    /// the failure path).
    pub(crate) fn reserve_handoff_epoch(
        &self,
        partition: u64,
        offered: u64,
        incumbent_node: Option<u64>,
    ) -> std::io::Result<u64> {
        #[cfg(test)]
        if self
            .fail_handoff_reservation
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return Err(std::io::Error::other("injected reservation failure"));
        }
        let mut prior = self
            .handoff_reservation
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut formed = self
            .promotion_formed_epoch
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let marker = self.formed_epoch_marker(partition);
        let retained =
            restart_safe_formed_epoch(formed.get(&partition).copied(), marker.as_deref())?;
        let key = HandoffReservation {
            offered,
            incumbent_node,
            epoch: 0,
        };
        let own = same_handoff_reservation(prior.get(&partition).copied(), key);
        let epoch = handoff_reservation_epoch(offered, retained, own);
        record_assigned_promotion_epoch(&mut formed, partition, epoch, marker.as_deref())?;
        // #4280: supersede the adoption only once the reservation is durable.
        self.supersede_adoption_for_handoff(partition, offered, incumbent_node)?;
        prior.insert(partition, HandoffReservation { epoch, ..key });
        Ok(epoch)
    }
}
