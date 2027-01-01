//! How a replica that took no part in a leadership hand-off learns the log's
//! new name (#4734).
//!
//! A hand-off moves a log from promotion lineage `(e, incumbent)` to
//! `(e', receiver)` but tells only those two members. Every other replica keeps
//! following the same log under the old name, so it ignored the receiver's
//! retirement marks. The receiver's marks therefore also name the lineage its
//! log continues, and a replica that holds exactly that one moves its register.
//! The marks themselves are still validated by strict equality.
//!
//! The new leader and its epoch alone would prove nothing: a fresh log the
//! receiver self-promotes looks the same, and restarts terms and indices.

use nano_falcon_protocol::{ProjectedThrough, PromotionLineage};

use crate::mark_origin::MarkOrigin;
use crate::*;

/// The register a replica on `held` moves to on receiving `mark`, or `None`
/// when `mark` does not prove that it names the same log. Total.
pub(crate) fn handed_over_register(
    held: MarkOrigin,
    mark: ProjectedThrough,
    me: u64,
) -> Option<(u64, u64)> {
    let to = mark.lineage?;
    let from = mark.continues?;
    let same_log = from == held.lineage
        && from.epoch != 0
        && mark.term == held.term
        && mark.leader == held.leader;
    let handed_over = to.promoter == mark.leader
        && to.epoch > from.epoch
        && from.promoter != me
        && to.promoter != me;
    (same_log && handed_over).then_some((to.epoch, to.promoter))
}

impl ServerImpl {
    /// Notes, while the reservation of the hand-off that gives this node `p` at
    /// `epoch` still exists, which lineage that log continues. In memory: after
    /// a restart, the marks no longer name it.
    pub(crate) fn note_handed_over_log(&self, p: u64, epoch: u64) {
        let reserved = self
            .handoff_reservation
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&p)
            .copied()
            .filter(|r| r.epoch == epoch);
        let Some(reserved) = reserved else { return };
        let Some(promoter) = reserved.incumbent_node else {
            return;
        };
        let from = PromotionLineage {
            // The incumbent offers the epoch after its own.
            epoch: reserved.offered.saturating_sub(1),
            promoter,
        };
        self.lineage
            .handed_over
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(p, (epoch, from));
    }

    /// The mark this node sends for `index` of the log `origin`.
    pub(crate) fn outbound_mark(&self, p: u64, origin: MarkOrigin, index: u64) -> ProjectedThrough {
        let me = u64::from(self.engine.topology().node_id);
        let continues = self
            .lineage
            .handed_over
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&p)
            .filter(|(epoch, _)| (*epoch, me) == (origin.lineage.epoch, origin.lineage.promoter))
            .map(|(_, from)| *from);
        ProjectedThrough {
            continues,
            ..origin.mark(index)
        }
    }

    /// Moves this replica's register of `p` when `mark` proves that the log it
    /// follows was handed over ([`handed_over_register`]). An observer's
    /// hand-back is left to [`Self::follow_moved_vote`]. Skipped while `p` is
    /// being rebuilt or the move cannot be recorded: the mark is sent again.
    pub(crate) fn follow_handed_over_log(&self, p: u64, mark: Option<ProjectedThrough>) {
        let Some(mark) = mark.filter(|m| m.continues.is_some()) else {
            return;
        };
        // Keeps the member, and so the log, in place until the register moved.
        let Ok(_guard) = self.partition_rebuild_lock(p).try_lock_owned() else {
            return;
        };
        let me = u64::from(self.engine.topology().node_id);
        let Some(held) = self.mark_origins().read(p) else {
            return;
        };
        let Some((epoch, leader)) = handed_over_register(held, mark, me) else {
            return;
        };
        let old = (held.lineage.epoch, held.lineage.promoter);
        // A restart must follow the new leader, so a recorded adoption moves
        // first.
        if self.is_observer_node(old.1) || !self.persist_adopted_lineage(p, epoch, leader) {
            return;
        }
        {
            let mut register = self
                .promotion_epoch
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if register.get(&p) != Some(&old) {
                return;
            }
            register.insert(p, (epoch, leader));
        }
        let mut adopted = self
            .receiver_adopted
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if adopted.get(&p) == Some(&old) {
            adopted.insert(p, (epoch, leader));
        }
        tracing::info!(
            partition = p,
            epoch,
            leader,
            "leader-durable: the log this replica follows was handed over (#4734)"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lineage(epoch: u64, promoter: u64) -> PromotionLineage {
        PromotionLineage { epoch, promoter }
    }

    /// Only a mark that names the held lineage, from the leader this replica
    /// follows in the same term, moves the register.
    #[test]
    fn only_proof_of_the_same_log_moves_the_register() {
        let held = MarkOrigin {
            term: 4,
            leader: 0,
            lineage: lineage(1, 1),
        };
        let mark = ProjectedThrough {
            index: 9,
            term: 4,
            leader: 0,
            lineage: Some(lineage(2, 0)),
            continues: Some(lineage(1, 1)),
        };
        assert_eq!(handed_over_register(held, mark, 2), Some((2, 0)));
        assert_eq!(held.covered_index(mark), None, "the check stays strict");

        let refused = [
            // A fresh log of the same leader, or an older sender.
            ProjectedThrough {
                continues: None,
                ..mark
            },
            ProjectedThrough {
                lineage: None,
                ..mark
            },
            ProjectedThrough { term: 5, ..mark },
            ProjectedThrough { leader: 3, ..mark },
            ProjectedThrough {
                continues: Some(lineage(1, 3)),
                ..mark
            },
            ProjectedThrough {
                continues: Some(lineage(2, 1)),
                lineage: Some(lineage(3, 0)),
                ..mark
            },
            ProjectedThrough {
                lineage: Some(lineage(2, 3)),
                ..mark
            },
            ProjectedThrough {
                lineage: Some(lineage(1, 0)),
                ..mark
            },
        ];
        for mark in refused {
            assert_eq!(handed_over_register(held, mark, 2), None, "{mark:?}");
        }
        assert_eq!(handed_over_register(held, mark, 1), None, "the incumbent");
        assert_eq!(handed_over_register(held, mark, 0), None, "the receiver");

        // Epoch 0 names every log that was never promoted, so it proves nothing.
        let unpromoted = MarkOrigin {
            lineage: lineage(0, 0),
            ..held
        };
        let mark = ProjectedThrough {
            continues: Some(lineage(0, 0)),
            ..mark
        };
        assert_eq!(handed_over_register(unpromoted, mark, 2), None);
    }
}
