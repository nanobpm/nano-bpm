//! The log a retirement mark counts entries of (#4517), and the partitions this
//! node sends marks for. Kept out of `main.rs` per the line ratchet (#3380).

use crate::*;

/// The adopted promotion register of one partition per entry: `(epoch, leader)`.
pub(crate) type PromotionRegister = std::collections::HashMap<u64, (u64, u64)>;

/// The promotion partition `p`'s log belongs to per the adopted register.
pub(crate) fn promotion_lineage(
    register: &PromotionRegister,
    p: u64,
) -> nano_falcon_protocol::PromotionLineage {
    let (epoch, promoter) = register.get(&p).copied().unwrap_or((0, 0));
    nano_falcon_protocol::PromotionLineage { epoch, promoter }
}

/// The log a projected index counts entries of (#4517): what a retirement mark
/// is stamped with and validated against.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct MarkOrigin {
    pub(crate) term: u64,
    pub(crate) leader: u64,
    pub(crate) lineage: nano_falcon_protocol::PromotionLineage,
}

impl MarkOrigin {
    pub(crate) fn mark(self, index: u64) -> nano_falcon_protocol::ProjectedThrough {
        nano_falcon_protocol::ProjectedThrough {
            index,
            term: self.term,
            leader: self.leader,
            lineage: Some(self.lineage),
            continues: None,
        }
    }

    /// The index `mark` covers on this log; `None` for a mark of another log,
    /// or one that does not name its lineage.
    pub(crate) fn covered_index(self, mark: nano_falcon_protocol::ProjectedThrough) -> Option<u64> {
        let named = nano_falcon_protocol::ProjectedThrough {
            continues: None,
            ..mark
        };
        (self.mark(mark.index) == named).then_some(mark.index)
    }
}

/// Reads a partition's [`MarkOrigin`] from inside an engine actor turn.
#[derive(Clone)]
pub(crate) struct MarkOriginReader {
    raft: Arc<crate::raft::RaftRegistry>,
    promotion_epoch: Arc<std::sync::Mutex<PromotionRegister>>,
    adoption_pending: Arc<std::sync::Mutex<std::collections::HashMap<u64, u64>>>,
    staged_observer_lineages: Arc<std::sync::Mutex<std::collections::BTreeSet<u64>>>,
}

impl MarkOriginReader {
    /// The log partition `p`'s member currently follows, or `None` without a
    /// hosted, seeded, live member that knows its leader, or while an adopted
    /// promotion is not installed yet: the register then already names the new
    /// log while the member is still on the old one. The same holds for a manual
    /// observer promotion, which stages the partition before it reserves the
    /// register and unstages it only once published or rolled back. Read under
    /// the register's lock, which every adoption and promotion takes, so the
    /// member and its lineage belong together.
    pub(crate) fn read(&self, p: u64) -> Option<MarkOrigin> {
        let register = self
            .promotion_epoch
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if self
            .adoption_pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(&p)
            || self
                .staged_observer_lineages
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains(&p)
        {
            return None;
        }
        let part = self
            .raft
            .get(p)
            .filter(|part| !part.is_recovering() && !part.is_retired())?;
        let leader = part.current_leader()?;
        let metrics = part.raft.metrics();
        let metrics = metrics.borrow_watched();
        // Unset until the member applied an entry of its own log; the engine it
        // inherited still counts the previous log's indices.
        metrics.last_applied?;
        Some(MarkOrigin {
            term: metrics.current_term,
            leader,
            lineage: promotion_lineage(&register, p),
        })
    }
}

impl ServerImpl {
    /// The partitions whose read model this node maintains: the ones it
    /// statically owns and the ones it projects through a promotion (#4517).
    pub(crate) fn projected_partitions(&self) -> Vec<u64> {
        (0..self.engine.topology().num_partitions)
            .filter(|&p| {
                self.engine.local_for_partition(p).is_some() || self.projects_promoted_partition(p)
            })
            .collect()
    }

    pub(crate) fn mark_origins(&self) -> MarkOriginReader {
        MarkOriginReader {
            raft: Arc::clone(&self.raft),
            promotion_epoch: Arc::clone(&self.promotion_epoch),
            adoption_pending: Arc::clone(&self.promotion_adoption_pending),
            staged_observer_lineages: Arc::clone(&self.staged_observer_lineages),
        }
    }
}
