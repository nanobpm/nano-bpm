//! Peer lineage discovery for observer promotion (#3782), kept out of
//! `main.rs`: an earlier promotion this observer missed is known only to the
//! observers that adopted it, so a promotion asks every other observer first.

use std::sync::atomic::Ordering;

use nano_server_runtime::observer_promotion::{
    PromotionRefusal, discovered_incumbents, promotion_witnesses,
};

use crate::{ObserverPromotionError, ServerImpl};

impl ServerImpl {
    /// Marks this node's lineage state authoritative for peer lineage
    /// discovery: called once the Raft bootstrap has recovered every
    /// promoted/adopted lineage and hosted every member, so a restarting
    /// node never reports an empty, incomplete incumbent list.
    pub(crate) fn mark_lineage_discovery_authoritative(&self) {
        self.lineage_discovery_authoritative
            .store(true, Ordering::Release);
    }

    /// Reserves a manual promotion on this node (#4447) until the guard is
    /// dropped. While reserved, [`Self::promotion_lineages_report`] lists
    /// this node as an incumbent: a peer promoting concurrently then finds
    /// it reachable and refuses. The reservation is taken before discovery,
    /// so of two overlapping promotions at least one sees the other (both
    /// refusing is the safe outcome; the operator retries one).
    pub(crate) fn reserve_promotion(&self) -> PromotionReservation {
        self.promotion_reservation.store(true, Ordering::SeqCst);
        PromotionReservation(self.promotion_reservation.clone())
    }

    /// Whether a promotion reservation is live on this node.
    pub(crate) fn promotion_reserved(&self) -> bool {
        self.promotion_reservation.load(Ordering::SeqCst)
    }

    /// The witnesses a promotion must consult: the configured voters plus
    /// this node's own current-lineage incumbents and those discovered from
    /// peer observers. Refuses on a node that is not an observer.
    pub(crate) async fn promotion_voters(
        &self,
        topology: &crate::cluster::Topology,
    ) -> Result<Vec<u32>, ObserverPromotionError> {
        if !topology.is_local_observer() {
            return Err(ObserverPromotionError::Refused(
                PromotionRefusal::NotAnObserver,
            ));
        }
        let discovered = self.discover_peer_observer_incumbents().await?;
        let mut incumbents = self.current_lineage_incumbents(topology.num_partitions);
        incumbents.extend(discovered);
        Ok(promotion_witnesses(
            &topology.voters(),
            &incumbents,
            topology.node_id,
        ))
    }

    /// The current-lineage incumbents the other configured observers know.
    /// An observer that does not answer adds nothing (it is lost, like a
    /// voter); one that answers but does not report refuses the promotion
    /// ([`discovered_incumbents`]).
    async fn discover_peer_observer_incumbents(&self) -> Result<Vec<u32>, ObserverPromotionError> {
        let topology = self.engine.topology().clone();
        let others: Vec<u32> = topology
            .observers
            .iter()
            .copied()
            .filter(|&o| o != topology.node_id)
            .collect();
        let mut answered = Vec::with_capacity(others.len());
        let mut reported = Vec::with_capacity(others.len());
        for &o in &others {
            let answers = self.promotion_witness_answers(o).await;
            answered.push(answers);
            reported.push(if answers {
                self.peer_observer_incumbents(o).await
            } else {
                None
            });
        }
        discovered_incumbents(&others, &answered, &reported)
            .map_err(ObserverPromotionError::Refused)
    }

    /// This node's answer to a peer's lineage discovery: 503 until boot
    /// lineage recovery is authoritative (an early empty list would let a
    /// stale observer drop a reachable incumbent from its witnesses), then
    /// 200 with the current-lineage incumbents.
    pub(crate) fn promotion_lineages_report(&self) -> (u16, serde_json::Value) {
        if !self.lineage_discovery_authoritative.load(Ordering::Acquire) {
            return (
                503,
                serde_json::json!({ "detail": "lineage recovery in progress" }),
            );
        }
        let topology = self.engine.topology().clone();
        let num_partitions = topology.num_partitions;
        // #4447: a partition this node does not host (e.g. skipped at boot
        // because its log is fenced) contributes no voters, so a list without
        // it could omit that partition's incumbent: report inconclusive.
        // Only observers are asked (an observer hosts every partition).
        if topology.is_local_observer() && (0..num_partitions).any(|p| self.raft.get(p).is_none()) {
            return (
                503,
                serde_json::json!({ "detail": "lineage state incomplete" }),
            );
        }
        let incumbents = reported_incumbents(
            topology.node_id,
            || self.promotion_reserved(),
            || self.current_lineage_incumbents(num_partitions),
        );
        (
            200,
            serde_json::json!({
                "incumbents": incumbents,
                RESERVATION_AWARE_FIELD: true,
                RAFT_LOG_ON_DISK_FIELD: self.observer_promotion_root().is_some(),
            }),
        )
    }

    /// Whether peer `node` keeps its Raft log on disk, as it reports itself,
    /// or `None` when that cannot be determined: it does not answer, its boot
    /// recovery is not finished, or it runs a version without the field.
    pub(crate) async fn peer_raft_log_on_disk(&self, node: u64) -> Option<bool> {
        let link = self.peers.link(u32::try_from(node).ok()?).await.ok()?;
        let res = link.promotion_lineages().await.ok()?;
        if res.status != 200 {
            return None;
        }
        parse_raft_log_on_disk(&res.body?)
    }

    /// One peer observer's reported current-lineage incumbents, or `None`
    /// when it did not report them.
    async fn peer_observer_incumbents(&self, node: u32) -> Option<Vec<u32>> {
        let link = self.peers.link(node).await.ok()?;
        let res = link.promotion_lineages().await.ok()?;
        if res.status != 200 {
            return None;
        }
        parse_incumbents_report(&res.body?)
    }
}

/// The report field that marks a reservation-aware observer (#4447). An
/// older observer in a mixed-version cluster answers without it: it never
/// reports its own in-flight promotion, so its list cannot be trusted.
pub(crate) const RESERVATION_AWARE_FIELD: &str = "reservationAware";

/// The report field that says whether the reporting node keeps its Raft log
/// on disk (#4104). An older node answers without it.
pub(crate) const RAFT_LOG_ON_DISK_FIELD: &str = "raftLogOnDisk";

/// Parses [`RAFT_LOG_ON_DISK_FIELD`]; `None` when absent or malformed.
pub(crate) fn parse_raft_log_on_disk(body: &serde_json::Value) -> Option<bool> {
    body.get(RAFT_LOG_ON_DISK_FIELD)?.as_bool()
}

/// Parses a peer's discovery report, or `None` (the peer did not report,
/// which refuses the promotion) when it is malformed or comes from an
/// observer that does not report promotion reservations.
pub(crate) fn parse_incumbents_report(body: &serde_json::Value) -> Option<Vec<u32>> {
    if body.get(RESERVATION_AWARE_FIELD)?.as_bool() != Some(true) {
        return None;
    }
    let list = body.get("incumbents")?.as_array()?;
    let mut out = Vec::with_capacity(list.len());
    for v in list {
        out.push(u32::try_from(v.as_u64()?).ok()?);
    }
    Some(out)
}

#[cfg(test)]
mod report_parse_tests {
    use super::{
        RAFT_LOG_ON_DISK_FIELD, RESERVATION_AWARE_FIELD, parse_incumbents_report,
        parse_raft_log_on_disk,
    };

    /// #4104: an older node's report lacks the field, so its storage is
    /// unknown, never assumed in-memory.
    #[test]
    fn a_report_without_the_storage_field_is_unknown() {
        let old = serde_json::json!({ "incumbents": [], RESERVATION_AWARE_FIELD: true });
        assert_eq!(parse_raft_log_on_disk(&old), None);
        let bad = serde_json::json!({ RAFT_LOG_ON_DISK_FIELD: "no" });
        assert_eq!(parse_raft_log_on_disk(&bad), None);
        for v in [false, true] {
            let new = serde_json::json!({ RAFT_LOG_ON_DISK_FIELD: v });
            assert_eq!(parse_raft_log_on_disk(&new), Some(v));
        }
    }

    /// #4447: a pre-reservation observer (mixed-version rolling upgrade)
    /// answers 200 with a list but no marker; it must count as not reporting.
    #[test]
    fn a_report_without_reservation_support_is_not_trusted() {
        let old = serde_json::json!({ "incumbents": [] });
        assert_eq!(parse_incumbents_report(&old), None);
        let off = serde_json::json!({ "incumbents": [], RESERVATION_AWARE_FIELD: false });
        assert_eq!(parse_incumbents_report(&off), None);
    }

    #[test]
    fn a_reservation_aware_report_is_parsed() {
        let new = serde_json::json!({ "incumbents": [1, 2], RESERVATION_AWARE_FIELD: true });
        assert_eq!(parse_incumbents_report(&new), Some(vec![1, 2]));
    }
}

/// The incumbents a discovery report lists. The reservation is read BEFORE
/// the incumbents are collected: a local promotion that completes in between
/// clears its reservation only after it is visible as an incumbent, so one of
/// the two reads always sees this node. The reverse order could miss both.
pub(crate) fn reported_incumbents(
    node_id: u32,
    reserved: impl FnOnce() -> bool,
    collect: impl FnOnce() -> Vec<u32>,
) -> Vec<u32> {
    let reserved = reserved();
    let mut incumbents = collect();
    if reserved && !incumbents.contains(&node_id) {
        incumbents.push(node_id);
    }
    incumbents
}

#[cfg(test)]
mod report_order_tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::reported_incumbents;

    /// #4447: a promotion that completes (clearing its reservation) between
    /// the two reads must not drop this node from the report.
    #[test]
    fn reservation_cleared_during_collection_still_reports_self() {
        let flag = AtomicBool::new(true);
        let got = reported_incumbents(
            7,
            || flag.load(Ordering::SeqCst),
            || {
                flag.store(false, Ordering::SeqCst);
                vec![1]
            },
        );
        assert!(got.contains(&7), "{got:?}");
    }

    #[test]
    fn no_duplicate_when_already_incumbent() {
        assert_eq!(reported_incumbents(7, || true, || vec![7]), vec![7]);
    }
}

/// A live promotion reservation (#4447); released on drop, so a refused or
/// failed promotion never blocks a retry.
pub(crate) struct PromotionReservation(std::sync::Arc<std::sync::atomic::AtomicBool>);

impl Drop for PromotionReservation {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}
