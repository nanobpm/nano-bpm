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
        let num_partitions = self.engine.topology().num_partitions;
        let incumbents = self.current_lineage_incumbents(num_partitions);
        (200, serde_json::json!({ "incumbents": incumbents }))
    }

    /// One peer observer's reported current-lineage incumbents, or `None`
    /// when it did not report them.
    async fn peer_observer_incumbents(&self, node: u32) -> Option<Vec<u32>> {
        let link = self.peers.link(node).await.ok()?;
        let res = link.promotion_lineages().await.ok()?;
        if res.status != 200 {
            return None;
        }
        let list = res.body?.get("incumbents")?.as_array()?.clone();
        let mut out = Vec::with_capacity(list.len());
        for v in list {
            out.push(u32::try_from(v.as_u64()?).ok()?);
        }
        Some(out)
    }
}
