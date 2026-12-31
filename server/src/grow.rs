//! The part of a growing cluster that needs this node's partitions (#4337, ADR
//! 0076): the conversion of the single node's data at start, and what the runner
//! of a layout change asks this member.

use std::collections::BTreeSet;
use std::path::Path;
use std::time::Duration;

use nano_server_raft::layout_group::{
    ClusterLayout, PartitionMembers, PartitionStep, PartitionView,
};
use nano_server_raft::raft::MembershipStep;
use nano_server_raft::raft_net::BoxFuture;
use openraft::{BasicNode, LogId};

use crate::ServerImpl;
use crate::layout_group::Resolved;

/// How long a leader may take to prove that a quorum still follows it.
const LEADS_TIMEOUT: Duration = Duration::from_secs(5);
/// How long one membership entry may take to commit.
const CHANGE_TIMEOUT: Duration = Duration::from_secs(20);
/// How long a store may take to reach what is committed.
const STORE_TIMEOUT: Duration = Duration::from_secs(10);
/// A member this many log entries behind counts as caught up: it still holds up
/// a commit only for the moment it needs to read them.
const CAUGHT_UP_ENTRIES: u64 = 1000;

/// Converts the data of the single node that the cluster grows from (G1). It is
/// repeated after a crash, and does nothing once the data is converted.
pub(crate) fn convert_single_node(
    root: &Path,
    db: Option<&Path>,
    resolved: &Resolved,
) -> Result<(), String> {
    let topology = &resolved.topology;
    if !resolved.growing || topology.node_id != 0 || topology.num_partitions != 1 {
        return Ok(());
    }
    let root = nano_server_storage::basecopy::parent_dir(&root.join("journal")).to_path_buf();
    match nano_server_storage::single_to_multi::convert_single_to_multi(&root, db) {
        Ok(true) => {
            tracing::info!("converted the data of the single node for a cluster");
            Ok(())
        }
        Ok(false) => Ok(()),
        Err(e) => Err(format!(
            "cannot convert the data of the single node in {}: {e}",
            root.display()
        )),
    }
}

/// This node's partitions, for the runner of a layout change.
pub(crate) struct Partitions(pub(crate) ServerImpl);

impl Partitions {
    async fn leader_view(&self, p: u64) -> Option<PartitionView> {
        let part = self.0.raft_registry().get(p)?;
        let me = u64::from(self.0.engine.topology().node_id);
        if part.raft.metrics().borrow().current_leader != Some(me) {
            return None;
        }
        tokio::time::timeout(LEADS_TIMEOUT, part.ensure_linearizable())
            .await
            .ok()?
            .ok()?;
        let entry = part.committed_membership_entry().await?;
        let ids = |set: &BTreeSet<u64>| -> BTreeSet<u32> {
            set.iter()
                .filter_map(|&id| u32::try_from(id).ok())
                .collect()
        };
        let voters: Vec<BTreeSet<u32>> = entry.voters.iter().map(ids).collect();
        let learners = ids(&entry.learners);
        let caught_up = voters
            .iter()
            .flatten()
            .chain(&learners)
            .copied()
            .filter(|&id| {
                let id = u64::from(id);
                id != me
                    && !part.last_rpc_failed(id)
                    && part.learner_matched(id).is_some()
                    && part
                        .replication_lag(id)
                        .is_some_and(|lag| lag <= CAUGHT_UP_ENTRIES)
            })
            .collect();
        Some(PartitionView {
            entry: entry.log_id?,
            voters,
            learners,
            caught_up,
        })
    }

    async fn change(
        &self,
        p: u64,
        step: PartitionStep,
        expected: LogId<u64>,
    ) -> Result<(), String> {
        let part = self
            .0
            .raft_registry()
            .get(p)
            .ok_or_else(|| format!("this member has no copy of partition {p}"))?;
        let step = match step {
            PartitionStep::AddLearner(id) => {
                // The log starts after the state of the single node. A member
                // that replayed it from its first entry would lack that state.
                if !self.0.ensure_promotion_seed_snapshot(&part, p).await {
                    return Err(format!("partition {p} has no snapshot yet"));
                }
                let topology = self.0.engine.topology();
                let address = topology.peer_addr(id).unwrap_or_default();
                MembershipStep::AddLearner(id.into(), BasicNode::new(address))
            }
            PartitionStep::RemoveLearner(id) => MembershipStep::RemoveLearner(id.into()),
            PartitionStep::Voters(voters) => {
                MembershipStep::Voters(voters.into_iter().map(u64::from).collect())
            }
        };
        tokio::time::timeout(CHANGE_TIMEOUT, part.change_membership_once(step, expected))
            .await
            .map_err(|_| format!("partition {p} did not commit the change in time"))?
            .map(|_| ())
            .map_err(|e| e.to_string())
    }
}

impl PartitionMembers for Partitions {
    fn view(&self, partition: u64) -> BoxFuture<'_, Option<PartitionView>> {
        Box::pin(self.leader_view(partition))
    }

    fn change(
        &self,
        partition: u64,
        step: PartitionStep,
        expected: LogId<u64>,
    ) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(Partitions::change(self, partition, step, expected))
    }

    fn store_is_complete(&self, partition: u64) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(self.0.voter_read_is_current(partition, STORE_TIMEOUT))
    }

    fn follow(&self, layout: &ClusterLayout) {
        let topology = self.0.engine.topology();
        // Version 1 of a growing cluster has only the first member. Until the
        // next one lists the others, the settings do.
        if layout.members.len() < topology.peers.len() {
            return;
        }
        if topology.follow_layout(&layout.hosted_placement()) {
            tracing::info!("follows version {} of the cluster layout", layout.version);
        } else {
            tracing::error!(
                "version {} of the cluster layout moves a preferred leader, which needs a restart \
                 of this member",
                layout.version
            );
        }
    }
}
