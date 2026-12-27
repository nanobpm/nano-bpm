//! Operator hand-back of a manually promoted observer (#4104, follow-up of
//! #3590 / ADR 0072).
//!
//! A manual observer promotion makes the observer the sole voter of every
//! partition. Every AUTOMATIC leadership path (observer reconciliation, the
//! `leader-durable` recovery tick's reclaim and hand-off request, hand-off
//! acceptance) refuses to move such a partition
//! ([`ServerImpl::partition_led_by_live_promoted_observer`]). This module is
//! the one path allowed to bypass that guard: an explicit operator command,
//! run on the promoted observer, that transfers each promoted partition's vote
//! to a caught-up returning voter (the observer stays a learner).
//!
//! Accepted limit (ADR 0072): in-memory nodes only. A disk-backed returning
//! voter keeps a durable adoption record that would make it discard its log
//! at the next restart although it had become the sole voter, and a
//! disk-backed observer keeps a durable promotion marker. Moving the vote
//! safely there needs the durable hand-off reservation protocol
//! (https://github.com/nanobpm/nano-bpm/issues/4673), so the preflight
//! refuses, before anything changes, when this node or a selected returning
//! voter is disk-backed or does not say whether it is.

use std::sync::Arc;

use crate::{ServerImpl, observer_voting_view, voters_without_observers};

/// One partition's outcome of an operator hand-back (#4104).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ObserverHandBack {
    pub(crate) partition: u64,
    /// The voter set the partition was handed to.
    pub(crate) voters: Vec<u64>,
}

/// Why an operator hand-back (#4104) did not (fully) happen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ObserverHandBackError {
    /// This node leads no partition through a published manual promotion
    /// (HTTP 409); nothing changed.
    NotPromoted,
    /// A promotion or hand-back is in flight on this node (HTTP 409).
    InProgress,
    /// Promoted partition `partition` has no caught-up, non-observer learner
    /// to take its vote (HTTP 409); nothing changed. Wait for the returning
    /// voter to catch up and retry.
    NoCaughtUpVoter { partition: u64 },
    /// This node or a selected returning voter (`node`) keeps its Raft log on
    /// disk (HTTP 409); nothing changed. Not retryable: see the module docs.
    DiskBacked { node: u64 },
    /// Selected returning voter `node` did not report whether its Raft log is
    /// on disk (HTTP 409); nothing changed.
    StorageUnknown { node: u64 },
    /// The membership change of `partition` failed (HTTP 500); the partitions
    /// in `handed_back` were already handed back. Retrying hands back the rest.
    Failed {
        partition: u64,
        handed_back: Vec<u64>,
        reason: String,
    },
}

/// The documented recovery path a disk-backed refusal points to.
const REFORM_THE_CLUSTER: &str = "voting stays with the promoted observer, which keeps serving, \
     until you re-form the cluster (ADR 0072, \"Manual promotion for disaster recovery\")";

impl std::fmt::Display for ObserverHandBackError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotPromoted => write!(
                f,
                "hand-back refused: this node leads no partition through a manual observer \
                 promotion; run it on the promoted observer"
            ),
            Self::InProgress => write!(
                f,
                "hand-back refused: an observer promotion or hand-back is already in progress \
                 on this node"
            ),
            Self::NoCaughtUpVoter { partition } => write!(
                f,
                "hand-back refused: partition {partition} has no caught-up returning voter \
                 (a non-observer learner that has acknowledged the whole log); nothing changed, \
                 retry once the returning voters have caught up"
            ),
            Self::DiskBacked { node } => write!(
                f,
                "hand-back refused: node {node} keeps its Raft log on disk, and handing the vote \
                 back on disk-backed nodes is not supported: a returning voter would discard its \
                 log at its next restart. Nothing changed; {REFORM_THE_CLUSTER}"
            ),
            Self::StorageUnknown { node } => write!(
                f,
                "hand-back refused: cannot determine whether returning voter {node} keeps its \
                 Raft log on disk (it is unreachable, still recovering, or runs an older \
                 version), and handing the vote back on disk-backed nodes is not supported. \
                 Nothing changed; retry once every node is up and on this version. If the node \
                 has a data directory, {REFORM_THE_CLUSTER}"
            ),
            Self::Failed {
                partition,
                handed_back,
                reason,
            } => write!(
                f,
                "hand-back of partition {partition} failed: {reason}; partitions \
                 {handed_back:?} were handed back, retry to hand back the rest"
            ),
        }
    }
}

/// The pure decision of a hand-back (#4104): `led[p]` is whether this node
/// leads `p` through a published manual promotion, `disk_backed` whether this
/// node `me` keeps its Raft log on disk, `has_target[p]` whether `p` has a
/// caught-up returning voter. All-or-nothing: refused when nothing is led,
/// when this node is disk-backed (before asking for a caught-up voter, which
/// waiting for would not help), or when ANY led partition lacks a target.
/// Otherwise the led partitions, in order. Total.
pub(crate) fn plan_hand_back(
    led: &[bool],
    (me, disk_backed): (u64, bool),
    has_target: &[bool],
) -> Result<Vec<u64>, ObserverHandBackError> {
    let mut out = Vec::new();
    let mut missing = None;
    let mut i = 0;
    while i < led.len() {
        if led.get(i).copied().unwrap_or(false) {
            if missing.is_none() && !has_target.get(i).copied().unwrap_or(false) {
                missing = Some(i as u64);
            }
            out.push(i as u64);
        }
        i += 1;
    }
    if out.is_empty() {
        return Err(ObserverHandBackError::NotPromoted);
    }
    if disk_backed {
        return Err(ObserverHandBackError::DiskBacked { node: me });
    }
    match missing {
        Some(partition) => Err(ObserverHandBackError::NoCaughtUpVoter { partition }),
        None => Ok(out),
    }
}

/// Whether returning voter `node` may take a vote, given its answer to "is
/// your Raft log on disk?" (`None`: it did not say, so refuse). Pure.
pub(crate) fn admit_returning_voter(
    node: u64,
    disk_backed: Option<bool>,
) -> Result<(), ObserverHandBackError> {
    match disk_backed {
        Some(false) => Ok(()),
        Some(true) => Err(ObserverHandBackError::DiskBacked { node }),
        None => Err(ObserverHandBackError::StorageUnknown { node }),
    }
}

/// Bound on one partition's membership change, so a returning voter that
/// went away again cannot wedge the command.
const HAND_BACK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

impl ServerImpl {
    /// Operator hand-back (#4104): run on a manually promoted observer, hands
    /// every partition it leads through the published promotion back to the
    /// most caught-up returning voter ([`voters_without_observers`]), the only
    /// path that bypasses the automatic-path guard. Preflights every promoted
    /// partition first (all-or-nothing refusal, including every disk-backed
    /// node: see the module docs); then changes the voters partition by
    /// partition. Serialized with [`Self::promote_observer`]; on success the
    /// completed promotion record is dropped, so a later promotion starts
    /// afresh.
    pub(crate) async fn hand_back_observer_promotion(
        &self,
    ) -> Result<Vec<ObserverHandBack>, ObserverHandBackError> {
        let Ok(mut done) = self.observer_promotion.try_lock() else {
            return Err(ObserverHandBackError::InProgress);
        };
        let topology = self.engine.topology().clone();
        let n = topology.num_partitions;
        let me = u64::from(topology.node_id);
        let mut led = Vec::new();
        let mut targets: Vec<Option<(Arc<crate::raft::RaftPartition>, Vec<u64>)>> = Vec::new();
        for p in 0..n {
            let is_led = self.leads_published_manual_promotion(p);
            led.push(is_led);
            let target = if is_led {
                self.raft.get(p).and_then(|part| {
                    let (voters, learners, last_log) = observer_voting_view(&part);
                    voters_without_observers(&voters, &learners, last_log, &topology.observers)
                        .map(|keep| (part, keep))
                })
            } else {
                None
            };
            targets.push(target);
        }
        let has_target: Vec<bool> = targets.iter().map(Option::is_some).collect();
        let disk_backed = self.observer_promotion_root().is_some();
        let plan = plan_hand_back(&led, (me, disk_backed), &has_target)?;
        // Ask every selected returning voter before the first vote moves.
        let returning: std::collections::BTreeSet<u64> = targets
            .iter()
            .flatten()
            .flat_map(|(_, keep)| keep.iter().copied())
            .collect();
        for node in returning {
            admit_returning_voter(node, self.peer_raft_log_on_disk(node).await)?;
        }
        let mut out: Vec<ObserverHandBack> = Vec::new();
        for p in plan {
            let Some((part, voters)) = usize::try_from(p)
                .ok()
                .and_then(|i| targets.get_mut(i))
                .and_then(Option::take)
            else {
                continue;
            };
            let changed =
                tokio::time::timeout(HAND_BACK_TIMEOUT, part.change_voters_to(voters.clone()))
                    .await
                    .unwrap_or_else(|_| {
                        Err(anyhow::anyhow!("timed out after {HAND_BACK_TIMEOUT:?}"))
                    });
            if let Err(e) = changed {
                // A timed-out or errored change may still have committed: only
                // when the COMMITTED membership provably excludes this node
                // did the vote move (#4104 review). Unproven (an appended but
                // uncommitted change, or no evidence) is a failure.
                let moved = crate::promoted_lineage_server::voting_role_evidence(&part, me).await
                    == Some(false);
                if !moved {
                    return Err(ObserverHandBackError::Failed {
                        partition: p,
                        handed_back: out.iter().map(|r| r.partition).collect(),
                        reason: e.to_string(),
                    });
                }
                tracing::warn!(
                    "observer hand-back: partition {p}'s membership change reported {e} but \
                     node {me} no longer votes; treating the vote as moved"
                );
            }
            tracing::warn!(
                "observer hand-back: node {me} handed partition {p}'s vote to {voters:?} by \
                 operator command (#4104)"
            );
            out.push(ObserverHandBack {
                partition: p,
                voters,
            });
        }
        *done = None;
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MEM: (u64, bool) = (3, false);
    const DISK: (u64, bool) = (3, true);

    #[test]
    fn nothing_promoted_is_refused() {
        for me in [MEM, DISK] {
            assert_eq!(
                plan_hand_back(&[false, false], me, &[true, true]),
                Err(ObserverHandBackError::NotPromoted)
            );
            assert_eq!(
                plan_hand_back(&[], me, &[]),
                Err(ObserverHandBackError::NotPromoted)
            );
        }
    }

    #[test]
    fn any_promoted_partition_without_a_voter_refuses_all() {
        assert_eq!(
            plan_hand_back(&[true, true, true], MEM, &[true, false, true]),
            Err(ObserverHandBackError::NoCaughtUpVoter { partition: 1 })
        );
        assert_eq!(
            plan_hand_back(&[true], MEM, &[]),
            Err(ObserverHandBackError::NoCaughtUpVoter { partition: 0 })
        );
    }

    #[test]
    fn only_promoted_partitions_are_handed_back() {
        assert_eq!(
            plan_hand_back(&[true, false, true], MEM, &[true, false, true]),
            Ok(vec![0, 2])
        );
    }

    /// Whether or not a voter has caught up: waiting for one does not help.
    #[test]
    fn a_disk_backed_promoted_observer_is_refused() {
        for has_target in [true, false] {
            assert_eq!(
                plan_hand_back(&[true], DISK, &[has_target]),
                Err(ObserverHandBackError::DiskBacked { node: 3 })
            );
        }
    }

    #[test]
    fn only_a_returning_voter_known_to_be_in_memory_is_admitted() {
        assert_eq!(admit_returning_voter(1, Some(false)), Ok(()));
        assert_eq!(
            admit_returning_voter(1, Some(true)),
            Err(ObserverHandBackError::DiskBacked { node: 1 })
        );
        assert_eq!(
            admit_returning_voter(1, None),
            Err(ObserverHandBackError::StorageUnknown { node: 1 })
        );
    }

    #[test]
    fn storage_refusals_say_why_and_name_the_recovery_path() {
        for e in [
            ObserverHandBackError::DiskBacked { node: 1 },
            ObserverHandBackError::StorageUnknown { node: 1 },
        ] {
            let m = e.to_string();
            assert!(m.contains("Raft log on disk"), "{m}");
            assert!(m.contains("re-form the cluster (ADR 0072"), "{m}");
        }
    }
}
