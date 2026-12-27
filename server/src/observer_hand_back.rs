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
//! to a caught-up returning voter (the observer stays a learner) and retires
//! the durable promotion marker, so a restart never resumes the lineage.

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
    /// The membership change of `partition` failed (HTTP 500); the partitions
    /// in `handed_back` were already handed back. Retrying hands back the rest.
    Failed {
        partition: u64,
        handed_back: Vec<u64>,
        reason: String,
    },
}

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

/// One partition's step in a hand-back plan (#4104).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HandBackStep {
    /// Move the vote to the returning voter, then retire the marker entry.
    Transfer,
    /// The vote already moved (an earlier hand-back whose membership change
    /// committed but whose completion timed out, or whose marker retirement
    /// failed): only retire the durable marker entry.
    RetireOnly,
}

/// The pure decision of a hand-back (#4104): `led[p]` is whether this node
/// leads `p` through a published manual promotion, `has_target[p]` whether
/// `p` has a caught-up returning voter, `stale_marked[p]` whether the durable
/// marker still covers `p` although this node no longer votes in it (a
/// half-finished earlier hand-back). All-or-nothing: refused when there is
/// nothing to do, or when ANY led partition lacks a target. Otherwise the
/// partitions with their step, in order. Total.
pub(crate) fn plan_hand_back(
    led: &[bool],
    has_target: &[bool],
    stale_marked: &[bool],
) -> Result<Vec<(u64, HandBackStep)>, ObserverHandBackError> {
    let mut out = Vec::new();
    let mut i = 0;
    let n = if led.len() > stale_marked.len() {
        led.len()
    } else {
        stale_marked.len()
    };
    while i < n {
        if led.get(i).copied().unwrap_or(false) {
            if !has_target.get(i).copied().unwrap_or(false) {
                return Err(ObserverHandBackError::NoCaughtUpVoter {
                    partition: i as u64,
                });
            }
            out.push((i as u64, HandBackStep::Transfer));
        } else if stale_marked.get(i).copied().unwrap_or(false) {
            out.push((i as u64, HandBackStep::RetireOnly));
        }
        i += 1;
    }
    if out.is_empty() {
        return Err(ObserverHandBackError::NotPromoted);
    }
    Ok(out)
}

/// Bound on one partition's membership change, so a returning voter that
/// went away again cannot wedge the command.
const HAND_BACK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

impl ServerImpl {
    /// Operator hand-back (#4104): run on a manually promoted observer, hands
    /// every partition it leads through the published promotion back to the
    /// most caught-up returning voter ([`voters_without_observers`]), the only
    /// path that bypasses the automatic-path guard. Preflights every promoted
    /// partition first (all-or-nothing refusal); then, per partition, changes
    /// the voters and retires that partition from the durable promotion
    /// marker. Serialized with [`Self::promote_observer`]; on success the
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
        let root = self.observer_promotion_root();
        // Repeat the marker directory's durability barrier before reading
        // the marker (#4104 review): an earlier retirement may have unlinked
        // or renamed the marker and then failed its directory sync, so the
        // retired entry is no longer visible below yet not durable. Syncing
        // here, unconditionally, makes that retirement durable on every
        // retry without tracking it separately.
        if let Some(r) = root.as_deref() {
            let _guard = crate::promoted_lineage::marker_lock();
            crate::promoted_lineage::sync_dir_if_present(&crate::promoted_lineage::raft_dir(r))
                .map_err(|e| ObserverHandBackError::Failed {
                    partition: 0,
                    handed_back: Vec::new(),
                    reason: format!(
                        "syncing the observer promotion marker directory failed: {e}; retry"
                    ),
                })?;
        }
        // An unreadable marker leaves no partition stale-marked here; the
        // retirement of a led partition below then reports the read error.
        let marker = root
            .as_deref()
            .and_then(|r| crate::promoted_lineage::read_marker(r).ok().flatten())
            .filter(|m| m.node == me);
        let mut led = Vec::new();
        let mut stale_marked = Vec::new();
        let mut targets: Vec<Option<(Arc<crate::raft::RaftPartition>, Vec<u64>)>> = Vec::new();
        for p in 0..n {
            let is_led = self.leads_published_manual_promotion(p);
            led.push(is_led);
            // Marked, but this node no longer votes: an earlier hand-back
            // moved the vote without retiring the marker (#4104 review).
            // Only COMMITTED non-voting membership counts (#4104 review):
            // the effective membership may already exclude this node while
            // the joint configuration still requires it.
            let mut stale = false;
            if !is_led
                && marker.as_ref().is_some_and(|m| m.epoch_of(p).is_some())
                && let Some(part) = self.raft.get(p)
            {
                stale = crate::promoted_lineage_server::voting_role_evidence(&part, me).await
                    == Some(false);
            }
            stale_marked.push(stale);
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
        let plan = plan_hand_back(&led, &has_target, &stale_marked)?;
        let mut out: Vec<ObserverHandBack> = Vec::new();
        for (p, step) in plan {
            let voters = match step {
                HandBackStep::RetireOnly => self
                    .raft
                    .get(p)
                    .map(|part| observer_voting_view(&part).0)
                    .unwrap_or_default(),
                HandBackStep::Transfer => {
                    let Some((part, keep)) = usize::try_from(p)
                        .ok()
                        .and_then(|i| targets.get_mut(i))
                        .and_then(Option::take)
                    else {
                        continue;
                    };
                    let changed = tokio::time::timeout(
                        HAND_BACK_TIMEOUT,
                        part.change_voters_to(keep.clone()),
                    )
                    .await
                    .unwrap_or_else(|_| {
                        Err(anyhow::anyhow!("timed out after {HAND_BACK_TIMEOUT:?}"))
                    });
                    if let Err(e) = changed {
                        // A timed-out or errored change may still have
                        // committed: only when the COMMITTED membership
                        // provably excludes this node did the vote move, so
                        // the marker must still be retired (#4104 review).
                        // Unproven (an appended but uncommitted change, or
                        // no evidence) keeps the marker.
                        let moved = crate::promoted_lineage_server::voting_role_evidence(&part, me)
                            .await
                            == Some(false);
                        if !moved {
                            return Err(ObserverHandBackError::Failed {
                                partition: p,
                                handed_back: out.iter().map(|r| r.partition).collect(),
                                reason: e.to_string(),
                            });
                        }
                        tracing::warn!(
                            "observer hand-back: partition {p}'s membership change reported \
                             {e} but node {me} no longer votes; treating the vote as moved"
                        );
                    }
                    tracing::warn!(
                        "observer hand-back: node {me} handed partition {p}'s vote to {keep:?} \
                         by operator command (#4104)"
                    );
                    keep
                }
            };
            // The vote moved: a restart must not resume the promoted lineage.
            // A failure here keeps the marker entry; a retry retires it via
            // the stale-marked RetireOnly step.
            if let Some(root) = root.as_deref() {
                let guard = crate::promoted_lineage::marker_lock();
                if let Err(e) =
                    crate::promoted_lineage::retire_partition_locked(&guard, root, p, me)
                {
                    return Err(ObserverHandBackError::Failed {
                        partition: p,
                        handed_back: out.iter().map(|r| r.partition).collect(),
                        reason: format!(
                            "the vote moved but retiring the durable promotion marker failed: \
                             {e}; retry to retire it"
                        ),
                    });
                }
            }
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

    #[test]
    fn nothing_promoted_is_refused() {
        assert_eq!(
            plan_hand_back(&[false, false], &[true, true], &[false, false]),
            Err(ObserverHandBackError::NotPromoted)
        );
        assert_eq!(
            plan_hand_back(&[], &[], &[]),
            Err(ObserverHandBackError::NotPromoted)
        );
    }

    #[test]
    fn any_promoted_partition_without_a_voter_refuses_all() {
        assert_eq!(
            plan_hand_back(&[true, true, true], &[true, false, true], &[]),
            Err(ObserverHandBackError::NoCaughtUpVoter { partition: 1 })
        );
        assert_eq!(
            plan_hand_back(&[true], &[], &[]),
            Err(ObserverHandBackError::NoCaughtUpVoter { partition: 0 })
        );
    }

    #[test]
    fn only_promoted_partitions_are_handed_back() {
        assert_eq!(
            plan_hand_back(&[true, false, true], &[true, false, true], &[false; 3]),
            Ok(vec![
                (0, HandBackStep::Transfer),
                (2, HandBackStep::Transfer)
            ])
        );
    }

    /// #4104 review: a partition whose vote moved in an earlier hand-back but
    /// whose marker entry survived (timeout after commit, retirement failure)
    /// is retired on retry even though this node no longer leads it.
    #[test]
    fn stale_marked_partition_is_retired_on_retry() {
        assert_eq!(
            plan_hand_back(&[false, true], &[false, true], &[true, false]),
            Ok(vec![
                (0, HandBackStep::RetireOnly),
                (1, HandBackStep::Transfer)
            ])
        );
        assert_eq!(
            plan_hand_back(&[false, false], &[], &[false, true]),
            Ok(vec![(1, HandBackStep::RetireOnly)])
        );
    }
}
