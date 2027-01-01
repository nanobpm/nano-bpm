//! A member that is still copying its leader's log does not lead from an old
//! membership in it (#5040).
//!
//! A former sole voter that restarted empty is sent the log from its start.
//! While the batches it holds end before the hand-off, that log names it as the
//! only voter. openraft would elect it beside its leader once it has not heard
//! from the leader for a while, and has no hook to refuse an election. So the
//! member's elections are switched off before an append that can leave it as the
//! only voter, and switched on again once its membership is known to be current.

use std::sync::Arc;

use openraft::EntryPayload;
use openraft::async_runtime::WatchReceiver;
use openraft::raft::{AppendEntriesRequest, AppendResult};
use tokio::sync::Mutex;

use crate::oraft::{LogId, Raft, RaftState};
use crate::raft::{NodeId, RaftConfig};

/// A leader's term and node, ordered as openraft orders them.
type Leader = (u64, NodeId);

fn position(id: &LogId) -> (Leader, u64) {
    let leader = id.committed_leader_id();
    ((leader.term, leader.node_id), id.index)
}

/// Whether the membership that names this node as the only voter is an old one.
///
/// While this node really is the only voter, nobody else can lead and nothing
/// commits without it. So the membership is old if this node accepted entries
/// from another leader (`source`) and its log (`last`) does not reach that
/// leader's own entries yet, or lacks entries it committed (`leader_committed`).
/// A leader that hands the group to this node does neither: it writes the
/// membership itself, or, elected again before that committed (#4673), writes
/// its first entry right after it. With that entry and no later membership, the
/// leader was elected by this node's vote.
fn is_old(
    source: Option<Leader>,
    leader_committed: Option<(Leader, u64)>,
    last: Option<(Leader, u64)>,
) -> bool {
    match source {
        None => false,
        Some(source) => last.is_some_and(|(l, _)| l < source) || leader_committed > last,
    }
}

fn names_only(mut voters: impl Iterator<Item = NodeId>, me: NodeId) -> bool {
    voters.next() == Some(me) && voters.next().is_none()
}

#[derive(Default)]
struct Copying {
    /// The newest other leader whose entries this member accepted while it was,
    /// or became, the only voter. The vote alone does not tell: a sole voter can
    /// learn the higher vote of an unrelated leader. Not persisted, so a
    /// restarted member knows nothing until it hears its leader again.
    source: Option<Leader>,
    /// This switched the member's elections off.
    holds_elections: bool,
}

/// One per raft node, kept in its extensions. The lock is held from before an
/// append that matters until its outcome is judged, so nobody sees its
/// membership without its leader.
#[derive(Clone, Default)]
pub(crate) struct ReplayedVote(Arc<Mutex<Copying>>);

impl ReplayedVote {
    pub(crate) fn of(raft: &Raft) -> Self {
        raft.extension()
    }

    /// Whether this member is the only voter by an old membership.
    pub(crate) async fn replays(&self, raft: &Raft) -> anyhow::Result<bool> {
        let copying = self.0.lock().await;
        replays(raft, &copying).await
    }

    /// Runs `elect` unless this member is the only voter by an old membership.
    /// Its own vote would hide that the membership is old.
    pub(crate) async fn elect_unless_replaying(
        &self,
        raft: &Raft,
        elect: impl Future<Output = anyhow::Result<()>>,
    ) -> anyhow::Result<()> {
        let copying = self.0.lock().await;
        if replays(raft, &copying).await? {
            tracing::debug!("the only voter by an old membership, do not elect");
            return Ok(());
        }
        elect.await
    }

    /// Appends another leader's entries. `voters` are this member's before it.
    pub(crate) async fn append(
        &self,
        raft: &Raft,
        me: NodeId,
        voters: &[NodeId],
        req: AppendEntriesRequest<RaftConfig>,
    ) -> anyhow::Result<AppendResult<RaftConfig>> {
        let becomes_only_voter = req.entries.iter().any(|e| match &e.payload {
            EntryPayload::Membership(m) => names_only(m.voter_ids(), me),
            _ => false,
        });
        if !becomes_only_voter && !names_only(voters.iter().copied(), me) {
            let response = raft.append_entries(req).await?;
            self.release_if_current(raft).await?;
            return Ok(response);
        }
        // A task of its own: a caller that goes away must not leave the
        // elections of a member off that just became its group's only voter.
        let (this, raft) = (self.clone(), raft.clone());
        tokio::spawn(async move {
            let mut copying = this.0.lock().await;
            if raft.runtime_config().is_elect_enabled() {
                raft.runtime_config().elect(false);
                copying.holds_elections = true;
            }
            let leader = req.vote.leader_id();
            let source = (leader.term, leader.node_id);
            let response = raft.append_entries(req).await;
            if matches!(response, Ok(Ok(_))) {
                copying.source = copying.source.max(Some(source));
            }
            release(&raft, &mut copying).await?;
            Ok(response?)
        })
        .await?
    }

    /// Switches the elections on again if this switched them off and the
    /// member's membership is not an old one (any more).
    pub(crate) async fn release_if_current(&self, raft: &Raft) -> anyhow::Result<()> {
        release(raft, &mut *self.0.lock().await).await
    }
}

async fn release(raft: &Raft, copying: &mut Copying) -> anyhow::Result<()> {
    if copying.holds_elections && !replays(raft, copying).await? {
        copying.holds_elections = false;
        raft.runtime_config().elect(true);
    }
    Ok(())
}

async fn replays(raft: &Raft, copying: &Copying) -> anyhow::Result<bool> {
    let me = raft.metrics().borrow_watched().id;
    let source = copying.source;
    if source.is_none() {
        return Ok(false);
    }
    let judge = move |s: &RaftState| {
        let effective = s.membership_state.effective();
        names_only(effective.voter_ids(), me)
            && s.vote_ref().leader_id().node_id != me
            && is_old(
                source,
                s.cluster_committed().map(position),
                s.log_ids.last().map(position),
            )
    };
    Ok(raft.with_raft_state(judge).await?)
}

#[cfg(test)]
mod tests {
    use super::is_old;

    #[test]
    fn a_sole_membership_is_old_only_by_a_newer_or_further_leader() {
        let (old, new) = ((1, 1), (3, 0));
        let at = |index| Some((new, index));
        // Nothing accepted from another leader.
        assert!(!is_old(None, at(9), at(2)));
        // The log ends before the newer leader's own entries.
        assert!(is_old(Some(new), None, Some((old, 0))));
        // The newer leader's first entry follows the membership (#4673).
        assert!(!is_old(Some(new), None, at(3)));
        // The leader committed more than was received.
        assert!(is_old(Some(new), at(9), at(2)));
        // A completed hand-off, committed or not.
        assert!(!is_old(Some(new), at(2), at(2)));
        assert!(!is_old(Some(new), at(1), at(2)));
        assert!(!is_old(Some(new), None, at(2)));
    }
}
