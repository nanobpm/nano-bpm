//! Election triggers that never restart an election (#5052).
//!
//! `trigger().elect()` only queues a command, and the core runs every queued one:
//! it replaces the running candidate by one of the next term. A caller that
//! repeats the trigger until this node leads therefore keeps a sole voter from
//! ever counting its own vote when saving that vote is slower than the caller.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use openraft::ServerState;
use tokio::sync::{OwnedRwLockReadGuard, RwLock};

use crate::oraft::{Raft, RaftState, Vote};

/// Keeps another member's RPCs out between a look at this member's vote and the
/// election that follows from it (#5282). The core has no election that depends
/// on the vote, and an RPC handled in between could have made it follow a leader,
/// which the election would then depose. One per raft node, in its extensions.
#[derive(Clone, Default)]
pub(crate) struct VoteGate(Arc<RwLock<()>>);

impl VoteGate {
    pub(crate) fn of(raft: &Raft) -> Self {
        raft.extension()
    }

    /// Held while the core handles an RPC that can change the vote.
    pub(crate) async fn rpc(&self) -> OwnedRwLockReadGuard<()> {
        Arc::clone(&self.0).read_owned().await
    }
}

/// Whether the core runs an election that needs only this node's own vote. It
/// always ends in leadership, so there is nothing to retry. (After a restart
/// openraft starts as a follower or learner, so a candidate is a live one.)
fn sole_voter_election_runs(state: &RaftState) -> bool {
    state.server_state == ServerState::Candidate
        && state.membership_state.effective().voter_ids().count() == 1
}

/// Triggers the elections of one raft node, at most one at a time.
#[derive(Clone)]
pub(super) struct ElectionTrigger {
    raft: Raft,
    /// A trigger is on its way through the core's queue.
    queued: Arc<AtomicBool>,
}

/// Lets the next trigger through, however the one before it ended.
struct Handled(Arc<AtomicBool>);

impl Drop for Handled {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

impl ElectionTrigger {
    pub(super) fn new(raft: Raft) -> Self {
        Self {
            raft,
            queued: Arc::default(),
        }
    }

    /// Asks the core to campaign, without waiting for it. `false`: the previous
    /// trigger is still queued, so this one adds nothing.
    pub(super) fn trigger(&self) -> bool {
        self.campaign(false)
    }

    /// [`trigger`](Self::trigger), but the core asks with a pre-vote first and
    /// leaves its term alone unless a quorum would elect it.
    pub(super) fn trigger_pre_vote(&self) -> bool {
        self.campaign(true)
    }

    /// Campaigns if this member's vote is still `vote` and no election of its own
    /// runs, and returns once the core has started the election. `false`: it did
    /// not, or an RPC that may change the vote is being handled. It does not wait
    /// for that RPC, because others would queue behind it, and a snapshot can
    /// take long.
    ///
    /// The core can still count a vote between the look and the election. That is
    /// harmless: it ignores the command once it leads.
    ///
    /// Accepted limit: openraft has no election that depends on the state, so the
    /// look and the command are two messages. If this member's election timer
    /// fires between them, the command replaces that election by one in the next
    /// term. That costs one unnecessary election and no committed entry: the
    /// winner still needs a majority and an up-to-date log.
    pub(super) async fn campaign_if_vote_is(&self, vote: Vote) -> anyhow::Result<bool> {
        let gate = VoteGate::of(&self.raft);
        let Ok(_no_rpc) = gate.0.try_write() else {
            return Ok(false);
        };
        let may =
            move |s: &RaftState| *s.vote_ref() == vote && s.server_state != ServerState::Candidate;
        elect(&self.raft, false, may).await
    }

    fn campaign(&self, pre_vote: bool) -> bool {
        if self.queued.swap(true, Ordering::SeqCst) {
            return false;
        }
        let handled = Handled(Arc::clone(&self.queued));
        let raft = self.raft.clone();
        tokio::spawn(async move {
            let _handled = handled;
            if let Err(e) = elect(&raft, pre_vote, |s| !sole_voter_election_runs(s)).await {
                tracing::warn!("could not trigger a raft election: {e}");
            }
        });
        true
    }
}

/// Returns once the core has run the election command. `false`: `may` refused it,
/// or the member is still copying its leader's log and does not lead from it
/// (#5040).
///
/// `may` is judged under the copying lock. An append that outlives its caller
/// holds only that lock, and no longer the [`VoteGate`] (#5282).
async fn elect(
    raft: &Raft,
    pre_vote: bool,
    may: impl FnOnce(&RaftState) -> bool + Send + 'static,
) -> anyhow::Result<bool> {
    let elect = async {
        if !raft.with_raft_state(may).await? {
            return Ok(false);
        }
        raft.trigger().elect(pre_vote).await?;
        raft.with_raft_state(|_| ()).await?;
        Ok(true)
    };
    super::replayed_vote::ReplayedVote::of(raft)
        .elect_unless_replaying(raft, elect)
        .await
}
