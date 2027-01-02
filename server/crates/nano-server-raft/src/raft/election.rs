//! Election triggers that never restart an election (#5052).
//!
//! `trigger().elect()` only queues a command, and the core runs every queued one:
//! it replaces the running candidate by one of the next term. A caller that
//! repeats the trigger until this node leads therefore keeps a sole voter from
//! ever counting its own vote when saving that vote is slower than the caller.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use openraft::ServerState;

use crate::oraft::{Raft, RaftState};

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

    fn campaign(&self, pre_vote: bool) -> bool {
        if self.queued.swap(true, Ordering::SeqCst) {
            return false;
        }
        let handled = Handled(Arc::clone(&self.queued));
        let raft = self.raft.clone();
        tokio::spawn(async move {
            let _handled = handled;
            let elect = async {
                if !raft.with_raft_state(sole_voter_election_runs).await? {
                    raft.trigger().elect(pre_vote).await?;
                    // Answered once the core has run the election command.
                    raft.with_raft_state(|_| ()).await?;
                }
                Ok(())
            };
            // A member still copying its leader's log does not lead from it (#5040).
            let replayed = super::replayed_vote::ReplayedVote::of(&raft);
            if let Err(e) = replayed.elect_unless_replaying(&raft, elect).await {
                tracing::warn!("could not trigger a raft election: {e}");
            }
        });
        true
    }
}
