//! A restarted leader takes its partition back without waiting for an election
//! timer, unless another member leads by now (#5282).
//!
//! openraft 0.9 let a restarted leader go on leading in its old term. 0.10 makes
//! it stand for election. It can do so as it starts, but then it raises its term
//! without asking, and deposes a successor (#4156), so that is switched off.
//! What is left is the election timer: every restart of a leader cost its
//! partition up to two more election timeouts, and next to members on openraft
//! 0.9 the leadership could go to one of them for good.
//!
//! So the member asks first. A pre-vote changes nothing at the voter and is
//! answered with the voter's own vote, even when it is refused. A voter that
//! still holds this member's vote has elected nobody since, and openraft 0.10
//! lets the leader it follows campaign within the lease. A successor needs a
//! majority of newer votes, so a majority of old ones proves there is none.
//!
//! A member on openraft 0.9 cannot be asked, and refuses every vote until the
//! old leader's lease ends. That is at the latest one lease after this start,
//! and an election timeout before any of them campaigns. So this member
//! campaigns then.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use openraft::raft::VoteRequest;

use super::election::ElectionTrigger;
use crate::oraft::{LogId, Raft, Vote};
use crate::raft::NodeId;
use crate::raft_net::{RaftRpcRequest, RaftRpcResponse, VoterProbe};

/// Rounds of questions per heartbeat interval.
const ROUNDS_PER_HEARTBEAT: u32 = 4;

/// What a voter's answer to a pre-vote says about the old leadership.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Answer {
    /// It would vote for this member.
    Supports,
    /// It voted for another member since.
    MovedOn,
    /// It holds entries this member lacks, or gave no usable answer.
    Unknown,
}

/// `mine`: the vote this member led with. `last`: the end of its log.
fn judge(
    granted: bool,
    vote: Vote,
    voter_last: Option<LogId>,
    mine: Vote,
    last: Option<LogId>,
) -> Answer {
    if granted {
        Answer::Supports
    } else if vote > mine {
        Answer::MovedOn
    } else if vote == mine && voter_last <= last {
        Answer::Supports
    } else {
        Answer::Unknown
    }
}

/// Whether `supporters` hold a majority of every voter set (two while the
/// membership is changing).
fn is_quorum(voter_sets: &[BTreeSet<NodeId>], supporters: &BTreeSet<NodeId>) -> bool {
    !voter_sets.is_empty()
        && voter_sets
            .iter()
            .all(|set| set.intersection(supporters).count() > set.len() / 2)
}

/// Starts it for a member whose stored vote says that it led.
pub(super) fn spawn(raft: &Raft, stored: Option<Vote>, probe: VoterProbe) {
    let config = raft.config();
    let Some(mine) = stored.filter(|v| v.committed && v.leader_id.node_id == *raft.node_id())
    else {
        return;
    };
    // Not `config.enable_elect`: a member with old copy evidence starts with that
    // off, and has its elections on again by now if its membership is current.
    if !raft.runtime_config().is_elect_enabled() {
        return;
    }
    let lease = Duration::from_millis(config.election_timeout_max);
    let patience = Duration::from_millis(config.heartbeat_interval.max(1));
    tokio::spawn(resume(raft.clone(), mine, Arc::new(probe), lease, patience));
}

async fn resume(
    raft: Raft,
    mine: Vote,
    probe: Arc<VoterProbe>,
    lease: Duration,
    patience: Duration,
) {
    let me = mine.leader_id.node_id;
    let elections = ElectionTrigger::new(raft.clone());
    let lease_ends = tokio::time::Instant::now() + lease;
    loop {
        let Ok((vote, last, voter_sets)) = raft
            .with_raft_state(|s| {
                let membership = s.membership_state.effective().membership().clone();
                (
                    *s.vote_ref(),
                    s.log_ids.last().copied(),
                    membership.get_joint_config().clone(),
                )
            })
            .await
        else {
            return; // The member stopped.
        };
        let voters: BTreeSet<NodeId> = voter_sets.iter().flatten().copied().collect();
        // It leads, follows another member, or elects itself (a sole voter).
        if vote.committed
            || vote.leader_id.node_id != me
            || !voters.contains(&me)
            || voters.len() == 1
        {
            return;
        }
        if tokio::time::Instant::now() > lease_ends {
            elections.trigger_pre_vote();
            return;
        }
        match ask(&probe, mine, last, &voter_sets, &voters, patience).await {
            // The answers can be older than a leader that this member follows by
            // now. Then the next round sees its vote.
            Answer::Supports => match elections.campaign_if_vote_is(vote).await {
                Ok(true) => {
                    tracing::info!(
                        partition = probe.partition(),
                        "no other member led since this one stopped: campaigned at once"
                    );
                    return;
                }
                Ok(false) => {}
                Err(e) => {
                    tracing::warn!("could not resume the leadership: {e}");
                    return;
                }
            },
            Answer::MovedOn => return,
            Answer::Unknown => {}
        }
        tokio::time::sleep(patience / ROUNDS_PER_HEARTBEAT).await;
    }
}

/// Asks every other voter at once, and answers as soon as that decides.
async fn ask(
    probe: &Arc<VoterProbe>,
    mine: Vote,
    last: Option<LogId>,
    voter_sets: &[BTreeSet<NodeId>],
    voters: &BTreeSet<NodeId>,
    patience: Duration,
) -> Answer {
    let me = mine.leader_id.node_id;
    let request = VoteRequest::new(Vote::new(mine.leader_id.term + 1, me), last);
    let mut asked = tokio::task::JoinSet::new();
    for &voter in voters.iter().filter(|&&v| v != me) {
        let (probe, request) = (Arc::clone(probe), request.clone());
        asked.spawn(async move {
            let reply = probe.ask(voter, RaftRpcRequest::PreVote(request));
            let answer = match tokio::time::timeout(patience, reply).await {
                Ok(Some(RaftRpcResponse::PreVote(r))) => {
                    judge(r.vote_granted, r.vote, r.last_log_id, mine, last)
                }
                _ => Answer::Unknown,
            };
            (voter, answer)
        });
    }
    let mut supporters = BTreeSet::from([me]);
    while let Some(answered) = asked.join_next().await {
        match answered {
            Ok((voter, Answer::Supports)) => {
                supporters.insert(voter);
                if is_quorum(voter_sets, &supporters) {
                    return Answer::Supports;
                }
            }
            Ok((_, Answer::MovedOn)) => return Answer::MovedOn,
            Ok((_, Answer::Unknown)) | Err(_) => {}
        }
    }
    Answer::Unknown
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(term: u64, node: NodeId, index: u64) -> Option<LogId> {
        Some(LogId::new(crate::oraft::leader_id(term, node), index))
    }

    #[test]
    fn a_refusal_supports_only_with_the_old_vote_and_no_newer_entry() {
        let mine = Vote::new_committed(3, 1);
        let last = at(3, 1, 9);
        let refused = |vote, voter_last| judge(false, vote, voter_last, mine, last);
        assert_eq!(refused(mine, at(3, 1, 9)), Answer::Supports);
        assert_eq!(refused(mine, at(3, 1, 10)), Answer::Unknown);
        // A candidate or a leader since.
        assert_eq!(refused(Vote::new(4, 0), last), Answer::MovedOn);
        assert_eq!(refused(Vote::new_committed(4, 0), last), Answer::MovedOn);
        // It never heard of the old leadership.
        assert_eq!(refused(Vote::new_committed(2, 0), last), Answer::Unknown);
        let granted = judge(true, Vote::new(2, 0), None, mine, last);
        assert_eq!(granted, Answer::Supports);
    }

    #[test]
    fn a_quorum_needs_a_majority_of_every_voter_set() {
        let set = |ids: &[NodeId]| ids.iter().copied().collect::<BTreeSet<_>>();
        assert!(!is_quorum(&[], &set(&[0])));
        assert!(!is_quorum(&[set(&[0, 1, 2])], &set(&[0])));
        assert!(!is_quorum(&[set(&[0, 1, 2])], &set(&[0, 7])));
        assert!(is_quorum(&[set(&[0, 1, 2])], &set(&[0, 2])));
        assert!(!is_quorum(&[set(&[0, 1])], &set(&[0])));
        let joint = [set(&[0, 1, 2]), set(&[0, 3, 4])];
        assert!(!is_quorum(&joint, &set(&[0, 1])));
        assert!(is_quorum(&joint, &set(&[0, 1, 3])));
    }
}
