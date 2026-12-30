//! Who may lead a leader-durable partition after a restart (#4684).
//!
//! In leader-durable mode the leader is the sole voter, so an election never
//! compares logs: a node that forms or resumes the group simply leads. Before
//! it does, it asks its peers how much of the partition they hold and decides
//! here. A node never leads from an empty or older history while a peer holds
//! more, and never leads from nothing while a peer that may hold something has
//! not answered.
//!
//! Pure: the collector is in `self_promotion_server.rs`.

/// How far one replica's history of a partition reaches. Ordered by the
/// promotion epoch of its lineage first (raft indexes restart in every
/// promoted lineage), then by the last log id.
#[derive(
    Clone,
    Copy,
    Debug,
    Default,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    serde::Serialize,
    serde::Deserialize,
)]
pub struct History {
    pub epoch: u64,
    pub term: u64,
    /// Entries held: last index + 1, so 0 is an empty replica.
    pub entries: u64,
}

/// Whether a node that follows a lineage at `followed` must keep its own copy
/// `local` for the operator: it is newer, or the lineage does not descend from
/// it. `origin` is the epoch at which that lineage last began from nothing (0:
/// it never did), so nothing older is in it.
pub fn must_keep(local: History, followed: u64, origin: u64) -> bool {
    local.entries > 0 && (local.epoch > followed || local.epoch < origin)
}

/// What one configured peer says about the partition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PeerLineage {
    /// No answer, or an answer this node cannot interpret.
    Unknown,
    /// Reachable, but it has not read its own disk yet, does not know how much
    /// it received, or leads a promotion that is not durable yet.
    Pending,
    /// Reachable and holds nothing.
    Empty,
    /// Holds this much, without leading.
    Holds(History),
    /// Leads the partition now.
    Leads(History),
}

/// The gate's decision.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LineageVerdict {
    /// This node may lead.
    Lead,
    /// Ask again: a reachable peer is still starting.
    Wait,
    /// The peer at this index of the input leads or holds more.
    Yield(usize),
    /// This node holds nothing and the peer at this index did not answer, so
    /// acknowledged work may exist only there.
    Refuse(usize),
}

/// Decides whether a node holding `local` may lead, given its `peers`. Equal
/// histories are a tie the first in line wins: `peers_first` is how many
/// leading entries of `peers` outrank this node.
pub fn decide(local: History, peers: &[PeerLineage], peers_first: usize) -> LineageVerdict {
    let mut pending = false;
    let mut unknown: Option<usize> = None;
    let mut best: Option<(usize, History)> = None;
    let mut i = 0;
    while i < peers.len() {
        match peers.get(i).copied() {
            Some(PeerLineage::Leads(_)) => return LineageVerdict::Yield(i),
            Some(PeerLineage::Pending) => pending = true,
            Some(PeerLineage::Unknown) if unknown.is_none() => unknown = Some(i),
            Some(PeerLineage::Holds(history)) => {
                let better = match best {
                    Some((_, held)) => history > held,
                    None => true,
                };
                if better {
                    best = Some((i, history));
                }
            }
            Some(PeerLineage::Unknown | PeerLineage::Empty) | None => {}
        }
        i = i.saturating_add(1);
    }
    if pending {
        return LineageVerdict::Wait;
    }
    if let Some((peer, history)) = best
        && history.entries > 0
        // A term without entries is a vote, not a history.
        && (local.entries == 0
            || history > local
            || (history == local && peer < peers_first))
    {
        return LineageVerdict::Yield(peer);
    }
    match unknown {
        Some(peer) if local.entries == 0 => LineageVerdict::Refuse(peer),
        _ => LineageVerdict::Lead,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn h(epoch: u64, term: u64, entries: u64) -> History {
        History {
            epoch,
            term,
            entries,
        }
    }

    #[test]
    fn a_copy_is_kept_unless_the_followed_lineage_descends_from_it() {
        // An ordinary failover carried the copy over.
        assert!(!must_keep(h(0, 1, 9), 1, 0));
        assert!(!must_keep(h(1, 1, 9), 2, 1));
        // The lineage began from nothing, now or before a later failover.
        assert!(must_keep(h(0, 1, 9), 1, 1));
        assert!(must_keep(h(0, 1, 9), 3, 1));
        // A newer copy, and nothing to keep.
        assert!(must_keep(h(2, 1, 9), 1, 0));
        assert!(!must_keep(h(0, 1, 0), 1, 1));
    }

    #[test]
    fn an_older_or_empty_owner_yields_to_the_longer_replica() {
        // Sequence B: the empty owner had written six entries of its own.
        assert_eq!(
            decide(h(0, 1, 0), &[PeerLineage::Holds(h(0, 1, 111))], 0),
            LineageVerdict::Yield(0)
        );
        // Sequence A: a promoted lineage outranks a longer old one.
        assert_eq!(
            decide(h(0, 9, 900), &[PeerLineage::Holds(h(1, 1, 3))], 0),
            LineageVerdict::Yield(0)
        );
    }

    #[test]
    fn an_empty_node_refuses_while_a_peer_is_silent() {
        // Sequence C: the survivor has not started yet.
        assert_eq!(
            decide(
                History::default(),
                &[PeerLineage::Empty, PeerLineage::Unknown],
                0
            ),
            LineageVerdict::Refuse(1)
        );
        // With data of its own, a dead peer does not stop the partition.
        assert_eq!(
            decide(h(0, 1, 5), &[PeerLineage::Empty, PeerLineage::Unknown], 0),
            LineageVerdict::Lead
        );
    }

    #[test]
    fn an_empty_cluster_leads_and_a_starting_peer_is_waited_for() {
        assert_eq!(
            decide(
                History::default(),
                &[PeerLineage::Empty, PeerLineage::Empty],
                0
            ),
            LineageVerdict::Lead
        );
        assert_eq!(
            decide(h(0, 1, 5), &[PeerLineage::Pending], 0),
            LineageVerdict::Wait
        );
    }

    /// Exhaustive up to three replicas: nobody leads from less than a visible
    /// peer holds, nobody leads from nothing past a silent peer, and among
    /// replicas that all see each other exactly one leads.
    #[test]
    fn the_gate_never_loses_visible_history_and_elects_exactly_one() {
        let mut histories = Vec::new();
        for epoch in 0..2 {
            for term in 0..2 {
                for entries in 0..3 {
                    histories.push(h(epoch, term, entries));
                }
            }
        }
        let as_peer = |x: History| {
            if x.entries == 0 {
                PeerLineage::Empty
            } else {
                PeerLineage::Holds(x)
            }
        };
        for &a in &histories {
            for silent in [PeerLineage::Unknown, PeerLineage::Pending] {
                for &b in &histories {
                    let verdict = decide(a, &[silent, as_peer(b)], 0);
                    if verdict == LineageVerdict::Lead {
                        assert!(a.entries > 0 && (b.entries == 0 || a >= b), "{a:?} {b:?}");
                    }
                }
            }
            for &b in &histories {
                for &c in &histories {
                    let all = [a, b, c];
                    let leaders = (0..3)
                        .filter(|&me| {
                            let peers: Vec<_> = (0..3)
                                .filter(|&p| p != me)
                                .map(|p| as_peer(all[p]))
                                .collect();
                            decide(all[me], &peers, me) == LineageVerdict::Lead
                        })
                        .count();
                    if all.iter().any(|x| x.entries > 0) {
                        assert_eq!(leaders, 1, "{all:?}");
                    } else {
                        assert_eq!(leaders, 3, "an empty cluster is not gated: {all:?}");
                    }
                }
            }
        }
    }
}
