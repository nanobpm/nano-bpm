//! Who may lead a leader-durable partition after a restart (#4684).
//!
//! In leader-durable mode the leader is the sole voter, so an election never
//! compares logs: a node that forms or resumes the group simply leads. Before
//! it does, it asks its peers how much of the partition they hold and decides
//! here. A node never leads from an empty or older history while a peer holds
//! more, and never leads from nothing while a peer that may hold something has
//! not answered. A copy that never caught up with its leader counts as nothing
//! there (#4878).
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
    /// Holds this much, without leading, and led it or caught up with its
    /// leader once.
    Holds(History),
    /// Holds this much of a first copy it never completed, or does not say.
    HoldsPart(History),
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
    /// This node holds nothing, or only part of a first copy, and the peer at
    /// this index did not answer, so acknowledged work may exist only there.
    Refuse(usize),
}

/// Whether nobody vouches that `local` is a whole copy: it is empty, or part of
/// a first copy ([`decide`]), and no peer holds a whole one of its lineage. A
/// lineage that begins from it may lack acknowledged work, whether a silent peer
/// was given up or an empty node answers in its place (#5100): a disk that
/// comes back later can hold more.
pub fn may_lack_work(local: History, caught_up: bool, peers: &[PeerLineage]) -> bool {
    if local.entries == 0 {
        return true;
    }
    let mut whole = caught_up;
    let mut i = 0;
    while i < peers.len() {
        if let Some(PeerLineage::Holds(history)) = peers.get(i) {
            whole = whole || history.epoch == local.epoch;
        }
        i = i.saturating_add(1);
    }
    !whole
}

/// Decides whether a node holding `local` may lead, given its `peers`. Equal
/// histories are a tie the first in line wins: `peers_first` is how many
/// leading entries of `peers` outrank this node.
///
/// `caught_up`: this node led the lineage, or once held everything its leader
/// had committed when this node joined it (#4878). Without that it may lead past
/// a silent peer only if a visible peer of the same lineage did catch up: that
/// one could lead, and this node, which holds more of the same log, loses less.
pub fn decide(
    local: History,
    caught_up: bool,
    peers: &[PeerLineage],
    peers_first: usize,
) -> LineageVerdict {
    let mut pending = false;
    let mut unknown: Option<usize> = None;
    let mut best: Option<(usize, History)> = None;
    let mut i = 0;
    while i < peers.len() {
        match peers.get(i).copied() {
            Some(PeerLineage::Leads(_)) => return LineageVerdict::Yield(i),
            Some(PeerLineage::Pending) => pending = true,
            Some(PeerLineage::Unknown) if unknown.is_none() => unknown = Some(i),
            Some(PeerLineage::Holds(history) | PeerLineage::HoldsPart(history)) => {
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
        Some(peer) if may_lack_work(local, caught_up, peers) => LineageVerdict::Refuse(peer),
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
    fn an_older_or_empty_owner_yields_to_the_longer_replica() {
        // Sequence B: the empty owner had written six entries of its own.
        assert_eq!(
            decide(h(0, 1, 0), true, &[PeerLineage::Holds(h(0, 1, 111))], 0),
            LineageVerdict::Yield(0)
        );
        // Sequence A: a promoted lineage outranks a longer old one.
        assert_eq!(
            decide(h(0, 9, 900), true, &[PeerLineage::Holds(h(1, 1, 3))], 0),
            LineageVerdict::Yield(0)
        );
    }

    #[test]
    fn an_empty_node_refuses_while_a_peer_is_silent() {
        // Sequence C: the survivor has not started yet.
        assert_eq!(
            decide(
                History::default(),
                true,
                &[PeerLineage::Empty, PeerLineage::Unknown],
                0
            ),
            LineageVerdict::Refuse(1)
        );
        // With data of its own, a dead peer does not stop the partition.
        assert_eq!(
            decide(
                h(0, 1, 5),
                true,
                &[PeerLineage::Empty, PeerLineage::Unknown],
                0
            ),
            LineageVerdict::Lead
        );
    }

    #[test]
    fn an_empty_cluster_leads_and_a_starting_peer_is_waited_for() {
        assert_eq!(
            decide(
                History::default(),
                true,
                &[PeerLineage::Empty, PeerLineage::Empty],
                0
            ),
            LineageVerdict::Lead
        );
        assert_eq!(
            decide(h(0, 1, 5), true, &[PeerLineage::Pending], 0),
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
                    let verdict = decide(a, true, &[silent, as_peer(b)], 0);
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
                            decide(all[me], true, &peers, me) == LineageVerdict::Lead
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

    /// #5100: that everybody answered does not make a part whole.
    #[test]
    fn a_part_nobody_vouches_for_may_lack_work_even_if_all_answer() {
        let part = h(1, 1, 50);
        let empty = PeerLineage::Empty;
        assert_eq!(
            decide(part, false, &[empty, empty], 0),
            LineageVerdict::Lead
        );
        assert!(may_lack_work(part, false, &[empty, empty]));
        assert!(may_lack_work(History::default(), true, &[empty, empty]));
        assert!(!may_lack_work(part, true, &[empty, PeerLineage::Unknown]));
        let whole = |epoch| PeerLineage::Holds(h(epoch, 1, 9));
        assert!(!may_lack_work(part, false, &[empty, whole(1)]));
        assert!(may_lack_work(part, false, &[empty, whole(0)]));
        let other_part = PeerLineage::HoldsPart(h(1, 1, 9));
        assert!(may_lack_work(part, false, &[empty, other_part]));
    }

    #[test]
    fn a_partial_copy_counts_as_empty_beside_a_silent_peer() {
        let part = h(1, 1, 50);
        let silent = PeerLineage::Unknown;
        assert_eq!(
            decide(part, false, &[PeerLineage::Empty, silent], 0),
            LineageVerdict::Refuse(1)
        );
        assert_eq!(
            decide(part, true, &[PeerLineage::Empty, silent], 0),
            LineageVerdict::Lead
        );
        // Everybody answered: nobody has more to come back with.
        assert_eq!(
            decide(part, false, &[PeerLineage::Empty, PeerLineage::Empty], 0),
            LineageVerdict::Lead
        );
        // Two partial copies wait together.
        assert_eq!(
            decide(
                part,
                false,
                &[silent, PeerLineage::HoldsPart(h(1, 1, 9))],
                0
            ),
            LineageVerdict::Refuse(0)
        );
        // A complete copy of an older lineage vouches for nothing.
        assert_eq!(
            decide(part, false, &[silent, PeerLineage::Holds(h(0, 1, 99))], 0),
            LineageVerdict::Refuse(0)
        );
    }

    /// Exhaustive: beside a silent peer, two visible replicas never lead from a
    /// partial copy that no complete one vouches for, and exactly one of them
    /// leads whenever the newest lineage they hold has a complete copy.
    #[test]
    fn a_caught_up_replica_keeps_the_partition_available() {
        let mut replicas = Vec::new();
        for epoch in 0..2 {
            for entries in 0..4 {
                for caught_up in [false, true] {
                    replicas.push((h(epoch, 1, entries), caught_up));
                }
            }
        }
        let as_peer = |(held, caught_up): (History, bool)| match (held.entries, caught_up) {
            (0, _) => PeerLineage::Empty,
            (_, true) => PeerLineage::Holds(held),
            (_, false) => PeerLineage::HoldsPart(held),
        };
        for &a in &replicas {
            for &b in &replicas {
                let leads = |me: (History, bool), peer, rank| {
                    let peers = [as_peer(peer), PeerLineage::Unknown];
                    decide(me.0, me.1, &peers, rank) == LineageVerdict::Lead
                };
                let leaders = usize::from(leads(a, b, 0)) + usize::from(leads(b, a, 1));
                let newest = [a, b]
                    .iter()
                    .filter(|r| r.0.entries > 0)
                    .map(|r| r.0.epoch)
                    .max();
                let complete = [a, b]
                    .iter()
                    .any(|r| r.0.entries > 0 && r.1 && Some(r.0.epoch) == newest);
                assert_eq!(leaders, usize::from(complete), "{a:?} {b:?}");
            }
        }
    }
}
