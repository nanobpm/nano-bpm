//! ReFlex/Verus spike (#3260): a refinement proof of the in-memory index of
//! `server/crates/nano-server-raft/src/raft_logstore.rs` (`Inner::log`,
//! `Inner::last_purged`, `Inner::vote`) against an abstract append-only log.
//!
//! This is a *port* of the index bookkeeping, not the production file: the
//! production store mixes the index with segment I/O, fsync, metrics and a
//! `BTreeMap<u64, Stored>`, none of which Verus can check in place (see
//! README "Where it got stuck"). The port keeps the production decisions of
//! `append_entries`, `truncate`, `purge`, `get_log_state`, `save_vote` and
//! `read_vote` over a dense `Vec` keyed by position, which equals the
//! `BTreeMap` exactly under the invariant `wf` proves (contiguous indices).
//!
//! Abstract spec (`AbsLog`): `purged` (the last purged log id) and `terms`,
//! a sequence whose i-th element is the term of log index `base + i`, where
//! `base = purged.index + 1` (or the first index when nothing is purged).
//! Operations: append-at-end, truncate-after-conflict (drop a suffix),
//! purge-below-snapshot (drop a prefix, raise `purged`).
//!
//! No `assume`, no `admit`, no `external_body`.
use vstd::prelude::*;

verus! {

#[derive(Clone, Copy)]
pub struct LogId {
    pub term: u64,
    pub index: u64,
}

#[derive(Clone, Copy)]
pub struct Vote {
    pub term: u64,
    pub node: u64,
    pub committed: bool,
}

/// The abstract log the store refines.
pub ghost struct AbsLog {
    pub base: nat,
    pub purged: Option<(nat, nat)>,
    pub terms: Seq<nat>,
}

/// openraft 0.9.24's vote order with `leader_id_adv` (the configured
/// default): lexicographic on `(term, node_id, committed)`, false < true
/// (`vote/leader_id/leader_id_adv.rs` derives `Ord` on `(term, node_id)`,
/// `vote/vote.rs` then compares `committed`).
pub open spec fn vote_le(a: Vote, b: Vote) -> bool {
    a.term < b.term
        || (a.term == b.term && a.node < b.node)
        || (a.term == b.term && a.node == b.node && (!a.committed || b.committed))
}

pub open spec fn clamp(x: int, len: int) -> int {
    if x <= len { x } else { len }
}

pub struct Store {
    /// `Inner::log`, dense: `log[i].index == base + i`.
    pub log: Vec<LogId>,
    /// The index of `log[0]` (or of the next append when `log` is empty).
    pub base: u64,
    pub last_purged: Option<LogId>,
    pub vote: Option<Vote>,
}

impl Store {
    pub open spec fn wf(&self) -> bool {
        &&& self.base + self.log.len() < u64::MAX
        &&& forall|i: int| 0 <= i < self.log.len() ==> #[trigger] self.log[i].index == self.base + i
        &&& match self.last_purged {
            Some(p) => p.index + 1 == self.base,
            None => true,
        }
    }

    /// The abstraction function.
    pub open spec fn view(&self) -> AbsLog {
        AbsLog {
            base: self.base as nat,
            purged: match self.last_purged {
                Some(p) => Some((p.index as nat, p.term as nat)),
                None => None,
            },
            terms: Seq::new(self.log.len() as nat, |i: int| self.log[i].term as nat),
        }
    }

    pub fn new(first_index: u64) -> (s: Self)
        requires first_index < u64::MAX,
        ensures s.wf(), s.base == first_index, s.view().terms.len() == 0,
            s.view().purged.is_none(), s.vote.is_none(),
    {
        Store { log: Vec::new(), base: first_index, last_purged: None, vote: None }
    }

    /// `append_entries`: openraft hands entries contiguously after the last
    /// log id (`RaftLogStorage::append` contract).
    pub fn append(&mut self, e: LogId)
        requires
            old(self).wf(),
            e.index == old(self).base + old(self).log.len(),
            old(self).base + old(self).log.len() + 1 < u64::MAX,
        ensures
            final(self).wf(),
            final(self).view().base == old(self).view().base,
            final(self).view().purged == old(self).view().purged,
            final(self).view().terms == old(self).view().terms.push(e.term as nat),
            final(self).base == old(self).base,
            final(self).log.len() == old(self).log.len() + 1,
            final(self).vote == old(self).vote,
    {
        self.log.push(e);
        assert(self.view().terms =~= old(self).view().terms.push(e.term as nat));
    }

    /// `truncate(log_id)`: remove everything from `log_id.index` onward.
    /// openraft never truncates below the purge point.
    pub fn truncate(&mut self, at: u64)
        requires old(self).wf(), old(self).base <= at,
        ensures
            final(self).wf(),
            final(self).view().base == old(self).view().base,
            final(self).view().purged == old(self).view().purged,
            final(self).view().terms == old(self).view().terms.take(
                clamp(at - old(self).base, old(self).log.len() as int)),
            final(self).base == old(self).base,
            final(self).log.len() == clamp(at - old(self).base, old(self).log.len() as int),
            final(self).vote == old(self).vote,
    {
        let keep = at - self.base;
        if keep < self.log.len() as u64 {
            self.log.truncate(keep as usize);
        }
        assert(self.view().terms =~= old(self).view().terms.take(
            clamp(at - old(self).base, old(self).log.len() as int)));
    }

    /// `purge(log_id)`: drop everything up to and including `log_id.index`
    /// and record it as `last_purged`. openraft purges monotonically and may
    /// purge past the last entry (after installing a snapshot).
    pub fn purge(&mut self, p: LogId)
        requires
            old(self).wf(),
            p.index + 1 >= old(self).base,
            p.index + 1 < u64::MAX,
        ensures
            final(self).wf(),
            final(self).view().base == p.index + 1,
            final(self).view().purged == Some((p.index as nat, p.term as nat)),
            final(self).view().terms == old(self).view().terms.skip(
                clamp(p.index + 1 - old(self).base, old(self).log.len() as int)),
            final(self).base == p.index + 1,
            final(self).last_purged == Some(p),
            final(self).log.len() == old(self).log.len()
                - clamp(p.index + 1 - old(self).base, old(self).log.len() as int),
            final(self).vote == old(self).vote,
    {
        let drop = p.index + 1 - self.base;
        let n = self.log.len();
        let start: usize = if drop < n as u64 { drop as usize } else { n };
        let mut kept: Vec<LogId> = Vec::new();
        let mut i: usize = start;
        while i < n
            invariant
                start <= i <= n,
                n == self.log.len(),
                self.log == old(self).log,
                self.base == old(self).base,
                start as int == clamp(p.index + 1 - self.base, n as int),
                kept.len() == i - start,
                forall|j: int| 0 <= j < kept.len() ==> #[trigger] kept[j] == self.log[start + j],
            decreases n - i,
        {
            kept.push(self.log[i]);
            i = i + 1;
        }
        proof {
            assert forall|j: int| 0 <= j < kept.len() implies
                #[trigger] kept[j].index == p.index + 1 + j by {
                assert(kept[j] == old(self).log[start + j]);
            }
        }
        self.log = kept;
        self.base = p.index + 1;
        self.last_purged = Some(p);
        assert(self.view().terms =~= old(self).view().terms.skip(start as int));
    }

    /// `get_log_state`: the last log id is the newest entry, else the purge
    /// marker.
    pub fn last_log_id(&self) -> (r: Option<LogId>)
        requires self.wf(),
        ensures
            self.log.len() > 0 ==> r == Some(self.log[self.log.len() - 1])
                && r.unwrap().index == self.base + self.log.len() - 1,
            self.log.len() == 0 ==> r == self.last_purged,
    {
        if self.log.len() > 0 { Some(self.log[self.log.len() - 1]) } else { self.last_purged }
    }

    /// `try_get_log_entries` for one index: present iff in `[base, base+len)`.
    pub fn get(&self, index: u64) -> (r: Option<LogId>)
        requires self.wf(),
        ensures
            match r {
                Some(e) => e.index == index && self.base <= index < self.base + self.log.len()
                    && e.term as nat == self.view().terms[index - self.base],
                None => !(self.base <= index < self.base + self.log.len()),
            },
    {
        if index >= self.base && index - self.base < self.log.len() as u64 {
            Some(self.log[(index - self.base) as usize])
        } else {
            None
        }
    }

    /// `save_vote`. The production store writes the vote unconditionally and
    /// relies on openraft to only save a vote >= the current one; under that
    /// contract the store keeps the vote monotonic and touches nothing else.
    pub fn save_vote(&mut self, v: Vote)
        requires
            old(self).wf(),
            match old(self).vote { Some(cur) => vote_le(cur, v), None => true },
        ensures
            final(self).wf(),
            final(self).vote == Some(v),
            match old(self).vote { Some(cur) => vote_le(cur, final(self).vote.unwrap()), None => true },
            final(self).view() == old(self).view(),
    {
        self.vote = Some(v);
    }

    pub fn read_vote(&self) -> (r: Option<Vote>)
        ensures r == self.vote,
    {
        self.vote
    }
}

/// A conflict truncation, re-append and two purges (one past the end, as
/// after a snapshot install) compose and refine the abstract log.
pub fn scenario() {
    let mut s = Store::new(0);
    s.append(LogId { term: 1, index: 0 });
    s.append(LogId { term: 1, index: 1 });
    s.append(LogId { term: 1, index: 2 });
    s.truncate(1);
    s.append(LogId { term: 2, index: 1 });
    assert(s.view().terms =~= seq![1nat, 2nat]);
    s.purge(LogId { term: 1, index: 0 });
    assert(s.view().terms =~= seq![2nat]);
    assert(s.view().terms[0] == s.log[0].term as nat);
    let last = s.last_log_id();
    assert(last.unwrap().index == 1 && last.unwrap().term == 2);
    s.purge(LogId { term: 3, index: 5 });
    let last = s.last_log_id();
    assert(last.unwrap().index == 5);
}

} // verus!

fn main() {}
