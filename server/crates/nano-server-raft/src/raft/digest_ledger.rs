//! The chain-digest ledger replicas use to detect divergence.

use super::*;

/// How many recent `(log index -> chain digest)` pairs a replica keeps to
/// answer the leader's digest claims (#1664). A claim names the leader's last
/// applied index at propose time, which a follower applying in order has
/// applied just before — so a small window suffices; a claim older than the
/// window is simply not compared (never a false positive).
pub(super) const DIGEST_WINDOW: usize = 4096;

/// The leader's chain digest carried additively in a replicated entry (ADR
/// 0066 slice 5, #1664): its chain after applying log index `index`, which
/// always precedes the entry carrying it, so the digest never delays the entry
/// it covers. Followers compare it with their own chain at `index`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DigestClaim {
    pub index: u64,
    pub chain: ChainDigest,
}

/// A detected replica divergence (#1664): the follower's chain at `index`
/// disagreed with the leader's claim, so it fail-stopped its apply.
/// Serializable: persisted as the crash-durable divergence marker (#1691).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Divergence {
    /// The log index whose chains disagreed.
    pub index: u64,
    /// The entry carrying the leader's claim (where the follower stopped).
    pub detected_at: u64,
    pub leader: ChainDigest,
    pub local: ChainDigest,
}

impl std::fmt::Display for Divergence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "replica divergence at raft index {} (detected applying {}): leader chain {}, \
             local chain {}",
            self.index, self.detected_at, self.leader, self.local
        )
    }
}

#[derive(Default)]
pub(super) struct DigestLedgerInner {
    /// Recent `(index -> chain)` pairs, oldest evicted past [`DIGEST_WINDOW`].
    pub(super) recent: BTreeMap<u64, ChainDigest>,
    /// Sticky once set: this member fail-stopped on a divergence.
    pub(super) diverged: Option<Divergence>,
    /// The voter/learner id set the state machine last applied, kept so the
    /// batcher can re-arm the digest cutover (#1692) when membership changes
    /// while it is idle — a member that joined (and possibly upgraded) since
    /// the last cutover never re-based, so its chain is incomparable until
    /// the next one (#1715 review).
    pub(super) membership: Option<BTreeSet<NodeId>>,
}

/// One replica's recent chain digests (#1664), shared by its state machine
/// (which records every applied entry and compares claims) and its batcher
/// (which stamps the leader's latest digest into every proposed entry).
#[derive(Clone, Default)]
pub struct DigestLedger(Arc<Mutex<DigestLedgerInner>>);

impl DigestLedger {
    pub(super) fn lock(&self) -> std::sync::MutexGuard<'_, DigestLedgerInner> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Records this replica's chain after applying `index`.
    pub(super) fn record(&self, index: u64, chain: ChainDigest) {
        let mut g = self.lock();
        g.recent.insert(index, chain);
        while g.recent.len() > DIGEST_WINDOW {
            g.recent.pop_first();
        }
    }

    /// Records a Blank entry, which journals nothing and so leaves the chain
    /// unchanged — only when the chain at the previous index is known.
    pub(super) fn record_unchanged(&self, index: u64) {
        let prev = self
            .lock()
            .recent
            .last_key_value()
            .filter(|(i, _)| **i + 1 == index)
            .map(|(_, c)| *c);
        if let Some(chain) = prev {
            self.record(index, chain);
        }
    }

    /// Forgets every recorded digest (a snapshot install replaced the state
    /// the chain described).
    pub(super) fn reset(&self) {
        self.lock().recent.clear();
    }

    /// The latest recorded chain, as the claim the leader stamps into the next
    /// proposed entry.
    pub fn latest_claim(&self) -> Option<DigestClaim> {
        self.lock()
            .recent
            .last_key_value()
            .map(|(index, chain)| DigestClaim {
                index: *index,
                chain: *chain,
            })
    }

    /// Compares a leader claim with this replica's chain at the same index.
    /// `Some(local)` only for a REAL divergence: the index is recorded here,
    /// the two chains are comparable (same version and base) and they differ.
    pub(super) fn check(&self, claim: &DigestClaim) -> Option<ChainDigest> {
        self.lock()
            .recent
            .get(&claim.index)
            .filter(|local| local.comparable(&claim.chain) && local.hash != claim.chain.hash)
            .copied()
    }

    pub(super) fn set_diverged(&self, d: Divergence) {
        self.lock().diverged.get_or_insert(d);
    }

    /// The divergence this member fail-stopped on, if any (sticky).
    pub fn divergence(&self) -> Option<Divergence> {
        self.lock().diverged.clone()
    }

    /// Records the voter/learner id set an applied entry carried (#1715
    /// review): the batcher compares it against its last-cutover signature so
    /// a membership change that lands while no proposal flows (an idle join,
    /// or one replicated by another leader) re-arms the digest cutover.
    pub(super) fn note_membership(&self, membership: &Membership<NodeId, BasicNode>) {
        self.lock().membership = Some(membership.nodes().map(|(id, _)| *id).collect());
    }

    /// The last applied voter/learner id set, when any entry carried one.
    pub(super) fn membership_signature(&self) -> Option<BTreeSet<NodeId>> {
        self.lock().membership.clone()
    }
}
