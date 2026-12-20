//! Leader-side dedupe of forwarded instance-less evaluations (#3692).
//!
//! A gateway that leads no partition forwards a decision or conditional
//! evaluation to a partition leader (#3680). The evaluation is not
//! idempotent, so when the link drops or times out after the send, the
//! gateway cannot tell whether the leader applied it. The gateway tags every
//! forwarded evaluation with a fresh forward id. The leader records the
//! outcome under that id for [`FORWARD_DEDUPE_TTL`], so:
//!
//! - a duplicate frame with the same id never applies the evaluation twice;
//!   it waits for, and answers with, the first one's outcome;
//! - a gateway's *recovery* frame (`recover_only`) after a post-send
//!   transport failure gets the committed outcome back. A recovery for an id
//!   the leader never saw (the original never arrived, the entry expired, or
//!   the leader restarted) is never applied: it is answered as an unknown
//!   outcome, so a recovery can never duplicate an evaluation.
//!
//! The record is in memory on the leader node. It does not survive a leader
//! restart; then the gateway still reports the unknown outcome, as before.

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use tokio::sync::watch;

/// How long a forwarded evaluation's outcome stays recoverable. A gateway
/// recovers right after its transport failure, so this only needs to outlast
/// the longest forwarded deadline plus a reconnect.
pub(crate) const FORWARD_DEDUPE_TTL: Duration = Duration::from_secs(600);

/// At most this many ids are kept; the oldest *finished* ones go first. An
/// in-flight (pending) claim is never evicted, by capacity or by TTL: that
/// would let a duplicate of its id run the evaluation a second time (#3692
/// review). When every slot is in flight, a new evaluation is refused
/// ([`Claim::Busy`]) before it is applied.
pub(crate) const FORWARD_DEDUPE_CAPACITY: usize = 4096;

/// At most this many bytes of outcome are retained across all entries
/// (#3692 review). An outcome over the budget, or one evicted to make room,
/// keeps its id with an unretained marker: a duplicate or a recovery then
/// gets an unknown outcome and never re-applies the evaluation.
pub(crate) const FORWARD_DEDUPE_BYTE_BUDGET: usize = 64 * 1024 * 1024;

/// The published state of one forwarded evaluation.
#[derive(Clone)]
pub(crate) enum Slot<V> {
    /// The first frame is still applying.
    Pending,
    /// The recorded outcome.
    Done(V),
    /// Applied, but its outcome is not retained: report it unknown.
    Unretained,
}

/// The right to apply a claimed id; publish through
/// [`ForwardedEvaluationDedupe::publish`].
pub(crate) struct Runner<V> {
    id: String,
    at: Instant,
    tx: watch::Sender<Slot<V>>,
}

/// What the leader does with a forwarded evaluation frame.
pub(crate) enum Claim<V> {
    /// First sight of this id: apply the evaluation and publish its outcome.
    Run(Runner<V>),
    /// The id is already known: wait for (or read) its outcome.
    Wait(watch::Receiver<Slot<V>>),
    /// A recovery for an id this node has no record of: never apply.
    Unknown,
    /// The record is full of in-flight claims: refuse before applying, so
    /// the caller sheds a retryable 503 (nothing was applied).
    Busy,
}

struct Entry<V> {
    at: Instant,
    bytes: usize,
    outcome: watch::Receiver<Slot<V>>,
}

struct Inner<V> {
    entries: HashMap<String, Entry<V>>,
    order: VecDeque<(Instant, String)>,
    retained: usize,
}

pub(crate) struct ForwardedEvaluationDedupe<V> {
    ttl: Duration,
    capacity: usize,
    byte_budget: usize,
    inner: Mutex<Inner<V>>,
}

impl<V> Default for ForwardedEvaluationDedupe<V> {
    fn default() -> Self {
        Self::new(FORWARD_DEDUPE_TTL, FORWARD_DEDUPE_CAPACITY)
    }
}

fn unretained<V>() -> watch::Receiver<Slot<V>> {
    watch::channel(Slot::Unretained).1
}

impl<V> ForwardedEvaluationDedupe<V> {
    pub(crate) fn new(ttl: Duration, capacity: usize) -> Self {
        Self::with_byte_budget(ttl, capacity, FORWARD_DEDUPE_BYTE_BUDGET)
    }

    pub(crate) fn with_byte_budget(ttl: Duration, capacity: usize, byte_budget: usize) -> Self {
        Self {
            ttl,
            capacity: capacity.max(1),
            byte_budget,
            inner: Mutex::new(Inner {
                entries: HashMap::new(),
                order: VecDeque::new(),
                retained: 0,
            }),
        }
    }

    /// The claim for a frame's optional forward id. A frame without an id is
    /// a legacy request (`None`: apply as before), unless it is a recovery:
    /// a recovery without an id can name nothing, so it is never applied.
    pub(crate) fn claim_frame(
        &self,
        id: Option<&str>,
        recover_only: bool,
        now: Instant,
    ) -> Option<Claim<V>> {
        match id {
            Some(id) => Some(self.claim(id, recover_only, now)),
            None if recover_only => Some(Claim::Unknown),
            None => None,
        }
    }

    /// Claims `id` at `now`. Synchronous, so the frame handler records the id
    /// before it spawns the apply: a recovery that races the original frame
    /// on a new connection then waits for it instead of reporting unknown.
    pub(crate) fn claim(&self, id: &str, recover_only: bool, now: Instant) -> Claim<V> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        self.evict(&mut inner, now);
        if let Some(entry) = inner.entries.get(id) {
            return Claim::Wait(entry.outcome.clone());
        }
        if recover_only {
            return Claim::Unknown;
        }
        if inner.entries.len() >= self.capacity && !Self::evict_oldest_finished(&mut inner) {
            return Claim::Busy;
        }
        let (tx, rx) = watch::channel(Slot::Pending);
        inner.entries.insert(
            id.to_string(),
            Entry {
                at: now,
                bytes: 0,
                outcome: rx,
            },
        );
        inner.order.push_back((now, id.to_string()));
        Claim::Run(Runner {
            id: id.to_string(),
            at: now,
            tx,
        })
    }

    /// Publishes a run's outcome, `bytes` its retained size. Waiters always
    /// get the outcome; the record keeps it only within the byte budget,
    /// evicting the oldest retained outcomes to unretained markers first.
    pub(crate) fn publish(&self, run: Runner<V>, outcome: V, bytes: usize) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let Inner {
            entries,
            order,
            retained,
        } = &mut *inner;
        let current = entries.get(&run.id).is_some_and(|e| e.at == run.at);
        if current {
            if bytes > self.byte_budget {
                if let Some(entry) = entries.get_mut(&run.id) {
                    entry.outcome = unretained();
                }
            } else {
                let mut i = 0;
                while retained.saturating_add(bytes) > self.byte_budget && i < order.len() {
                    if let Some((at, id)) = order.get(i)
                        && let Some(entry) = entries.get_mut(id)
                        && entry.at == *at
                        && entry.bytes > 0
                    {
                        *retained = retained.saturating_sub(entry.bytes);
                        entry.bytes = 0;
                        entry.outcome = unretained();
                    }
                    i += 1;
                }
                if let Some(entry) = entries.get_mut(&run.id) {
                    entry.bytes = bytes;
                    *retained = retained.saturating_add(bytes);
                }
            }
        }
        drop(inner);
        run.tx.send_replace(Slot::Done(outcome));
    }

    fn remove(inner: &mut Inner<V>, id: &str, at: Instant) {
        // Only drop the entry this order slot inserted.
        if inner.entries.get(id).is_some_and(|e| e.at == at)
            && let Some(entry) = inner.entries.remove(id)
        {
            inner.retained = inner.retained.saturating_sub(entry.bytes);
        }
    }

    /// Whether the order slot `(at, id)` names a live entry still in flight:
    /// unpublished, with its runner alive (a vanished runner can never apply,
    /// so its entry is safe to drop).
    fn is_pending(inner: &Inner<V>, id: &str, at: Instant) -> bool {
        inner.entries.get(id).is_some_and(|e| {
            e.at == at
                && e.outcome.has_changed().is_ok()
                && matches!(*e.outcome.borrow(), Slot::Pending)
        })
    }

    /// Removes the oldest finished entry (dropping stale order slots on the
    /// way). `false` when every live entry is still in flight.
    fn evict_oldest_finished(inner: &mut Inner<V>) -> bool {
        let mut i = 0;
        while i < inner.order.len() {
            let Some((at, id)) = inner.order.get(i).cloned() else {
                break;
            };
            if Self::is_pending(inner, &id, at) {
                i += 1;
                continue;
            }
            inner.order.remove(i);
            let live = inner.entries.get(&id).is_some_and(|e| e.at == at);
            Self::remove(inner, &id, at);
            if live {
                return true;
            }
        }
        false
    }

    /// Drops expired entries, except in-flight ones (see
    /// [`FORWARD_DEDUPE_CAPACITY`]).
    fn evict(&self, inner: &mut Inner<V>, now: Instant) {
        let mut i = 0;
        while i < inner.order.len() {
            let Some((at, id)) = inner.order.get(i).cloned() else {
                break;
            };
            if now.saturating_duration_since(at) < self.ttl {
                break;
            }
            if Self::is_pending(inner, &id, at) {
                i += 1;
                continue;
            }
            inner.order.remove(i);
            Self::remove(inner, &id, at);
        }
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .len()
    }

    #[cfg(test)]
    pub(crate) fn retained_bytes(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retained
    }
}

/// Waits for a claimed outcome. `None` when its runner vanished without
/// publishing one, or its outcome was not retained (the outcome is then
/// unknown).
pub(crate) async fn await_outcome<V: Clone>(mut rx: watch::Receiver<Slot<V>>) -> Option<V> {
    let waited = rx
        .wait_for(|s| !matches!(s, Slot::Pending))
        .await
        .map(|s| s.clone());
    let slot = match waited {
        Ok(s) => s,
        // The sender is gone: a value it published last is still readable.
        Err(_) => rx.borrow().clone(),
    };
    match slot {
        Slot::Done(v) => Some(v),
        Slot::Pending | Slot::Unretained => None,
    }
}

#[cfg(test)]
#[path = "forwarded_evaluation_dedupe_tests.rs"]
mod tests;
