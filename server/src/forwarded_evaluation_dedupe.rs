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

/// At most this many outcomes are kept; the oldest go first.
pub(crate) const FORWARD_DEDUPE_CAPACITY: usize = 4096;

/// What the leader does with a forwarded evaluation frame.
pub(crate) enum Claim<V> {
    /// First sight of this id: apply the evaluation and publish its outcome.
    Run(watch::Sender<Option<V>>),
    /// The id is already known: wait for (or read) its outcome.
    Wait(watch::Receiver<Option<V>>),
    /// A recovery for an id this node has no record of: never apply.
    Unknown,
}

struct Entry<V> {
    at: Instant,
    outcome: watch::Receiver<Option<V>>,
}

struct Inner<V> {
    entries: HashMap<String, Entry<V>>,
    order: VecDeque<(Instant, String)>,
}

pub(crate) struct ForwardedEvaluationDedupe<V> {
    ttl: Duration,
    capacity: usize,
    inner: Mutex<Inner<V>>,
}

impl<V> Default for ForwardedEvaluationDedupe<V> {
    fn default() -> Self {
        Self::new(FORWARD_DEDUPE_TTL, FORWARD_DEDUPE_CAPACITY)
    }
}

impl<V> ForwardedEvaluationDedupe<V> {
    pub(crate) fn new(ttl: Duration, capacity: usize) -> Self {
        Self {
            ttl,
            capacity: capacity.max(1),
            inner: Mutex::new(Inner {
                entries: HashMap::new(),
                order: VecDeque::new(),
            }),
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
        let (tx, rx) = watch::channel(None);
        inner.entries.insert(
            id.to_string(),
            Entry {
                at: now,
                outcome: rx,
            },
        );
        inner.order.push_back((now, id.to_string()));
        while inner.entries.len() > self.capacity {
            let Some((_, oldest)) = inner.order.pop_front() else {
                break;
            };
            inner.entries.remove(&oldest);
        }
        Claim::Run(tx)
    }

    fn evict(&self, inner: &mut Inner<V>, now: Instant) {
        while let Some((at, _)) = inner.order.front() {
            if now.saturating_duration_since(*at) < self.ttl {
                break;
            }
            if let Some((at, id)) = inner.order.pop_front() {
                // Only drop the entry this order slot inserted.
                if inner.entries.get(&id).is_some_and(|e| e.at == at) {
                    inner.entries.remove(&id);
                }
            }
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
}

/// Waits for a claimed outcome. `None` when its runner vanished without
/// publishing one (the outcome is then unknown).
pub(crate) async fn await_outcome<V: Clone>(mut rx: watch::Receiver<Option<V>>) -> Option<V> {
    let published = rx.wait_for(Option::is_some).await.map(|v| v.clone());
    // On error the sender is gone: a value it published last is still readable.
    published.unwrap_or_else(|_| rx.borrow().clone())
}

#[cfg(test)]
#[path = "forwarded_evaluation_dedupe_tests.rs"]
mod tests;
