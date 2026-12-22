//! Maintained index of variable-spill candidates (#3214, item (b) of #2921).
//!
//! The host's per-command spill backstop (`maybe_spill` in
//! `nano-server-storage`) needs the number of resident spill candidates, and
//! the shed loop needs them oldest-first. Both used to scan every resident
//! instance ([`Engine::resident_spillable_count`] /
//! [`Engine::spillable_instances_from`]) — O(N) in the resident backlog,
//! including the already-spilled prefix the oldest-first walk had to skip.
//!
//! This index keeps the candidate set itself, maintained incrementally:
//! every state mutation the engine performs marks the instance it touched as
//! *dirty*, and a refresh re-evaluates only the dirty instances against the one
//! shared predicate ([`Engine::is_spillable`]). The work is therefore
//! proportional to the instances changed since the last refresh, not to the
//! resident set.
//!
//! **Fail-safe by construction.** A mutation that cannot name the instance it
//! touched marks the whole index *stale*, and a stale index is rebuilt from a
//! full scan on the next refresh — the pre-#3214 cost, never a wrong answer.
//! Debug builds additionally re-derive the set from a full scan after every
//! refresh and assert equality, so every engine and host test doubles as a
//! drift guard for the incremental bookkeeping.

use std::collections::{BTreeMap, BTreeSet};

use crate::event::Event;
use crate::state::Key;

/// The maintained spill-candidate set plus its pending invalidations.
#[derive(Debug)]
pub(crate) struct SpillIndex {
    /// Exact candidate set as of the last refresh (when not `stale`).
    pub(super) candidates: BTreeSet<Key>,
    /// Instances mutated since the last refresh.
    pub(super) dirty: BTreeSet<Key>,
    /// `true` when a mutation could not be attributed to an instance: the next
    /// refresh rebuilds from a full scan.
    pub(super) stale: bool,
    /// Per-instance async tokens (timer and message/signal/conditional
    /// subscription keys) ever seen for each resident instance, whatever
    /// their state. Lets an incremental refresh decide an instance's
    /// async-token guard from its own tokens instead of scanning every
    /// retained timer and subscription.
    pub(super) tokens: BTreeMap<Key, BTreeSet<Key>>,
    /// Token keys created since the last refresh, not yet attributed to an
    /// owner in `tokens`.
    pub(super) new_tokens: BTreeSet<Key>,
    /// Test/bench probe: instances the incremental refresh re-evaluated plus
    /// instances visited by full rebuilds. Excludes the debug-only verifier.
    pub(super) visits: u64,
}

impl Default for SpillIndex {
    fn default() -> Self {
        // A fresh engine (or one installed from a snapshot) has never been
        // indexed: the first refresh must scan.
        Self {
            candidates: BTreeSet::new(),
            dirty: BTreeSet::new(),
            tokens: BTreeMap::new(),
            new_tokens: BTreeSet::new(),
            stale: true,
            visits: 0,
        }
    }
}

impl SpillIndex {
    /// Marks `key`'s spillability as possibly changed.
    pub(crate) fn touch(&mut self, key: Key) {
        if !self.stale {
            self.dirty.insert(key);
        }
    }

    /// Records a newly created async token (timer or subscription key).
    pub(crate) fn touch_token(&mut self, token: Key) {
        if !self.stale {
            self.new_tokens.insert(token);
        }
    }

    /// Drops every trace of an instance that left resident state, so evicted
    /// keys never accumulate in the index between refreshes.
    pub(crate) fn forget(&mut self, key: Key) {
        self.candidates.remove(&key);
        self.dirty.remove(&key);
        self.tokens.remove(&key);
    }

    /// Drops an unattributed token that left state without an event (a cold
    /// lift, #3237), so lifted tokens never accumulate in `new_tokens`.
    pub(crate) fn forget_token(&mut self, token: Key) {
        self.new_tokens.remove(&token);
    }

    /// Bounds pending work by the resident set: when more mutations are
    /// pending than a rebuild would visit, fall back to a rebuild, so the
    /// pending sets cannot grow with historical throughput while no host
    /// refreshes the index.
    pub(crate) fn bound_pending(&mut self, resident: usize) {
        let limit = resident.saturating_mul(2).saturating_add(64);
        if !self.stale && self.dirty.len().saturating_add(self.new_tokens.len()) > limit {
            self.invalidate();
        }
    }

    /// Forces a full rebuild on the next refresh.
    pub(crate) fn invalidate(&mut self) {
        self.stale = true;
        self.dirty.clear();
        self.new_tokens.clear();
        self.tokens.clear();
    }

    /// Records the effect of applying `event` to state (`resident` is the
    /// resident instance count after it, bounding the pending work).
    pub(crate) fn note_event(&mut self, event: &Event, resident: usize) {
        self.note(event);
        self.bound_pending(resident);
    }

    fn note(&mut self, event: &Event) {
        if self.stale {
            return;
        }
        if let Some(token) = created_async_token(event) {
            self.touch_token(token);
        }
        // A history deletion purges the whole resident call-activity tree
        // but names only its root: the descendants it removes are unnamed,
        // so their index entries can only be dropped by a rebuild.
        if matches!(event, Event::ProcessInstanceHistoryDeleted { .. }) {
            self.invalidate();
            return;
        }
        match event.instance_key() {
            Some(key) => self.touch(key),
            None if event_never_affects_spillability(event) => {}
            None => self.invalidate(),
        }
    }
}

/// The async-token key an event inserts into state (a timer or a message,
/// signal or conditional subscription). Later state changes of a token are
/// carried by events naming its instance, whose known tokens are re-checked.
fn created_async_token(event: &Event) -> Option<Key> {
    match event {
        Event::TimerCreated { timer_key, .. } => Some(*timer_key),
        Event::MessageSubscriptionCreated {
            subscription_key, ..
        }
        | Event::MessageSubscriptionOpening {
            subscription_key, ..
        }
        | Event::SignalSubscriptionCreated {
            subscription_key, ..
        }
        | Event::ConditionalSubscriptionCreated {
            subscription_key, ..
        } => Some(*subscription_key),
        _ => None,
    }
}

/// Instance-less events whose application provably leaves every input of
/// [`Engine::is_spillable`] untouched (instance lifecycle state, root
/// variables, the spilled flag, `jobs_by_instance`, timer and subscription
/// states). Anything not listed invalidates the index (fail-safe); listing an
/// event here wrongly is caught by the debug verifier in every test.
fn event_never_affects_spillability(event: &Event) -> bool {
    matches!(
        event,
        Event::ProcessDeployed { .. }
            | Event::DecisionRequirementsDeployed { .. }
            | Event::DecisionDeployed { .. }
            | Event::FormDeployed { .. }
            | Event::GenericResourceDeployed { .. }
            | Event::DeploymentCreated { .. }
            | Event::RaftEntryApplied { .. }
            | Event::MessagePublished { .. }
            | Event::MessageBuffered { .. }
            | Event::CallerAttributed { .. }
            | Event::LenientCompletionSet { .. }
            | Event::ExportingPhaseSet { .. }
            | Event::ClusterVariableCreated { .. }
            | Event::ClusterVariableUpdated { .. }
            | Event::ClusterVariableDeleted { .. }
            | Event::GlobalTaskListenerCreated { .. }
            | Event::GlobalTaskListenerUpdated { .. }
            | Event::GlobalTaskListenerDeleted { .. }
            | Event::DistributionAcknowledged { .. }
            | Event::ConfigDistributionActivated { .. }
            | Event::IdentityChanged { .. }
            | Event::DeploymentInstallStaged { .. }
            | Event::DeploymentInstallStagingCleared {}
            | Event::DeploymentInstallFragmentStaged { .. }
            | Event::DeploymentInstallStagingActivated { .. }
            | Event::StartInstanceDispatchDelivered { .. }
            | Event::MessageStartLockAcquired { .. }
            | Event::MessageStartDeferred { .. }
            | Event::MessageStartDeferredRemoved { .. }
            | Event::MessageStartLockReleased { .. }
            | Event::MessageStartLockReleaseDispatched { .. }
            | Event::ProcessStartTimerArmed { .. }
            | Event::MessageStartSubscriptionCreated { .. }
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A history deletion purges a whole resident call-activity tree, but
    /// names only the root: the index must not keep the descendants' token
    /// entries (or candidacy) alive, or repeated tree deletions grow it with
    /// historical throughput.
    #[test]
    fn tree_history_deletion_drops_descendant_entries() {
        let mut index = SpillIndex {
            stale: false,
            ..SpillIndex::default()
        };
        let (root, child) = (1, 2);
        index.tokens.insert(child, BTreeSet::from([10]));
        index.candidates.insert(child);
        index.note_event(
            &Event::ProcessInstanceHistoryDeleted { instance_key: root },
            0,
        );
        assert!(!index.tokens.contains_key(&child), "descendant tokens kept");
        assert!(!index.candidates.contains(&child) || index.stale);
    }

    /// A distribution ack only clears partition-0 distribution bookkeeping:
    /// it must not mark the index stale (forcing a full backlog rescan).
    #[test]
    fn distribution_ack_keeps_index_fresh() {
        let mut index = SpillIndex {
            stale: false,
            ..SpillIndex::default()
        };
        index.note_event(
            &Event::DistributionAcknowledged {
                target: crate::DistributionTarget::GlobalTaskListener { id: "l".into() },
                revision: 1,
            },
            0,
        );
        assert!(!index.stale, "distribution ack marked the index stale");
        assert!(index.dirty.is_empty(), "distribution ack dirtied instances");
    }
}
