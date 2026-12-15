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

use std::collections::BTreeSet;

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

    /// Forces a full rebuild on the next refresh.
    pub(crate) fn invalidate(&mut self) {
        self.stale = true;
        self.dirty.clear();
    }

    /// Records the effect of applying `event` to state.
    pub(crate) fn note_event(&mut self, event: &Event) {
        if self.stale {
            return;
        }
        match event.instance_key() {
            Some(key) => self.touch(key),
            None if event_never_affects_spillability(event) => {}
            None => self.invalidate(),
        }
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
            | Event::ClusterVariableCreated { .. }
            | Event::ClusterVariableUpdated { .. }
            | Event::ClusterVariableDeleted { .. }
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
