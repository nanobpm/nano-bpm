//! Incremental candidate index for the stranded-completion safety net
//! (#2087, #3216).
//!
//! The safety net used to re-decide EVERY resident instance on every sweep, so
//! its cost grew with the backlog even when nothing was stranded. A stranded
//! instance has a narrow, instance-local *shape* — every token resting on a
//! plain end event (or none left), or a completed call-activity child — and
//! that shape only changes when an event naming the instance is applied (or the
//! instance is rehydrated). So the engine marks every touched instance dirty,
//! and a sweep re-classifies only the dirty ones into a small `suspects` set,
//! then decides over the suspects. A sweep therefore costs
//! `O(touched + suspects + AUDIT_BUDGET)`, independent of the resident backlog.
//!
//! The index is a leader-local *hint*, never replicated state: the decision it
//! feeds is proposed as [`crate::Command::RecoverStrandedCompletions`], which
//! every replica re-decides on apply. Two belts keep a missed dirty mark from
//! hiding a stranded instance forever: the first sweep after construction
//! (startup, snapshot restore) classifies every resident instance, and each
//! later sweep re-audits a bounded, rotating window of [`AUDIT_BUDGET`]
//! instances.

use std::collections::BTreeSet;

use super::Engine;
use crate::state::{Key, ProcessInstanceState};

/// Resident instances one sweep re-classifies regardless of dirty marks, as
/// a bounded rotating audit (defence in depth for the dirty tracking).
pub const STRANDED_AUDIT_BUDGET: usize = 256;

/// Leader-local, never-snapshotted candidate index (see the module docs).
#[derive(Debug, Default)]
pub(super) struct StrandedWatch {
    /// Whether the full classification pass has run since construction.
    primed: bool,
    /// Instances touched since the last sweep.
    dirty: BTreeSet<Key>,
    /// Instances whose local shape could be stranded.
    suspects: BTreeSet<Key>,
    /// Resume point of the rotating audit.
    audit_cursor: Option<Key>,
    /// Instances classified by the last refresh (cost probe for tests).
    last_classified: usize,
}

impl StrandedWatch {
    /// Marks `key` for re-classification at the next sweep.
    pub(super) fn touch(&mut self, key: Key) {
        if self.primed {
            self.dirty.insert(key);
        }
    }
}

impl Engine {
    /// Whether `key`'s instance-local shape admits a stranded-completion
    /// repair: a superset of the instances
    /// [`Engine::stranded_completion_repair`] repairs, decided from the
    /// instance alone (a completed child's repair also reads its parent, so
    /// every completed call-activity child stays a suspect until evicted).
    fn stranded_suspect(&self, key: Key) -> bool {
        let Some(instance) = self.state.instances.get(&key) else {
            return false;
        };
        match instance.state {
            ProcessInstanceState::Active => instance
                .active
                .values()
                .all(|element_id| self.is_plain_end_event(key, element_id)),
            ProcessInstanceState::Completed => {
                instance.parent_process_instance_key.is_some()
                    && instance.parent_element_instance_key.is_some()
            }
            _ => false,
        }
    }

    fn classify_stranded(&mut self, key: Key) {
        if self.stranded_suspect(key) {
            self.stranded_watch.suspects.insert(key);
        } else {
            self.stranded_watch.suspects.remove(&key);
        }
        self.stranded_watch.last_classified = self.stranded_watch.last_classified.saturating_add(1);
    }

    /// Brings the suspect set up to date and returns it, in key order. The
    /// first call classifies every resident instance; later calls classify
    /// only the dirty instances plus one bounded audit window.
    pub fn stranded_suspects(&mut self) -> Vec<Key> {
        self.stranded_watch.last_classified = 0;
        if self.stranded_watch.primed {
            let dirty = std::mem::take(&mut self.stranded_watch.dirty);
            for key in dirty {
                self.classify_stranded(key);
            }
            // Removal paths (eviction, cold spill, any future one) bypass the
            // dirty marks, so prune non-resident suspects here: the suspect
            // set is bounded by residency whatever path removed an instance.
            let instances = &self.state.instances;
            self.stranded_watch
                .suspects
                .retain(|key| instances.contains_key(key));
            let start = self.stranded_watch.audit_cursor;
            let window: Vec<Key> = match start {
                Some(after) => self
                    .state
                    .instances
                    .range((std::ops::Bound::Excluded(after), std::ops::Bound::Unbounded))
                    .map(|(k, _)| *k)
                    .take(STRANDED_AUDIT_BUDGET)
                    .collect(),
                None => self
                    .state
                    .instances
                    .keys()
                    .copied()
                    .take(STRANDED_AUDIT_BUDGET)
                    .collect(),
            };
            self.stranded_watch.audit_cursor = if window.len() < STRANDED_AUDIT_BUDGET {
                None
            } else {
                window.last().copied()
            };
            for key in window {
                self.classify_stranded(key);
            }
        } else {
            let keys: Vec<Key> = self.state.instances.keys().copied().collect();
            self.stranded_watch.suspects.clear();
            for key in keys {
                self.classify_stranded(key);
            }
            self.stranded_watch.dirty.clear();
            self.stranded_watch.primed = true;
        }
        self.stranded_watch.suspects.iter().copied().collect()
    }

    /// The indexed form of [`Engine::stranded_completion_command`] (#3216):
    /// the same decision, but over the refreshed suspect set instead of every
    /// resident instance, so the sweep's cost tracks stranded work rather
    /// than the backlog. Production hosts sweep through this.
    pub fn stranded_completion_command_indexed(&mut self) -> Option<crate::Command> {
        let suspects = self.stranded_suspects();
        self.stranded_completion_command_over(&suspects)
    }

    /// How many instances the last [`Engine::stranded_suspects`] refresh
    /// classified — a cost probe for the scaling tests.
    #[doc(hidden)]
    pub fn stranded_last_classified(&self) -> usize {
        self.stranded_watch.last_classified
    }

    /// Size of the current suspect set — a probe for the leak tests.
    #[doc(hidden)]
    pub fn stranded_suspect_count(&self) -> usize {
        self.stranded_watch.suspects.len()
    }
}
