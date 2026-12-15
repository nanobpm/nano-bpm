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
    /// Parents holding a retained call release (#2118) that could be
    /// releasable — the incremental form of scanning every
    /// `pending_call_releases` record on each sweep.
    release_parents: BTreeSet<Key>,
    /// Instances classified by the last refresh (cost probe for tests).
    last_classified: usize,
    /// Repair decisions + release checks the last indexed sweep made (cost
    /// probe for tests).
    last_decided: usize,
}

impl StrandedWatch {
    /// Marks `key` for re-classification at the next sweep.
    ///
    /// The marks must stay bounded even when no sweep ever drains them (a
    /// follower, or a former leader after demotion, keeps applying events but
    /// never sweeps): once `dirty` outgrows the resident set by
    /// [`STRANDED_AUDIT_BUDGET`], the non-resident marks are pruned. Pruning
    /// halves the set back under residency, so the amortized cost per touch
    /// stays O(log n) and memory is bounded by residency, never by history.
    pub(super) fn touch<V>(&mut self, key: Key, resident: &std::collections::BTreeMap<Key, V>) {
        if !self.primed {
            return;
        }
        self.dirty.insert(key);
        let bound = resident
            .len()
            .saturating_mul(2)
            .saturating_add(STRANDED_AUDIT_BUDGET);
        if self.dirty.len() > bound {
            self.dirty.retain(|k| resident.contains_key(k));
            self.suspects.retain(|k| resident.contains_key(k));
            self.release_parents.retain(|k| resident.contains_key(k));
        }
    }

    /// Drops every mark for `key`, so a removed instance holds no index
    /// memory. Removal paths call [`Engine::forget_stranded`] instead, which
    /// first carries `key`'s release-parent mark over to its parent.
    fn forget(&mut self, key: Key) {
        self.dirty.remove(&key);
        self.suspects.remove(&key);
        self.release_parents.remove(&key);
    }

    /// Number of pending dirty marks — a probe for the leak tests.
    pub(super) fn dirty_len(&self) -> usize {
        self.dirty.len()
    }
}

impl Engine {
    /// Removal-path hook (eviction, cold spill): called while `key` is still
    /// in state. A pending dirty mark on `key` may be the only signal that
    /// re-queues the parent of a retained call release it holds, so that
    /// parent is queued before the mark is dropped (#3216 review).
    pub(super) fn forget_stranded(&mut self, key: Key) {
        if self.stranded_watch.primed {
            self.mark_release_parent_of(key);
        }
        self.stranded_watch.forget(key);
    }

    /// Whether `key`'s instance-local shape admits a stranded-completion
    /// repair: a superset of the instances
    /// [`Engine::stranded_completion_repair`] repairs, decided from the
    /// instance and its parent's call token: a completed call-activity child
    /// stays a suspect only while its parent is still parked on the calling
    /// token — `Active` or `Suspended`, since suspension keeps the token and
    /// resume dirties only the parent — or while the parent is not resident
    /// (cold — its state is unknown here, so fail towards suspicion). Once
    /// the parent leaves the call, the child is pruned at the next sweep.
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
                let (Some(parent), Some(call_eik)) = (
                    instance.parent_process_instance_key,
                    instance.parent_element_instance_key,
                ) else {
                    return false;
                };
                match self.state.instances.get(&parent) {
                    None => true,
                    Some(p) => {
                        matches!(
                            p.state,
                            ProcessInstanceState::Active | ProcessInstanceState::Suspended
                        ) && p.active.contains_key(&call_eik)
                    }
                }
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
        self.mark_release_parent_of(key);
    }

    /// Queues the parent whose retained call releases `key`'s change could
    /// affect: `key` itself when it is a parent with records, or the parent
    /// of the record holding `key`'s output.
    fn mark_release_parent_of(&mut self, key: Key) {
        if self
            .state
            .pending_call_releases_by_parent
            .contains_key(&key)
        {
            self.stranded_watch.release_parents.insert(key);
        }
        if let Some(record) = self
            .state
            .pending_call_releases_by_child
            .get(&key)
            .and_then(|eik| self.state.pending_call_releases.get(eik))
        {
            self.stranded_watch
                .release_parents
                .insert(record.parent_instance_key);
        }
    }

    /// Whether any retained release owed to `parent` is releasable now.
    fn parent_has_allowed_release(&self, parent: Key) -> bool {
        self.state
            .pending_call_releases_by_parent
            .get(&parent)
            .is_some_and(|eiks| {
                eiks.iter()
                    .any(|eik| self.parent_call_release_allowed(parent, *eik))
            })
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
            // Re-check every suspect, so one whose shape lapsed without a dirty
            // mark of its own (a completed child whose parent left the call)
            // drops out: the set tracks live candidates, not history.
            let suspects = std::mem::take(&mut self.stranded_watch.suspects);
            self.stranded_watch.suspects = suspects
                .into_iter()
                .filter(|key| self.stranded_suspect(*key))
                .collect();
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
            self.stranded_watch.release_parents = self
                .state
                .pending_call_releases_by_parent
                .keys()
                .copied()
                .collect();
            for key in keys {
                self.classify_stranded(key);
            }
            self.stranded_watch.dirty.clear();
            self.stranded_watch.primed = true;
        }
        // Keep only parents with a releasable record: a release blocked by
        // its parent (an incident, a live child) becomes allowed only through
        // an event on the parent or a child, which re-marks it above.
        let parents = std::mem::take(&mut self.stranded_watch.release_parents);
        self.stranded_watch.release_parents = parents
            .into_iter()
            .filter(|p| self.parent_has_allowed_release(*p))
            .collect();
        self.stranded_watch.suspects.iter().copied().collect()
    }

    /// The indexed form of [`Engine::stranded_completion_command`] (#3216):
    /// the same decision, but over the refreshed suspect set instead of every
    /// resident instance, so the sweep's cost tracks stranded work rather
    /// than the backlog. Production hosts sweep through this.
    pub fn stranded_completion_command_indexed(&mut self) -> Option<crate::Command> {
        let suspects = self.stranded_suspects();
        let parents: Vec<Key> = self
            .stranded_watch
            .release_parents
            .iter()
            .copied()
            .collect();
        let (command, decided) = self.stranded_completion_command_from(&suspects, Some(&parents));
        self.stranded_watch.last_decided = decided;
        command
    }

    /// Repair decisions plus release checks the last
    /// [`Engine::stranded_completion_command_indexed`] made — a cost probe.
    #[doc(hidden)]
    pub fn stranded_last_decided(&self) -> usize {
        self.stranded_watch.last_decided
    }

    /// How many instances the last [`Engine::stranded_suspects`] refresh
    /// classified — a cost probe for the scaling tests.
    #[doc(hidden)]
    pub fn stranded_last_classified(&self) -> usize {
        self.stranded_watch.last_classified
    }

    /// Number of pending dirty marks — a probe for the leak tests.
    #[doc(hidden)]
    pub fn stranded_dirty_count(&self) -> usize {
        self.stranded_watch.dirty_len()
    }

    /// Size of the current suspect set — a probe for the leak tests.
    #[doc(hidden)]
    pub fn stranded_suspect_count(&self) -> usize {
        self.stranded_watch.suspects.len()
    }
}
