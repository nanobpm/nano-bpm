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

use std::collections::{BTreeMap, BTreeSet};

use super::Engine;
use crate::state::{Key, ProcessInstanceState};
use crate::Event;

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
    /// Completed call-activity children whose parent's call token is held by
    /// a pending job or an open incident, keyed by parent (#3244). They are not
    /// repairable, so they are not suspects; the parent changing (an incident
    /// resolved, a job settled) is an event on the parent, whose
    /// re-classification re-classifies exactly these children.
    held_children: BTreeMap<Key, BTreeSet<Key>>,
    /// Resume point of the rotating audit.
    audit_cursor: Option<Key>,
    /// Parents holding a retained call release (#2118) that could be
    /// releasable — the incremental form of scanning every
    /// `pending_call_releases` record on each sweep — each with its resumable
    /// per-release scan, so one parent with many blocked releases costs a
    /// bounded slice of [`STRANDED_AUDIT_BUDGET`] checks per sweep.
    release_parents: BTreeMap<Key, ReleaseScan>,
    /// Resume point of the rotation over `release_parents`, so a parent
    /// re-marked every sweep cannot starve the others of the check budget.
    release_cursor: Option<Key>,
    /// Releases the scans since the last indexed decision found allowed: the
    /// only ones that decision re-checks (it drains them).
    release_candidates: Vec<(Key, Key)>,
    /// Instances classified by the last refresh (cost probe for tests).
    last_classified: usize,
    /// Repair decisions + release checks the last indexed sweep made (cost
    /// probe for tests).
    last_decided: usize,
    /// Release checks the last suspect refresh made (folded into
    /// `last_decided`).
    last_release_checks: usize,
    /// Refresh-local memo: per resident parent, the element instances owning
    /// a pending job or open incident. State does not change during one
    /// refresh, so each parent's work is scanned at most once per refresh,
    /// however many held children share it (#3244 review). Cleared at the
    /// start and end of every refresh.
    busy_elements: BTreeMap<Key, BTreeSet<Key>>,
    /// Parent pending-work scans the last refresh made (cost probe).
    last_work_scans: usize,
}

/// The stranded shape of one instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Shape {
    /// Not repairable, and nothing to watch.
    None,
    /// Could be stranded: re-decided every sweep.
    Suspect,
    /// A completed child whose parent (the key) holds the call token with
    /// pending work; revisited only when the parent changes.
    Held(Key),
}

/// Progress of one parent's cyclic scan over its retained releases.
#[derive(Debug, Default, Clone, Copy)]
struct ReleaseScan {
    /// Last call activity checked; the scan resumes after it (wrapping).
    cursor: Option<Key>,
    /// Checks left in the current full cycle; `None` = a fresh cycle.
    remaining: Option<usize>,
    /// Whether the current cycle found an allowed release.
    found: bool,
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
    pub(super) fn touch<V>(&mut self, key: Key, resident: &crate::shared_map::SharedMap<Key, V>) {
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
            self.release_parents.retain(|k, _| resident.contains_key(k));
            self.held_children.retain(|k, children| {
                children.retain(|c| resident.contains_key(c));
                resident.contains_key(k) && !children.is_empty()
            });
        }
    }

    /// Queues `parent` for a fresh release scan cycle.
    fn mark_release_parent(&mut self, parent: Key) {
        let scan = self.release_parents.entry(parent).or_default();
        // A fresh full cycle from where the scan stands, so later releases
        // are never starved by a parent that is re-marked every sweep.
        scan.remaining = None;
        scan.found = false;
    }

    /// Drops every mark for `key`, so a removed instance holds no index
    /// memory. Removal paths call [`Engine::forget_stranded`] instead, which
    /// first carries `key`'s release-parent mark over to its parent.
    fn forget(&mut self, key: Key, parent: Option<Key>) {
        self.dirty.remove(&key);
        self.suspects.remove(&key);
        self.release_parents.remove(&key);
        // A forgotten (spilled or evicted) parent's held children may stay
        // resident; re-queue them as dirty so they are re-classified rather
        // than left in no index until the rotating audit reaches them.
        if let Some(children) = self.held_children.remove(&key) {
            self.dirty.extend(children);
        }
        if let Some(parent) = parent {
            self.unhold(parent, key);
        }
    }

    /// Drops `child` from `parent`'s held set.
    fn unhold(&mut self, parent: Key, child: Key) {
        if let Some(children) = self.held_children.get_mut(&parent) {
            children.remove(&child);
            if children.is_empty() {
                self.held_children.remove(&parent);
            }
        }
    }

    /// Number of pending dirty marks — a probe for the leak tests.
    pub(super) fn dirty_len(&self) -> usize {
        self.dirty.len()
    }
}

impl Engine {
    /// Pre-apply hook shared by the runtime and replay apply paths, so both
    /// keep an identical index (replay determinism). A history deletion
    /// purges the resident call-activity tree under its root, naming only the
    /// root; every purged instance is forgotten here, while it is still in
    /// state, so a deleted held child leaves `held_children` even when its
    /// parent is unchanged (#3244 review).
    pub(super) fn stranded_before_apply(&mut self, event: &Event) {
        if let Event::ProcessInstanceHistoryDeleted { instance_key } = event {
            for key in self.state.resident_instance_tree(*instance_key) {
                if self.state.instances.contains_key(&key) {
                    self.forget_stranded(key);
                }
            }
        }
    }

    /// Post-apply hook shared by the runtime and replay apply paths.
    pub(super) fn stranded_after_apply(&mut self, event: &Event) {
        if let Some(instance_key) = event.instance_key() {
            self.stranded_watch
                .touch(instance_key, &self.state.instances);
        }
    }

    /// Removal-path hook (eviction, cold spill): called while `key` is still
    /// in state. A pending dirty mark on `key` may be the only signal that
    /// re-queues the parent of a retained call release it holds, so that
    /// parent is queued before the mark is dropped (#3216 review).
    pub(super) fn forget_stranded(&mut self, key: Key) {
        if self.stranded_watch.primed {
            self.mark_release_parent_of(key);
        }
        let parent = self
            .state
            .instances
            .get(&key)
            .and_then(|i| i.parent_process_instance_key);
        self.stranded_watch.forget(key, parent);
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
    ///
    /// Also tells apart a completed child held by pending work on its
    /// parent's call token (#3244).
    fn stranded_shape(&self, key: Key) -> Shape {
        let Some(instance) = self.state.instances.get(&key) else {
            return Shape::None;
        };
        let suspect = |b: bool| if b { Shape::Suspect } else { Shape::None };
        match instance.state {
            // An instance holding a pending job or an open incident (e.g. a
            // failed end-event output mapping) is never repaired; the job or
            // incident changing is an event on the instance, which dirties it.
            ProcessInstanceState::Active => suspect(
                instance
                    .active
                    .values()
                    .all(|element_id| self.is_plain_end_event(key, element_id))
                    && !self.instance_owns_pending_work(instance),
            ),
            ProcessInstanceState::Completed => {
                let (Some(parent), Some(call_eik)) = (
                    instance.parent_process_instance_key,
                    instance.parent_element_instance_key,
                ) else {
                    return Shape::None;
                };
                match self.state.instances.get(&parent) {
                    None => Shape::Suspect,
                    Some(p) => {
                        if !(matches!(
                            p.state,
                            ProcessInstanceState::Active | ProcessInstanceState::Suspended
                        ) && p.active.contains_key(&call_eik))
                        {
                            Shape::None
                        } else if self.stranded_watch.busy_elements.get(&parent).map_or_else(
                            || self.element_owns_pending_work(parent, call_eik),
                            |busy| busy.contains(&call_eik),
                        ) {
                            // An output-mapping incident or an end listener
                            // job holds the call token: not repairable until
                            // the parent changes (#3244).
                            Shape::Held(parent)
                        } else {
                            Shape::Suspect
                        }
                    }
                }
            }
            _ => Shape::None,
        }
    }

    /// Re-classifies a dirty (changed) instance.
    fn classify_stranded(&mut self, key: Key) {
        self.classify_one(key);
        // `key` changed, so the children its call tokens held may now be
        // repairable (#3244): re-classify exactly those.
        if let Some(children) = self.stranded_watch.held_children.remove(&key) {
            for child in children {
                self.classify_one(child);
            }
        }
    }

    fn classify_one(&mut self, key: Key) {
        self.memo_parent_work(key);
        let shape = self.stranded_shape(key);
        if let Some(parent) = self
            .state
            .instances
            .get(&key)
            .and_then(|i| i.parent_process_instance_key)
        {
            self.stranded_watch.unhold(parent, key);
        }
        match shape {
            Shape::Suspect => {
                self.stranded_watch.suspects.insert(key);
            }
            Shape::Held(parent) => {
                self.stranded_watch.suspects.remove(&key);
                self.stranded_watch
                    .held_children
                    .entry(parent)
                    .or_default()
                    .insert(key);
            }
            Shape::None => {
                self.stranded_watch.suspects.remove(&key);
            }
        }
        self.stranded_watch.last_classified = self.stranded_watch.last_classified.saturating_add(1);
        self.mark_release_parent_of(key);
    }

    /// Fills the refresh-local pending-work memo for `key`'s parent, so
    /// classifying many children of one parent scans its jobs and incidents
    /// once per refresh rather than once per child.
    fn memo_parent_work(&mut self, key: Key) {
        let Some((parent, call_eik)) = self
            .state
            .instances
            .get(&key)
            .filter(|i| i.state == ProcessInstanceState::Completed)
            .and_then(|i| {
                i.parent_process_instance_key
                    .zip(i.parent_element_instance_key)
            })
        else {
            return;
        };
        if self.stranded_watch.busy_elements.contains_key(&parent) {
            return;
        }
        // Only a parent still parked on this child's call token is checked
        // for pending work by `shape`; any other parent needs no scan.
        let parked = self.state.instances.get(&parent).is_some_and(|p| {
            matches!(
                p.state,
                ProcessInstanceState::Active | ProcessInstanceState::Suspended
            ) && p.active.contains_key(&call_eik)
        });
        if !parked {
            return;
        }
        let busy = self.pending_work_elements(parent);
        self.stranded_watch.busy_elements.insert(parent, busy);
        self.stranded_watch.last_work_scans = self.stranded_watch.last_work_scans.saturating_add(1);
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
            self.stranded_watch.mark_release_parent(key);
        }
        if let Some(parent) = self
            .state
            .pending_call_releases_by_child
            .get(&key)
            .and_then(|eik| self.state.pending_call_releases.get(eik))
            .map(|record| record.parent_instance_key)
        {
            self.stranded_watch.mark_release_parent(parent);
        }
    }

    /// Advances the queued parents' release scans by at most
    /// [`STRANDED_AUDIT_BUDGET`] checks in total, rotating over the parents,
    /// and records the allowed releases found. A parent leaves the queue once
    /// a full cycle over its releases finds none allowed: a blocked release
    /// becomes allowed only through an event on the parent or a child, which
    /// re-marks it. Returns the number of checks made.
    fn scan_release_parents(&mut self) -> usize {
        let mut budget = STRANDED_AUDIT_BUDGET;
        let mut checks = 0usize;
        let mut candidates = Vec::new();
        let start = self.stranded_watch.release_cursor;
        // Every parent that keeps releases costs at least one check, so a
        // budget-sized snapshot bounds the per-sweep cost by the budget, not
        // by the number of queued parents; the cursor resumes the rest.
        let order: Vec<Key> = match start {
            Some(after) => {
                let watch = &self.stranded_watch.release_parents;
                watch
                    .range((std::ops::Bound::Excluded(after), std::ops::Bound::Unbounded))
                    .chain(watch.range(..=after))
                    .map(|(k, _)| *k)
                    .take(STRANDED_AUDIT_BUDGET)
                    .collect()
            }
            None => self
                .stranded_watch
                .release_parents
                .keys()
                .copied()
                .take(STRANDED_AUDIT_BUDGET)
                .collect(),
        };
        for parent in order {
            if budget == 0 {
                break;
            }
            self.stranded_watch.release_cursor = Some(parent);
            let Some(mut scan) = self.stranded_watch.release_parents.get(&parent).copied() else {
                continue;
            };
            let Some(eiks) = self.state.pending_call_releases_by_parent.get(&parent) else {
                self.stranded_watch.release_parents.remove(&parent);
                continue;
            };
            let mut remaining = scan.remaining.unwrap_or(eiks.len()).min(eiks.len());
            while remaining > 0 && budget > 0 {
                let next = scan
                    .cursor
                    .and_then(|c| {
                        eiks.range((std::ops::Bound::Excluded(c), std::ops::Bound::Unbounded))
                            .next()
                    })
                    .or_else(|| eiks.iter().next())
                    .copied();
                let Some(eik) = next else {
                    break;
                };
                scan.cursor = Some(eik);
                remaining -= 1;
                budget -= 1;
                checks = checks.saturating_add(1);
                if self.parent_call_release_allowed(parent, eik) {
                    scan.found = true;
                    candidates.push((parent, eik));
                }
            }
            if remaining > 0 {
                scan.remaining = Some(remaining);
                self.stranded_watch.release_parents.insert(parent, scan);
            } else if scan.found {
                // Keep a parent with releasable work queued for a fresh cycle
                // until its releases are applied (which re-marks it anyway).
                scan.remaining = None;
                scan.found = false;
                self.stranded_watch.release_parents.insert(parent, scan);
            } else {
                self.stranded_watch.release_parents.remove(&parent);
            }
        }
        if self.stranded_watch.release_parents.is_empty() {
            self.stranded_watch.release_cursor = None;
        }
        // Merge, never overwrite (#3216 review): a host may refresh suspects
        // more than once before the indexed decision consumes the candidates
        // (the cold prefetch does), and an overwrite would drop the earlier
        // batch's releases — possibly forever, if they keep landing there.
        for candidate in candidates {
            if !self.stranded_watch.release_candidates.contains(&candidate) {
                self.stranded_watch.release_candidates.push(candidate);
            }
        }
        checks
    }

    /// Brings the suspect set up to date and returns it, in key order. The
    /// first call classifies every resident instance; later calls classify
    /// only the dirty instances plus one bounded audit window.
    pub fn stranded_suspects(&mut self) -> Vec<Key> {
        self.stranded_watch.last_classified = 0;
        self.stranded_watch.last_work_scans = 0;
        self.stranded_watch.busy_elements.clear();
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
            // A suspect that became held (a parent-only event) is re-indexed
            // under its parent, so the parent's work clearing wakes it.
            let suspects = std::mem::take(&mut self.stranded_watch.suspects);
            for key in suspects {
                self.memo_parent_work(key);
                match self.stranded_shape(key) {
                    Shape::Suspect => {
                        self.stranded_watch.suspects.insert(key);
                    }
                    Shape::Held(parent) => {
                        self.stranded_watch
                            .held_children
                            .entry(parent)
                            .or_default()
                            .insert(key);
                    }
                    Shape::None => {}
                }
            }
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
            // The audit re-classifies only the window itself: a held child is
            // audited on its own turn, so its parent's turn need not revisit it.
            for key in window {
                self.classify_one(key);
            }
        } else {
            let keys: Vec<Key> = self.state.instances.keys().copied().collect();
            self.stranded_watch.suspects.clear();
            self.stranded_watch.held_children.clear();
            self.stranded_watch.release_parents = self
                .state
                .pending_call_releases_by_parent
                .keys()
                .map(|k| (*k, ReleaseScan::default()))
                .collect();
            self.stranded_watch.release_cursor = None;
            for key in keys {
                self.classify_one(key);
            }
            self.stranded_watch.dirty.clear();
            self.stranded_watch.primed = true;
        }
        self.stranded_watch.busy_elements.clear();
        self.stranded_watch.last_release_checks = self.scan_release_parents();
        self.stranded_watch.suspects.iter().copied().collect()
    }

    /// The indexed form of [`Engine::stranded_completion_command`] (#3216):
    /// the same decision, but over the refreshed suspect set instead of every
    /// resident instance, so the sweep's cost tracks stranded work rather
    /// than the backlog. Production hosts sweep through this.
    pub fn stranded_completion_command_indexed(&mut self) -> Option<crate::Command> {
        let suspects = self.stranded_suspects();
        let releases = std::mem::take(&mut self.stranded_watch.release_candidates);
        let (command, decided) = self.stranded_completion_command_from(&suspects, Some(&releases));
        self.stranded_watch.last_decided =
            decided.saturating_add(self.stranded_watch.last_release_checks);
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

    /// Parent pending-work scans the last [`Engine::stranded_suspects`]
    /// refresh made — a cost probe for the shared-parent tests.
    #[doc(hidden)]
    pub fn stranded_last_work_scans(&self) -> usize {
        self.stranded_watch.last_work_scans
    }

    /// Number of pending dirty marks — a probe for the leak tests.
    #[doc(hidden)]
    pub fn stranded_dirty_count(&self) -> usize {
        self.stranded_watch.dirty_len()
    }

    /// Completed children currently held by pending work on their parent's
    /// call token (#3244) — a probe for the cost tests.
    #[doc(hidden)]
    pub fn stranded_held_count(&self) -> usize {
        self.stranded_watch
            .held_children
            .values()
            .map(|c| c.len())
            .sum()
    }

    /// Size of the current suspect set — a probe for the leak tests.
    #[doc(hidden)]
    pub fn stranded_suspect_count(&self) -> usize {
        self.stranded_watch.suspects.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #3216 review: one parent with many blocked retained releases must be
    /// audited at the individual-release level — each sweep makes at most
    /// [`STRANDED_AUDIT_BUDGET`] counted checks, resumes where it stopped,
    /// and drops the parent after one full cycle finds nothing releasable.
    #[test]
    fn blocked_releases_on_one_parent_are_checked_in_bounded_counted_slices() {
        let releases = STRANDED_AUDIT_BUDGET * 3 + 7;
        let mut engine = Engine::new();
        engine.stranded_completion_command_indexed(); // prime
                                                      // A non-resident parent is never parked, so every release is blocked.
        let parent: Key = 1_000_000;
        engine.state.pending_call_releases_by_parent.insert(
            parent,
            (0..releases as Key).map(|i| 2_000_000 + i).collect(),
        );
        engine.stranded_watch.mark_release_parent(parent);
        let mut total = 0;
        let mut sweeps = 0;
        while engine.stranded_watch.release_parents.contains_key(&parent) {
            assert_eq!(engine.stranded_completion_command_indexed(), None);
            let decided = engine.stranded_last_decided();
            assert!(decided <= STRANDED_AUDIT_BUDGET, "sweep decided {decided}");
            assert!(decided > 0, "checks must be counted");
            total += decided;
            sweeps += 1;
            assert!(sweeps <= 4, "scan must make progress");
        }
        assert_eq!(total, releases, "each release checked exactly once");
        assert_eq!(engine.stranded_completion_command_indexed(), None);
        assert_eq!(engine.stranded_last_decided(), 0, "idle once drained");
    }

    /// #3216 review: a second suspect refresh before the indexed decision
    /// (the cold-storage prefetch path) must not drop the release candidates
    /// the first refresh found.
    #[test]
    fn repeated_refresh_keeps_earlier_release_candidates() {
        let mut engine = Engine::new();
        engine.stranded_completion_command_indexed(); // prime
        engine.stranded_watch.release_candidates.push((7, 8));
        engine.stranded_suspects();
        engine.stranded_suspects();
        assert_eq!(engine.stranded_watch.release_candidates, vec![(7, 8)]);
        engine.stranded_completion_command_indexed();
        assert!(
            engine.stranded_watch.release_candidates.is_empty(),
            "decision drains them"
        );
    }

    /// #3352 review: forgetting a parent (cold spill / eviction) must not
    /// drop its held children into no index; they are re-queued as dirty so
    /// the next sweep re-classifies them without waiting for the audit.
    #[test]
    fn forgetting_a_parent_requeues_its_held_children_as_dirty() {
        let mut watch = StrandedWatch::default();
        let (parent, a, b): (Key, Key, Key) = (1, 2, 3);
        watch
            .held_children
            .insert(parent, [a, b].into_iter().collect());
        watch.forget(parent, None);
        assert!(!watch.held_children.contains_key(&parent));
        assert!(watch.dirty.contains(&a) && watch.dirty.contains(&b));
    }

    /// #3352 review: the watch's per-refresh memo and the repair path's
    /// direct check must answer "owns pending work" identically for every
    /// job state and incident state — both derive from
    /// `pending_work_elements`, and this pins that.
    #[test]
    fn memo_and_direct_pending_work_agree_for_every_job_state() {
        use crate::command::Command;
        use crate::model::ProcessBuilder;
        use crate::state::JobState;
        let mut engine = Engine::new();
        let def = ProcessBuilder::new("p")
            .start_event("s")
            .service_task("t", "w")
            .end_event("e")
            .connect("s", "t")
            .connect("t", "e")
            .build()
            .unwrap();
        engine.apply_command(Command::DeployProcess(def)).unwrap();
        let parent = engine
            .apply_command(Command::CreateInstance {
                process_id: "p".to_string(),
                variables: Default::default(),
                tags: Vec::new(),
                business_id: None,
                process_definition_key: None,
                version: None,
            })
            .unwrap()
            .iter()
            .find_map(|e| match e {
                crate::event::Event::ProcessInstanceCreated { instance_key, .. } => {
                    Some(*instance_key)
                }
                _ => None,
            })
            .unwrap();
        let job_key = *engine.state.jobs_by_instance[&parent]
            .iter()
            .next()
            .unwrap();
        let eik = engine.state.jobs[&job_key].element_instance_key;
        // A completed "child" of `parent`, so the memo is filled for it.
        let child: Key = 9_999_999;
        let mut c = engine.state.instances[&parent].clone();
        c.key = child;
        c.state = ProcessInstanceState::Completed;
        c.parent_process_instance_key = Some(parent);
        c.parent_element_instance_key = Some(eik);
        engine.state.instances.insert(child, c);
        for (state, pending) in [
            (JobState::Created, true),
            (JobState::Activated, true),
            (JobState::Failed, true),
            (JobState::Completed, false),
        ] {
            engine.state.jobs.get_mut(&job_key).unwrap().state = state;
            engine.stranded_watch.busy_elements.clear();
            engine.memo_parent_work(child);
            let memo = engine.stranded_watch.busy_elements[&parent].contains(&eik);
            let direct = engine.element_owns_pending_work(parent, eik);
            assert_eq!(memo, direct, "{state:?}");
            assert_eq!(direct, pending, "{state:?}");
            let whole = engine.instance_owns_pending_work(&engine.state.instances[&parent]);
            assert_eq!(whole, pending, "{state:?}");
        }
        // A parent that no longer holds the child's call token is not
        // scanned at all (#3352 review).
        engine.stranded_watch.busy_elements.clear();
        engine.stranded_watch.last_work_scans = 0;
        engine
            .state
            .instances
            .get_mut(&child)
            .unwrap()
            .parent_element_instance_key = Some(eik + 424_242);
        engine.memo_parent_work(child);
        assert!(!engine.stranded_watch.busy_elements.contains_key(&parent));
        assert_eq!(engine.stranded_watch.last_work_scans, 0);
    }
}
