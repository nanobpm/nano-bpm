//! Per-command bookkeeping that keeps the drained-sub-process sweep
//! (`Engine::complete_drained_subprocesses`) proportional to what a window
//! changed, not to the size of the instance it touched (#3075).
//!
//! A byte-bounded signal broadcast (#2584) and a `TriggerTimers` batch
//! (#1712) drain their recipients one at a time and sweep after each one,
//! with the sweep window (`Engine::sweep_from`) advanced to the recipient's
//! first event. Restricting the sweep to the instances touched in the window
//! is not enough when every recipient lives in ONE instance (say 10k
//! multi-instance children each waiting on the signal): every sweep then
//! walked the instance's whole `active` map, and for each sub-process in it
//! scanned the whole `scopes` map for a remaining child — `O(N^2)` per
//! recipient, `O(N^3)` per broadcast, on the partition apply thread.
//!
//! [`DrainWatch`] records, as events are emitted, which element instances a
//! window could have drained: the enclosing scope of every element instance
//! that left its scope, and every element instance that (re-)registered a
//! token. A window's sweep visits only those candidates. A live child count
//! per scope, maintained incrementally for the one instance being swept,
//! answers "has this scope a child left?" without scanning `scopes`.
//!
//! Any scope change the watch cannot attribute to one element instance (a
//! join reset dropping parked keys, an instance teardown clearing every
//! scope) marks the instance untracked for the window, and the sweep falls
//! back to the full scan for it: the watch is an accelerator, never a second
//! source of truth. Debug builds cross-check every targeted sweep against
//! the full scan.

use std::collections::{BTreeMap, BTreeSet};

use crate::event::Event;
use crate::state::Key;

/// The live child count of every scope of one instance: the inverse of
/// `ProcessInstance::scopes` (child → enclosing scope), as a count.
#[derive(Debug, Default)]
pub(super) struct ScopeChildren {
    counts: BTreeMap<Key, usize>,
    /// `scopes.len()` these counts were last kept in step with: a cheap
    /// guard against a scope change the watch never observed.
    len: usize,
    /// Read since the last command started; unread counts are dropped at
    /// the next command so the cache stays bounded by what commands touch
    /// and by the pending scope teardowns (see [`DrainWatch::reset`]).
    used: bool,
}

impl ScopeChildren {
    /// Builds the counts from an instance's `scopes` map.
    pub(super) fn build(scopes: &BTreeMap<Key, Key>) -> Self {
        let mut counts: BTreeMap<Key, usize> = BTreeMap::new();
        for parent in scopes.values() {
            #[cfg(test)]
            note_drain_sweep_visit();
            let count = counts.entry(*parent).or_insert(0);
            *count = count.saturating_add(1);
        }
        Self {
            counts,
            len: scopes.len(),
            used: false,
        }
    }

    /// Whether `scope` still encloses a live child element instance.
    pub(super) fn has_child(&self, scope: Key) -> bool {
        self.counts.get(&scope).is_some_and(|c| *c > 0)
    }

    fn moved(&mut self, from: Option<Key>, to: Option<Key>) {
        if from == to {
            return;
        }
        if let Some(from) = from {
            if let Some(count) = self.counts.get_mut(&from) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    self.counts.remove(&from);
                }
            }
        }
        if let Some(to) = to {
            let count = self.counts.entry(to).or_insert(0);
            *count = count.saturating_add(1);
        }
    }
}

/// What one emitted event did to its instance's `scopes` map, observed
/// around `state::apply` by `Engine::emit`.
pub(super) struct ScopeObservation {
    pub(super) instance_key: Key,
    /// The element instance whose own scope entry the event addresses, with
    /// that entry before and after the event — `None` for an event that
    /// addresses no single element instance's scope.
    pub(super) element: Option<(Key, Option<Key>, Option<Key>)>,
    /// `scopes.len()` before and after the event.
    pub(super) len_before: usize,
    pub(super) len_after: usize,
}

/// The element instance whose `scopes` entry `event` may insert or remove,
/// for the events whose appliers touch `scopes` one key at a time.
pub(super) fn scope_entry_key(event: &Event) -> Option<(Key, Key)> {
    match event {
        Event::ElementActivating {
            instance_key,
            element_instance_key,
            ..
        }
        | Event::ElementActivated {
            instance_key,
            element_instance_key,
            ..
        }
        | Event::ElementCompleted {
            instance_key,
            element_instance_key,
            ..
        }
        | Event::ElementTerminated {
            instance_key,
            element_instance_key,
            ..
        }
        | Event::ParallelJoinOpened {
            instance_key,
            element_instance_key,
            ..
        } => Some((*instance_key, *element_instance_key)),
        _ => None,
    }
}

/// Per-command scratch: drain candidates of the current sweep window, plus
/// the child counts of the instance last swept.
#[derive(Debug, Default)]
pub(super) struct DrainWatch {
    /// `(instance, element instance)` pairs the current window may have
    /// drained (or re-armed): candidates for the targeted sweep.
    candidates: BTreeSet<(Key, Key)>,
    /// Instances whose scopes changed in the current window in a way the
    /// watch cannot attribute: their sweep falls back to the full scan.
    untracked: BTreeSet<Key>,
    /// Whether the current window starts at a fixpoint boundary (a
    /// broadcast recipient, a timer fire), so its candidates are complete.
    bounded: bool,
    /// Child counts per instance, kept exact across windows and commands by
    /// [`Self::observe`]; dropped whenever an instance's scopes change
    /// untracked, and when a command leaves them unread.
    children: BTreeMap<Key, ScopeChildren>,
    /// Instances whose kept child counts [`Self::reset`] decides on: those
    /// read lately and those a scope teardown stopped holding. The counts a
    /// pending teardown holds are not listed, so a command does not pay for
    /// the teardowns pending in other instances (#4799).
    recheck: BTreeSet<Key>,
    /// Whether the last command drained to a fixpoint and nothing has
    /// changed state outside `Engine::emit` since (#3562). The next command
    /// then starts with a bounded window: only what it touches can newly
    /// drain, so its first sweep visits its candidates instead of every
    /// active element of each touched instance (which made draining `n`
    /// concurrent ad-hoc tools `O(n²)`). `false` on a fresh engine, after a
    /// replay or a direct state mutation, and after a command that did not
    /// reach its fixpoint (rejected midway, paused by the debugger).
    settled: bool,
    /// Ad-hoc containers hosting an event sub-process, as `(instance,
    /// container)`, that earlier windows of this command may have drained and
    /// the sweep has not looked at yet (#4717): it completes one per pass.
    parked_hosts: BTreeSet<(Key, Key)>,
    /// The log length up to which this command's events are swept, apart from
    /// [`Self::parked_hosts`]: later passes read the log from here.
    swept_to: usize,
}

impl DrainWatch {
    /// Forgets everything: a new command starts.
    /// The child counts read by the previous command survive (they describe
    /// state, which only [`Self::observe`]d events change between commands;
    /// see [`Self::forget_counts`]), so a `ContinueFanout` chain reuses them.
    /// So do the counts of an instance `chunked` holds for (#4799): a scope
    /// teardown is pending in it, and the continuations that only wait for
    /// one another between its chunks read no counts.
    pub(super) fn reset(&mut self, chunked: impl Fn(Key) -> bool) {
        self.candidates.clear();
        self.untracked.clear();
        self.bounded = std::mem::take(&mut self.settled);
        self.parked_hosts.clear();
        self.swept_to = 0;
        let children = &mut self.children;
        self.recheck.retain(|instance| {
            #[cfg(test)]
            super::scope_plan::count_cache_visit();
            let Some(counts) = children.get_mut(instance) else {
                return false;
            };
            if std::mem::take(&mut counts.used) {
                return true;
            }
            if !chunked(*instance) {
                children.remove(instance);
            }
            false
        });
    }

    /// A scope teardown of `instance_key` is being cleared: its counts are
    /// no longer held by it, so the next [`Self::reset`] decides on them.
    pub(super) fn release_counts(&mut self, instance_key: Key) {
        self.recheck.insert(instance_key);
    }

    /// Every kept count is either held by a pending teardown (`chunked`) or
    /// up for a decision, so none can leak.
    #[cfg(test)]
    pub(super) fn assert_no_count_leaks(&self, chunked: impl Fn(Key) -> bool) {
        for instance in self.children.keys() {
            assert!(
                self.recheck.contains(instance) || chunked(*instance),
                "the child counts of {instance} leaked"
            );
        }
    }

    /// Drops every kept child count: state changed outside `Engine::emit`
    /// (replay, a test's direct `state_mut`).
    pub(super) fn forget_counts(&mut self) {
        self.children.clear();
        self.recheck.clear();
        self.settled = false;
    }

    /// A new sweep window starts (everything before it is at a fixpoint).
    /// The child counts stay: they describe state, not the window.
    pub(super) fn new_window(&mut self) {
        self.candidates.clear();
        self.untracked.clear();
        self.bounded = true;
    }

    /// Keeps `hosts` for later passes and starts a new window at `swept_to`:
    /// apart from the parked hosts, the sweep found nothing left to complete.
    /// Without any parked host the window stays as it is.
    pub(super) fn park_hosts(
        &mut self,
        hosts: impl IntoIterator<Item = (Key, Key)>,
        swept_to: usize,
    ) {
        self.parked_hosts.extend(hosts);
        if self.parked_hosts.is_empty() {
            return;
        }
        self.swept_to = swept_to;
        self.new_window();
    }

    /// Takes the next parked host, in key order.
    pub(super) fn next_parked_host(&mut self) -> Option<(Key, Key)> {
        self.parked_hosts.pop_first()
    }

    /// The log length up to which this command's events are swept.
    pub(super) fn swept_to(&self) -> usize {
        self.swept_to
    }

    /// The current command drained to its fixpoint: the next one may start
    /// with a bounded window (see [`Self::settled`]).
    pub(super) fn settle(&mut self) {
        self.settled = true;
    }

    /// Whether the current window starts at a fixpoint boundary.
    pub(super) fn bounded(&self) -> bool {
        self.bounded
    }

    /// Records what one emitted event did to its instance's scopes.
    pub(super) fn observe(&mut self, observed: ScopeObservation) {
        let ScopeObservation {
            instance_key,
            element,
            len_before,
            len_after,
        } = observed;
        match element {
            Some((element_instance_key, before, after)) => {
                // The element instance itself (a sub-process that activated
                // or re-registered) and the scope it left are candidates.
                self.candidates.insert((instance_key, element_instance_key));
                if let Some(parent) = before {
                    self.candidates.insert((instance_key, parent));
                }
                let expected = len_before
                    .saturating_sub(usize::from(before.is_some()))
                    .saturating_add(usize::from(after.is_some()));
                if expected != len_after {
                    return self.lose_track(instance_key);
                }
                if let Some(children) = self.children.get_mut(&instance_key) {
                    children.moved(before, after);
                    children.len = len_after;
                }
            }
            None => {
                if len_before != len_after {
                    self.lose_track(instance_key);
                }
            }
        }
    }

    /// Marks `element_instance_key` of `instance_key` as a drain candidate
    /// of the current window: a change the scope observation cannot see
    /// (an incident resolved, a job settled on it) may have drained it.
    pub(super) fn note(&mut self, instance_key: Key, element_instance_key: Key) {
        self.candidates.insert((instance_key, element_instance_key));
    }

    /// Forces the full-scan fallback for `instance_key` in the current
    /// window: a change drained scopes the watch never saw (a resume after
    /// sweeps skipped the suspended instance).
    pub(super) fn untrack(&mut self, instance_key: Key) {
        self.untracked.insert(instance_key);
    }

    fn lose_track(&mut self, instance_key: Key) {
        self.untracked.insert(instance_key);
        self.children.remove(&instance_key);
    }

    /// Whether the window's candidates for `instance_key` are complete, so
    /// the sweep may visit only them.
    pub(super) fn tracks(&self, instance_key: Key) -> bool {
        !self.untracked.contains(&instance_key)
    }

    /// The window's candidate element instances of `instance_key`, in key
    /// order.
    pub(super) fn candidates_of(&self, instance_key: Key) -> Vec<Key> {
        self.candidates
            .range((instance_key, Key::MIN)..=(instance_key, Key::MAX))
            .map(|(_, eik)| *eik)
            .collect()
    }

    /// The child counts of `instance_key`: the kept ones, unless absent or
    /// out of step with `scopes`, in which case they are rebuilt from it.
    pub(super) fn children_of(
        &mut self,
        instance_key: Key,
        scopes: &BTreeMap<Key, Key>,
    ) -> &ScopeChildren {
        let children = self
            .children
            .entry(instance_key)
            .or_insert_with(|| ScopeChildren::build(scopes));
        if children.len != scopes.len() {
            *children = ScopeChildren::build(scopes);
        }
        children.used = true;
        self.recheck.insert(instance_key);
        children
    }
}

#[cfg(test)]
thread_local! {
    static DRAIN_SWEEP_VISITS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Zeroes the [`DRAIN_SWEEP_VISITS`] probe before the measured command.
#[cfg(all(test, feature = "serde"))]
pub(crate) fn reset_drain_sweep_visits() {
    DRAIN_SWEEP_VISITS.with(|c| c.set(0));
}

/// Reads the [`DRAIN_SWEEP_VISITS`] probe: element instances the drained
/// sub-process sweep considered, plus scope entries read to count children.
#[cfg(all(test, feature = "serde"))]
pub(crate) fn drain_sweep_visits() -> u64 {
    DRAIN_SWEEP_VISITS.with(std::cell::Cell::get)
}

/// Records one element instance (or scope entry) the sweep read.
#[cfg(test)]
pub(crate) fn note_drain_sweep_visit() {
    DRAIN_SWEEP_VISITS.with(|c| c.set(c.get().saturating_add(1)));
}

impl super::Engine {
    /// The scope state `event` is about to change, read before
    /// `state::apply` (see [`DrainWatch::observe`]).
    pub(super) fn scope_watch_before(&self, event: &Event) -> Option<ScopeObservation> {
        let instance_key = event.instance_key()?;
        let scopes = self.state.instances.get(&instance_key).map(|i| &i.scopes);
        let len_before = scopes.map_or(0, BTreeMap::len);
        let element = scope_entry_key(event)
            .map(|(_, eik)| (eik, scopes.and_then(|s| s.get(&eik)).copied(), None));
        Some(ScopeObservation {
            instance_key,
            element,
            len_before,
            len_after: len_before,
        })
    }

    /// Completes `before` with the scope state after `state::apply` and
    /// records it.
    pub(super) fn scope_watch_after(&mut self, mut observed: ScopeObservation) {
        let scopes = self
            .state
            .instances
            .get(&observed.instance_key)
            .map(|i| &i.scopes);
        observed.len_after = scopes.map_or(0, BTreeMap::len);
        if let Some((eik, _, after)) = observed.element.as_mut() {
            *after = scopes.and_then(|s| s.get(eik)).copied();
        }
        self.drain_watch.observe(observed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn obs(
        element: Option<(Key, Option<Key>, Option<Key>)>,
        before: usize,
        after: usize,
    ) -> ScopeObservation {
        ScopeObservation {
            instance_key: 1,
            element,
            len_before: before,
            len_after: after,
        }
    }

    #[test]
    fn child_counts_follow_tracked_moves() {
        let scopes: BTreeMap<Key, Key> = [(10, 5), (11, 5), (12, 6)].into();
        let mut watch = DrainWatch::default();
        assert!(watch.children_of(1, &scopes).has_child(5));
        // 10 leaves scope 5, 11 leaves scope 5: 5 has drained.
        watch.observe(obs(Some((10, Some(5), None)), 3, 2));
        watch.observe(obs(Some((11, Some(5), None)), 2, 1));
        assert!(watch.tracks(1));
        assert_eq!(watch.candidates_of(1), vec![5, 10, 11]);
        let after: BTreeMap<Key, Key> = [(12, 6)].into();
        let children = watch.children_of(1, &after);
        assert!(!children.has_child(5));
        assert!(children.has_child(6));
    }

    #[test]
    fn an_unattributed_scope_change_falls_back_to_the_full_scan() {
        let scopes: BTreeMap<Key, Key> = [(10, 5)].into();
        let mut watch = DrainWatch::default();
        let _ = watch.children_of(1, &scopes);
        watch.observe(obs(None, 1, 0));
        assert!(!watch.tracks(1));
        // The kept counts were dropped: the next build reads the new scopes.
        assert!(!watch.children_of(1, &BTreeMap::new()).has_child(5));
        watch.new_window();
        assert!(watch.tracks(1));
    }

    #[test]
    fn a_mismatched_length_change_loses_track() {
        let mut watch = DrainWatch::default();
        // Claims to remove one entry, but the map lost two.
        watch.observe(obs(Some((10, Some(5), None)), 3, 1));
        assert!(!watch.tracks(1));
    }
}
