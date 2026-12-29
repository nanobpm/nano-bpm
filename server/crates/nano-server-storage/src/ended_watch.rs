//! Recent instance ends of a partition this node replicates but does not
//! project (#4716, ADR 0076 slice 1).
//!
//! An awaited completion reads the read model, which only a member with a
//! shard of the partition has. Once the preferred leader is gone, a voter
//! without a shard leads and answers such creates. The engine drops an ended
//! instance's variables at once (ADR 0012), so the journal hands them over here
//! as each Raft entry is applied.
//!
//! An auto-completing create ends before its caller knows the key to watch, and
//! one Raft entry can end more instances than the bounded recent ends hold. So
//! an awaited create takes an [`EndsHold`] first: no end recorded under a hold
//! is dropped until the caller has registered its watch.
//!
//! A later caller (a client that reconnects) has no hold. Once the preferred
//! leader has projected an end, its read model answers for it, and only a few
//! recent ones are kept here. Until then this is the only place the variables
//! are, so an unprojected end is kept up to a much larger byte bound.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard};

use nanobpmn_engine_core::EndedInstance;
use nanobpmn_engine_core::{Key, Value};
use tokio::sync::oneshot;

/// Recent ends kept per partition once they are projected.
const MAX_RECENT: usize = 512;
/// Approximate bytes of ends kept per partition once they are projected. The
/// newest end is always kept, whatever its size.
const MAX_RECENT_BYTES: u64 = 4 * 1024 * 1024;
/// Approximate bytes of ends kept per partition while the oldest awaits
/// projection, so a long absence of the preferred leader cannot exhaust memory.
const MAX_UNPROJECTED_BYTES: u64 = 64 * 1024 * 1024;
/// Approximate bytes an end takes besides its variables.
const END_OVERHEAD: u64 = 256;
/// Approximate bytes an end takes per ancestor.
const ANCESTOR_BYTES: u64 = 32;

/// How an instance ended.
#[derive(Clone, Debug, PartialEq)]
pub struct Ended {
    /// `true` when it completed, `false` when it was terminated.
    pub completed: bool,
    /// The final root variables; `None` when they are no longer known here.
    pub variables: Option<Arc<BTreeMap<String, Value>>>,
}

struct Recent {
    key: Key,
    ancestors: Vec<Key>,
    ended: Ended,
    bytes: u64,
    /// The preferred leader's read model has it.
    projected: bool,
}

#[derive(Default)]
struct Inner {
    /// The recent ends by their position among all recorded ends.
    recent: BTreeMap<u64, Recent>,
    /// The position of each recent end.
    positions: BTreeMap<Key, u64>,
    /// `(ancestor, descendant)` of each recent end that has ancestors.
    descendants: BTreeSet<(Key, Key)>,
    recent_bytes: u64,
    /// The position of the next end.
    next: u64,
    /// Live holds by the position of the first end each protects.
    holds: BTreeMap<u64, usize>,
    waiters: BTreeMap<Key, Vec<oneshot::Sender<Ended>>>,
}

impl Inner {
    /// Drops the oldest ends over the bounds, up to the oldest live hold.
    fn trim(&mut self) {
        let held_from = self.holds.keys().next().copied().unwrap_or(u64::MAX);
        while self.recent.len() > 1 {
            let Some((&position, oldest)) = self.recent.first_key_value() else {
                return;
            };
            let over = if oldest.projected {
                self.recent.len() > MAX_RECENT || self.recent_bytes > MAX_RECENT_BYTES
            } else {
                self.recent_bytes > MAX_UNPROJECTED_BYTES
            };
            if !over || position >= held_from {
                return;
            }
            let key = oldest.key;
            self.remove(key);
        }
    }

    /// Removes the end of `key` and every index entry of it.
    fn remove(&mut self, key: Key) {
        let Some(gone) = self
            .positions
            .remove(&key)
            .and_then(|position| self.recent.remove(&position))
        else {
            return;
        };
        self.recent_bytes = self.recent_bytes.saturating_sub(gone.bytes);
        for ancestor in gone.ancestors {
            self.descendants.remove(&(ancestor, key));
        }
    }

    fn recent_mut(&mut self, key: Key) -> Option<&mut Recent> {
        self.recent.get_mut(self.positions.get(&key)?)
    }
}

/// The recent ends of one partition and the waiters for later ones.
#[derive(Default)]
pub struct EndedInstances {
    inner: Mutex<Inner>,
}

impl EndedInstances {
    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Records `ends` and wakes their waiters.
    pub(crate) fn record(&self, ends: Vec<EndedInstance>) {
        if ends.is_empty() {
            return;
        }
        let mut inner = self.lock();
        for end in ends {
            let ended = Ended {
                completed: end.completed,
                variables: end.variables,
            };
            for waiter in inner.waiters.remove(&end.instance_key).unwrap_or_default() {
                let _ = waiter.send(ended.clone());
            }
            let own = (end.ancestors.len() as u64)
                .saturating_mul(ANCESTOR_BYTES)
                .saturating_add(END_OVERHEAD);
            let bytes = ended.variables.as_ref().map_or(own, |vars| {
                vars.iter().fold(own, |sum, (name, value)| {
                    sum.saturating_add(name.len() as u64)
                        .saturating_add(value.approx_bytes())
                })
            });
            inner.remove(end.instance_key);
            inner.recent_bytes = inner.recent_bytes.saturating_add(bytes);
            let position = inner.next;
            inner.next = position.saturating_add(1);
            inner.positions.insert(end.instance_key, position);
            for ancestor in &end.ancestors {
                inner.descendants.insert((*ancestor, end.instance_key));
            }
            inner.recent.insert(
                position,
                Recent {
                    key: end.instance_key,
                    ancestors: end.ancestors,
                    ended,
                    bytes,
                    projected: false,
                },
            );
            inner.trim();
        }
    }

    /// The preferred leader's read model has the ends of `keys`.
    pub(crate) fn projected(&self, keys: &[Key]) {
        if keys.is_empty() {
            return;
        }
        let mut inner = self.lock();
        for key in keys {
            if let Some(end) = inner.recent_mut(*key) {
                end.projected = true;
            }
        }
        inner.trim();
    }

    /// The preferred leader's read model has every end recorded so far.
    pub(crate) fn all_projected(&self) {
        let mut inner = self.lock();
        for end in inner.recent.values_mut() {
            end.projected = true;
        }
        inner.trim();
    }

    /// The history of `root` was deleted: drops its end and those of the
    /// instances it called, held or not.
    pub(crate) fn forget(&self, root: Key) {
        let mut inner = self.lock();
        let mut seen = BTreeSet::new();
        let mut stack = vec![root];
        while let Some(key) = stack.pop() {
            if !seen.insert(key) {
                continue;
            }
            let below = inner.descendants.range((key, Key::MIN)..=(key, Key::MAX));
            stack.extend(below.map(|(_, descendant)| *descendant));
            inner.remove(key);
        }
    }

    /// The engine was replaced: drops the end of every instance it no longer
    /// has, as given by `resident`.
    pub(crate) fn retain(&self, resident: impl Fn(Key) -> bool) {
        let mut inner = self.lock();
        let gone: Vec<Key> = inner
            .positions
            .keys()
            .copied()
            .filter(|&key| !resident(key))
            .collect();
        for key in gone {
            inner.remove(key);
        }
    }

    /// Keeps every end recorded from now on until the hold is dropped. Take it
    /// before proposing an awaited create, drop it once the watch is registered.
    pub fn hold(this: &Arc<Self>) -> EndsHold {
        let mut inner = this.lock();
        let from = inner.next;
        *inner.holds.entry(from).or_default() += 1;
        drop(inner);
        EndsHold {
            ends: Arc::clone(this),
            from,
        }
    }

    /// Watches `key`. `shell` is the outcome the engine's terminal shell shows,
    /// if it has one; it decides only when the end is no longer among the
    /// recent ones.
    pub(crate) fn watch(this: &Arc<Self>, key: Key, shell: Option<bool>) -> EndedWatch {
        let (tx, rx) = oneshot::channel();
        let mut inner = this.lock();
        let known = inner
            .recent_mut(key)
            .map(|end| end.ended.clone())
            .or_else(|| {
                shell.map(|completed| Ended {
                    completed,
                    variables: None,
                })
            });
        match known {
            Some(ended) => {
                let _ = tx.send(ended);
            }
            None => inner.waiters.entry(key).or_default().push(tx),
        }
        drop(inner);
        EndedWatch {
            ends: Arc::clone(this),
            key,
            rx,
            resident: true,
        }
    }
}

/// Protects the ends recorded since it was taken from being dropped.
pub struct EndsHold {
    ends: Arc<EndedInstances>,
    from: u64,
}

impl Drop for EndsHold {
    fn drop(&mut self) {
        let mut inner = self.ends.lock();
        if let Some(count) = inner.holds.get_mut(&self.from) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                inner.holds.remove(&self.from);
            }
        }
        inner.trim();
    }
}

/// One caller's wait for the end of one instance. Dropping it deregisters it.
pub struct EndedWatch {
    ends: Arc<EndedInstances>,
    key: Key,
    rx: oneshot::Receiver<Ended>,
    /// Whether the engine held the instance when the watch was registered. If
    /// not, it is not applied here yet, or it ended and was retired.
    pub(crate) resident: bool,
}

impl EndedWatch {
    /// Whether the replica held the instance when this watch was registered.
    pub fn resident(&self) -> bool {
        self.resident
    }

    /// The end, once it is applied here. `None` when it was already returned.
    /// Cancel-safe.
    pub async fn ended(&mut self) -> Option<Ended> {
        // A oneshot panics when it is polled again after its value.
        if self.rx.is_terminated() {
            return None;
        }
        (&mut self.rx).await.ok()
    }

    /// This watch in place of `earlier`, which was registered before it for the
    /// same instance. An end already delivered to `earlier` carries over: it
    /// may no longer be among the recent ends, so this watch may not know it.
    #[must_use]
    pub fn succeeding(mut self, earlier: Option<Self>) -> Self {
        if let Some(ended) = earlier.and_then(|mut e| e.rx.try_recv().ok()) {
            let (tx, rx) = oneshot::channel();
            let _ = tx.send(ended);
            self.rx = rx;
        }
        self
    }
}

impl Drop for EndedWatch {
    fn drop(&mut self) {
        self.rx.close();
        let mut inner = self.ends.lock();
        if let Some(waiters) = inner.waiters.get_mut(&self.key) {
            waiters.retain(|w| !w.is_closed());
            if waiters.is_empty() {
                inner.waiters.remove(&self.key);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use nanobpmn_engine_core::{Command, ProcessBuilder};

    use super::*;
    use crate::journal::Journal;

    fn end(key: Key, payload: usize) -> EndedInstance {
        EndedInstance {
            instance_key: key,
            ancestors: Vec::new(),
            completed: true,
            variables: Some(Arc::new(BTreeMap::from([(
                "v".to_string(),
                Value::Str("x".repeat(payload)),
            )]))),
        }
    }

    #[tokio::test]
    async fn a_watch_sees_an_end_before_and_after_it_was_registered() {
        let ends = Arc::new(EndedInstances::default());
        let mut early = EndedInstances::watch(&ends, 7, None);
        ends.record(vec![end(7, 1)]);
        let mut late = EndedInstances::watch(&ends, 7, Some(true));
        for watch in [&mut early, &mut late] {
            let got = watch.ended().await.unwrap();
            assert!(got.completed);
            assert_eq!(got.variables, end(7, 1).variables);
        }
        assert!(ends.lock().waiters.is_empty());
    }

    #[tokio::test]
    async fn a_forgotten_end_is_known_only_by_its_shell() {
        let ends = Arc::new(EndedInstances::default());
        let mut watch = EndedInstances::watch(&ends, 7, Some(false));
        let got = watch.ended().await.unwrap();
        assert_eq!((got.completed, got.variables), (false, None));
        assert_eq!(watch.ended().await, None, "returned once");
    }

    #[test]
    fn a_dropped_watch_is_deregistered() {
        let ends = Arc::new(EndedInstances::default());
        let kept = EndedInstances::watch(&ends, 7, None);
        drop(EndedInstances::watch(&ends, 7, None));
        assert_eq!(ends.lock().waiters[&7].len(), 1);
        drop(kept);
        assert!(ends.lock().waiters.is_empty());
    }

    #[test]
    fn recent_ends_are_bounded_by_count_and_bytes() {
        let ends = EndedInstances::default();
        ends.record((0..2_000).map(|k| end(k, 1)).collect());
        assert_eq!(ends.lock().recent.len(), 2_000, "none is projected yet");
        ends.projected(&(0..2_000).collect::<Vec<_>>());
        assert_eq!(ends.lock().recent.len(), MAX_RECENT);
        let big = usize::try_from(MAX_RECENT_BYTES).unwrap();
        ends.record(vec![end(3_000, big), end(3_001, big)]);
        ends.projected(&[3_000, 3_001]);
        let inner = ends.lock();
        let keys: Vec<Key> = inner.recent.values().map(|end| end.key).collect();
        assert_eq!(keys, vec![3_001], "the newest end always stays");
        assert_eq!(inner.recent_bytes, inner.recent[&2_001].bytes);
        assert_eq!(inner.positions.len(), 1);
    }

    #[test]
    fn unprojected_ends_are_bounded_by_bytes() {
        let ends = EndedInstances::default();
        let big = usize::try_from(MAX_RECENT_BYTES).unwrap();
        ends.record((0..40).map(|k| end(k, big)).collect());
        let inner = ends.lock();
        assert!(inner.recent_bytes <= MAX_UNPROJECTED_BYTES);
        assert_eq!(inner.recent.len(), 15);
        assert_eq!(inner.positions.keys().last(), Some(&39));
    }

    /// #4716 review: a client that reconnects after many later completions
    /// still gets the variables, until the preferred leader can answer.
    #[tokio::test]
    async fn an_end_is_kept_until_it_is_projected() {
        let mut journal = auto_completing();
        let first = create_in_entry(&mut journal, 1);
        let later = u64::try_from(MAX_RECENT).unwrap() + 10;
        for index in 2..2 + later {
            create_in_entry(&mut journal, index);
        }
        let got = journal.watch_ended(first).ended().await.unwrap();
        assert_eq!(got.variables.expect("kept")["x"], Value::Int(1));

        journal.retire_projected(Some(1 + later), 0, usize::MAX);
        let watch = journal.watch_ended(first);
        assert!(!watch.resident());
        assert_eq!(journal.ended_instances().lock().recent.len(), MAX_RECENT);
    }

    #[tokio::test]
    async fn a_held_end_outlives_the_bounds_until_the_hold_is_dropped() {
        let ends = Arc::new(EndedInstances::default());
        ends.record((0..100).map(|k| end(k, 1)).collect());
        let first = EndedInstances::hold(&ends);
        let second = EndedInstances::hold(&ends);
        let count = Key::try_from(MAX_RECENT).unwrap() * 3;
        ends.record((1_000..1_000 + count).map(|k| end(k, 1)).collect());
        ends.all_projected();
        drop(first);
        assert_eq!(ends.lock().recent.len(), MAX_RECENT * 3);
        let mut watch = EndedInstances::watch(&ends, 1_000, Some(true));
        drop(second);
        assert_eq!(ends.lock().recent.len(), MAX_RECENT);
        assert!(ends.lock().holds.is_empty());
        assert_eq!(watch.ended().await.unwrap().variables, end(0, 1).variables);

        // The byte bound does not drop a held end either.
        let hold = EndedInstances::hold(&ends);
        let big = usize::try_from(MAX_RECENT_BYTES).unwrap();
        ends.record((5_000..5_003).map(|k| end(k, big)).collect());
        ends.all_projected();
        assert_eq!(ends.lock().recent.len(), 3);
        drop(hold);
        assert_eq!(ends.lock().recent.len(), 1);
    }

    #[tokio::test]
    async fn a_new_watch_takes_over_an_end_already_delivered_to_the_old_one() {
        let ends = Arc::new(EndedInstances::default());
        let old = EndedInstances::watch(&ends, 7, None);
        ends.record(vec![end(7, 1)]);
        // The end leaves the recent ones before the watch is renewed.
        let count = Key::try_from(MAX_RECENT).unwrap();
        ends.record((1_000..1_000 + count).map(|k| end(k, 1)).collect());
        ends.all_projected();
        let mut new = EndedInstances::watch(&ends, 7, Some(true)).succeeding(Some(old));
        assert_eq!(new.ended().await.unwrap().variables, end(7, 1).variables);

        // An old watch without a result leaves the new one waiting.
        let old = EndedInstances::watch(&ends, 8, None);
        let mut new = EndedInstances::watch(&ends, 8, None).succeeding(Some(old));
        ends.record(vec![end(8, 2)]);
        assert_eq!(new.ended().await.unwrap().variables, end(8, 2).variables);
        drop(new);
        assert!(ends.lock().waiters.is_empty());
    }

    /// One Raft entry may end more awaited creates than the bounds keep, and
    /// the callers learn their keys only after the whole entry is applied.
    #[tokio::test]
    async fn every_awaited_create_of_a_full_raft_entry_gets_its_variables() {
        let mut journal = auto_completing();
        let hold = EndedInstances::hold(journal.ended_instances());
        journal.begin_raft_entry();
        let keys: Vec<Key> = (0..1_024)
            .map(|x| {
                journal
                    .apply_synced(Command::create_instance_with(
                        "auto",
                        BTreeMap::from([("x".to_string(), Value::Int(x))]),
                    ))
                    .unwrap()
                    .iter()
                    .find_map(nanobpmn_engine_core::Event::terminal_instance_key)
                    .unwrap()
            })
            .collect();
        let (_, commit) = journal.commit_raft_entry(1, String::new()).unwrap();
        commit.blocking_wait();
        for (x, key) in (0..).zip(keys) {
            let got = journal.watch_ended(key).ended().await.unwrap();
            assert_eq!(got.variables.expect("kept")["x"], Value::Int(x));
        }
        drop(hold);
    }

    fn known(journal: &Journal, key: Key) -> bool {
        let mut watch = journal.watch_ended(key);
        watch.rx.try_recv().is_ok()
    }

    fn apply_in_entry(journal: &mut Journal, index: u64, commands: Vec<Command>) {
        journal.begin_raft_entry();
        for command in commands {
            let _ = journal.apply_command_at(command, 0).unwrap();
        }
        let (_, commit) = journal.commit_raft_entry(index, String::new()).unwrap();
        commit.blocking_wait();
    }

    /// #4716 review: a deleted instance's variables must not be answered from
    /// the recent ends, even while they are held.
    #[test]
    fn a_deleted_history_is_forgotten() {
        let mut journal = auto_completing();
        let deleted = create_in_entry(&mut journal, 1);
        let kept = create_in_entry(&mut journal, 2);
        let _hold = EndedInstances::hold(journal.ended_instances());
        let held = create_in_entry(&mut journal, 3);
        assert!(known(&journal, deleted) && known(&journal, held));
        let delete = |instance_key| Command::DeleteProcessInstanceHistory { instance_key };
        apply_in_entry(&mut journal, 4, vec![delete(deleted), delete(held)]);
        assert!(!known(&journal, deleted));
        assert!(!known(&journal, held));
        assert!(known(&journal, kept));
        let ends = Arc::clone(journal.ended_instances());
        let inner = ends.lock();
        assert_eq!(inner.recent.len(), 1);
        assert_eq!(inner.recent_bytes, inner.recent[&1].bytes);
    }

    /// Cancelling a caller ends it before the instances it called, so its own
    /// end can leave the recent ones first. Deleting it still deletes theirs.
    #[test]
    fn a_deleted_history_takes_the_called_instances_along() {
        let caller = |id: &str, callee: &str| {
            ProcessBuilder::new(id)
                .start_event("s")
                .call_activity("c", callee)
                .end_event("e")
                .connect("s", "c")
                .connect("c", "e")
                .build()
                .unwrap()
        };
        let parked = ProcessBuilder::new("leaf")
            .start_event("s")
            .service_task("t", "work")
            .end_event("e")
            .connect("s", "t")
            .connect("t", "e")
            .build()
            .unwrap();
        for forget_callers in [false, true] {
            let mut journal = auto_completing();
            for process in [parked.clone(), caller("mid", "leaf"), caller("top", "mid")] {
                journal
                    .apply_synced(Command::DeployProcess(process))
                    .unwrap();
            }
            apply_in_entry(&mut journal, 1, vec![Command::create_instance("top")]);
            let tree: Vec<Key> = journal.engine().state().instances.keys().copied().collect();
            assert_eq!(tree.len(), 3);
            let top = tree[0];
            let cancel = Command::cancel_instance(top);
            apply_in_entry(&mut journal, 2, vec![cancel]);
            assert!(tree.iter().all(|&key| known(&journal, key)));
            if forget_callers {
                let mut inner = journal.ended_instances().lock();
                inner.remove(tree[0]);
                inner.remove(tree[1]);
            }
            let delete = Command::DeleteProcessInstanceHistory { instance_key: top };
            apply_in_entry(&mut journal, 3, vec![delete]);
            assert!(!tree.iter().any(|&key| known(&journal, key)));
            let inner = journal.ended_instances().lock();
            assert!(inner.recent.is_empty() && inner.descendants.is_empty());
            assert_eq!(inner.recent_bytes, 0);
        }
    }

    /// A snapshot can cover the entry that deleted an instance, which this
    /// replica then never applies.
    #[test]
    fn a_replaced_engine_forgets_the_ends_it_does_not_hold() {
        let mut journal = auto_completing();
        let deleted = create_in_entry(&mut journal, 1);
        let kept = create_in_entry(&mut journal, 2);
        let before = journal.engine().snapshot();
        let delete = Command::DeleteProcessInstanceHistory {
            instance_key: deleted,
        };
        let mut ahead = nanobpmn_engine_core::Engine::from_snapshot(before);
        ahead.apply_command(delete).unwrap();
        journal
            .restore_engine_from_snapshot(ahead.snapshot())
            .unwrap();
        assert!(!known(&journal, deleted));
        assert!(known(&journal, kept));
        let ends = journal.ended_instances().lock();
        assert_eq!(ends.positions.len(), 1);
    }

    fn auto_completing() -> Journal {
        let mut journal = Journal::in_memory();
        let process = ProcessBuilder::new("auto")
            .start_event("s")
            .end_event("e")
            .connect("s", "e")
            .build()
            .unwrap();
        journal
            .apply_synced(Command::DeployProcess(process))
            .unwrap();
        journal
    }

    fn create_in_entry(journal: &mut Journal, index: u64) -> Key {
        journal.begin_raft_entry();
        let command = Command::create_instance_with(
            "auto",
            BTreeMap::from([("x".to_string(), Value::Int(1))]),
        );
        let _ = journal.apply_command_at(command, 0).unwrap();
        let (events, commit) = journal.commit_raft_entry(index, String::new()).unwrap();
        commit.blocking_wait();
        events
            .iter()
            .find_map(nanobpmn_engine_core::Event::terminal_instance_key)
            .expect("the instance ends in the entry that creates it")
    }

    #[tokio::test]
    async fn a_raft_entry_hands_over_the_final_variables_unless_projected() {
        let mut journal = auto_completing();
        let key = create_in_entry(&mut journal, 1);
        let got = journal.watch_ended(key).ended().await.unwrap();
        assert!(got.completed);
        assert_eq!(got.variables.unwrap()["x"], Value::Int(1));

        // A projected partition is answered by its read model: nothing kept.
        let (tx, _rx) = std::sync::mpsc::channel();
        journal.set_exporter(tx, Arc::default());
        let key = create_in_entry(&mut journal, 2);
        assert_eq!(
            journal.watch_ended(key).ended().await.unwrap().variables,
            None
        );
    }
}
