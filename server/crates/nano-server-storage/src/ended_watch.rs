//! Recent instance ends of a partition this node replicates but does not
//! project (#4716, ADR 0076 slice 1).
//!
//! An awaited completion reads the read model, which only a member with a
//! shard of the partition has. Once the preferred leader is gone, a voter
//! without a shard leads and answers such creates. The engine drops an ended
//! instance's variables at once (ADR 0012), so the journal hands them over here
//! as each Raft entry is applied. A bounded number of recent ends is kept,
//! because an auto-completing create ends before its caller knows the key.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};

use nanobpmn_engine_core::EndedInstance;
use nanobpmn_engine_core::{Key, Value};
use tokio::sync::oneshot;

/// Recent ends kept per partition.
const MAX_RECENT: usize = 512;
/// Approximate variable bytes kept per partition. The newest end is always
/// kept, whatever its size.
const MAX_RECENT_BYTES: u64 = 4 * 1024 * 1024;

/// How an instance ended.
#[derive(Clone, Debug, PartialEq)]
pub struct Ended {
    /// `true` when it completed, `false` when it was terminated.
    pub completed: bool,
    /// The final root variables; `None` when they are no longer known here.
    pub variables: Option<Arc<BTreeMap<String, Value>>>,
}

#[derive(Default)]
struct Inner {
    recent: VecDeque<(Key, Ended, u64)>,
    recent_bytes: u64,
    waiters: BTreeMap<Key, Vec<oneshot::Sender<Ended>>>,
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
            let bytes = ended.variables.as_ref().map_or(0, |vars| {
                vars.iter().fold(0u64, |sum, (name, value)| {
                    sum.saturating_add(name.len() as u64)
                        .saturating_add(value.approx_bytes())
                })
            });
            inner.recent_bytes = inner.recent_bytes.saturating_add(bytes);
            inner.recent.push_back((end.instance_key, ended, bytes));
            while inner.recent.len() > 1
                && (inner.recent.len() > MAX_RECENT || inner.recent_bytes > MAX_RECENT_BYTES)
            {
                if let Some((_, _, freed)) = inner.recent.pop_front() {
                    inner.recent_bytes = inner.recent_bytes.saturating_sub(freed);
                }
            }
        }
    }

    /// Watches `key`. `shell` is the outcome the engine's terminal shell shows,
    /// if it has one; it decides only when the end is no longer among the
    /// recent ones.
    pub(crate) fn watch(this: &Arc<Self>, key: Key, shell: Option<bool>) -> EndedWatch {
        let (tx, rx) = oneshot::channel();
        let mut inner = this.lock();
        let known = inner
            .recent
            .iter()
            .rev()
            .find(|(k, _, _)| *k == key)
            .map(|(_, ended, _)| ended.clone())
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
        }
    }
}

/// One caller's wait for the end of one instance. Dropping it deregisters it.
pub struct EndedWatch {
    ends: Arc<EndedInstances>,
    key: Key,
    rx: oneshot::Receiver<Ended>,
}

impl EndedWatch {
    /// The end, once it is applied here. `None` when it was already returned.
    /// Cancel-safe.
    pub async fn ended(&mut self) -> Option<Ended> {
        (&mut self.rx).await.ok()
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
        assert_eq!(ends.lock().recent.len(), MAX_RECENT);
        let big = usize::try_from(MAX_RECENT_BYTES).unwrap();
        ends.record(vec![end(3_000, big), end(3_001, big)]);
        let inner = ends.lock();
        let keys: Vec<Key> = inner.recent.iter().map(|(k, _, _)| *k).collect();
        assert_eq!(keys, vec![3_001], "the newest end always stays");
        assert_eq!(inner.recent_bytes, inner.recent[0].2);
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
        let events = journal
            .apply_synced(Command::create_instance_with(
                "auto",
                BTreeMap::from([("x".to_string(), Value::Int(1))]),
            ))
            .unwrap();
        let (_, commit) = journal.commit_raft_entry(index, String::new()).unwrap();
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
