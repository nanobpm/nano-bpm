//! Derived element-instance → runtime-resource index (#3349).
//!
//! Every element completion disarms the boundary events and event
//! sub-process triggers resting on its element instance, and looks up the
//! job parked on it. Answering those from the global resource maps cost
//! `O(total resources)` per completion, so a broadcast to N recipients was
//! `O(N²)`. This index keys every job, timer and message / signal /
//! conditional subscription record by its `element_instance_key` (regardless
//! of the record's state — liveness is filtered on read, so state transitions
//! never touch it). It changes only when a record is inserted or removed: the
//! `State::put_*` writers and [`State::forget_element_resources`] are its sole
//! maintainers, and [`State::derive_element_resource_index`] is the single
//! derivation shared by the snapshot-restore rebuild and the test-build drift
//! assertion.

use std::collections::BTreeSet;

use super::types::{
    ConditionalSubscription, Job, Key, MessageSubscription, SignalSubscription, State, Timer,
};

/// `(element_instance_key, instance_key, record key)` triples per resource
/// map. The process-instance key sits second so a lookup on a scope key that
/// is shared across instances (every process root uses scope key `0`) can be
/// narrowed to one instance instead of reading a partition-wide bucket.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ElementResourceIndex {
    pub jobs: BTreeSet<(Key, Key, Key)>,
    pub timers: BTreeSet<(Key, Key, Key)>,
    pub message_subscriptions: BTreeSet<(Key, Key, Key)>,
    pub signal_subscriptions: BTreeSet<(Key, Key, Key)>,
    pub conditional_subscriptions: BTreeSet<(Key, Key, Key)>,
}

/// A resource record indexed by the element instance it rests on.
pub trait ElementOwned {
    fn record_key(&self) -> Key;
    fn owner_element(&self) -> Key;
    fn owner_instance(&self) -> Key;
}

macro_rules! element_owned {
    ($($t:ty),*) => {$(
        impl ElementOwned for $t {
            fn record_key(&self) -> Key {
                self.key
            }
            fn owner_element(&self) -> Key {
                self.element_instance_key
            }
            fn owner_instance(&self) -> Key {
                self.instance_key
            }
        }
    )*};
}
element_owned!(
    Job,
    Timer,
    MessageSubscription,
    SignalSubscription,
    ConditionalSubscription
);

fn pair<V: ElementOwned>(v: &V) -> (Key, Key, Key) {
    (v.owner_element(), v.owner_instance(), v.record_key())
}

/// The records of `map` resting on `eik` (any instance), ordered by
/// `(instance_key, record key)`.
pub fn records_on<'a, V>(
    map: &'a crate::shared_map::SharedMap<Key, V>,
    index: &'a BTreeSet<(Key, Key, Key)>,
    eik: Key,
) -> impl Iterator<Item = &'a V> + 'a {
    index
        .range((eik, Key::MIN, Key::MIN)..=(eik, Key::MAX, Key::MAX))
        .filter_map(move |&(_, _, key)| map.get(&key))
}

/// The records of `map` resting on `eik` within process instance `ik`, in
/// ascending record-key order. Use this whenever the scope key may be shared
/// across instances (the root scope key `0`).
pub fn records_on_in<'a, V>(
    map: &'a crate::shared_map::SharedMap<Key, V>,
    index: &'a BTreeSet<(Key, Key, Key)>,
    ik: Key,
    eik: Key,
) -> impl Iterator<Item = &'a V> + 'a {
    index
        .range((eik, ik, Key::MIN)..=(eik, ik, Key::MAX))
        .filter_map(move |&(_, _, key)| map.get(&key))
}

fn put<V: ElementOwned + Clone>(
    map: &mut crate::shared_map::SharedMap<Key, V>,
    index: &mut BTreeSet<(Key, Key, Key)>,
    v: V,
) {
    let new = pair(&v);
    if let Some(old) = map.insert(v.record_key(), v) {
        index.remove(&pair(&old));
    }
    index.insert(new);
}

fn derive<V: ElementOwned>(
    map: &crate::shared_map::SharedMap<Key, V>,
) -> BTreeSet<(Key, Key, Key)> {
    map.values().map(pair).collect()
}

/// Records removed from the resource maps, to drop from the index.
#[derive(Default)]
pub struct RemovedResources<'a> {
    pub jobs: &'a [Job],
    pub timers: &'a [Timer],
    pub message_subscriptions: &'a [MessageSubscription],
    pub signal_subscriptions: &'a [SignalSubscription],
    pub conditional_subscriptions: &'a [ConditionalSubscription],
}

impl State {
    /// Inserts (or replaces) a job record, keeping the element index in lockstep.
    pub fn put_job(&mut self, job: Job) {
        put(&mut self.jobs, &mut self.element_resources.jobs, job);
    }
    /// Inserts (or replaces) a timer record, keeping the element index in lockstep.
    pub fn put_timer(&mut self, timer: Timer) {
        put(&mut self.timers, &mut self.element_resources.timers, timer);
    }
    /// Inserts (or replaces) a message subscription, keeping the element index in lockstep.
    pub fn put_message_subscription(&mut self, sub: MessageSubscription) {
        put(
            &mut self.message_subscriptions,
            &mut self.element_resources.message_subscriptions,
            sub,
        );
    }
    /// Inserts (or replaces) a signal subscription, keeping the element index in lockstep.
    pub fn put_signal_subscription(&mut self, sub: SignalSubscription) {
        put(
            &mut self.signal_subscriptions,
            &mut self.element_resources.signal_subscriptions,
            sub,
        );
    }
    /// Inserts (or replaces) a conditional subscription, keeping the element index in lockstep.
    pub fn put_conditional_subscription(&mut self, sub: ConditionalSubscription) {
        put(
            &mut self.conditional_subscriptions,
            &mut self.element_resources.conditional_subscriptions,
            sub,
        );
    }

    /// Drops records already removed from the resource maps from the index.
    pub fn forget_element_resources(&mut self, removed: RemovedResources<'_>) {
        let ix = &mut self.element_resources;
        for v in removed.jobs {
            ix.jobs.remove(&pair(v));
        }
        for v in removed.timers {
            ix.timers.remove(&pair(v));
        }
        for v in removed.message_subscriptions {
            ix.message_subscriptions.remove(&pair(v));
        }
        for v in removed.signal_subscriptions {
            ix.signal_subscriptions.remove(&pair(v));
        }
        for v in removed.conditional_subscriptions {
            ix.conditional_subscriptions.remove(&pair(v));
        }
    }

    /// The element index derived from the resource maps: the single
    /// derivation shared by the rebuild and the drift assertion.
    pub fn derive_element_resource_index(&self) -> ElementResourceIndex {
        ElementResourceIndex {
            jobs: derive(&self.jobs),
            timers: derive(&self.timers),
            message_subscriptions: derive(&self.message_subscriptions),
            signal_subscriptions: derive(&self.signal_subscriptions),
            conditional_subscriptions: derive(&self.conditional_subscriptions),
        }
    }

    /// Re-derives the serde-skipped element index (snapshot restore).
    ///
    /// The old index is dropped BEFORE the new one is derived, so a restore
    /// that already built it incrementally (streaming assembly through
    /// `restore_instance_snapshot`) never holds two full copies at once.
    pub fn rebuild_element_resource_index(&mut self) {
        self.element_resources = ElementResourceIndex::default();
        self.element_resources = self.derive_element_resource_index();
    }

    /// Test-build drift assertion: the element index equals its derivation.
    #[cfg(test)]
    pub(crate) fn assert_element_resource_index_consistent(&self) {
        assert_eq!(
            self.element_resources,
            self.derive_element_resource_index(),
            "element resource index (#3349) drifted from the resource maps"
        );
    }

    /// Jobs resting on `eik`, ascending by key.
    pub fn jobs_on(&self, eik: Key) -> impl Iterator<Item = &Job> + '_ {
        records_on(&self.jobs, &self.element_resources.jobs, eik)
    }
    /// Timers resting on `eik`, ascending by key.
    pub fn timers_on(&self, eik: Key) -> impl Iterator<Item = &Timer> + '_ {
        records_on(&self.timers, &self.element_resources.timers, eik)
    }
    /// Message subscriptions resting on `eik`, ascending by key.
    pub fn message_subscriptions_on(
        &self,
        eik: Key,
    ) -> impl Iterator<Item = &MessageSubscription> + '_ {
        records_on(
            &self.message_subscriptions,
            &self.element_resources.message_subscriptions,
            eik,
        )
    }
    /// Signal subscriptions resting on `eik`, ascending by key.
    pub fn signal_subscriptions_on(
        &self,
        eik: Key,
    ) -> impl Iterator<Item = &SignalSubscription> + '_ {
        records_on(
            &self.signal_subscriptions,
            &self.element_resources.signal_subscriptions,
            eik,
        )
    }
    /// Conditional subscriptions resting on `eik`, ascending by key.
    pub fn conditional_subscriptions_on(
        &self,
        eik: Key,
    ) -> impl Iterator<Item = &ConditionalSubscription> + '_ {
        records_on(
            &self.conditional_subscriptions,
            &self.element_resources.conditional_subscriptions,
            eik,
        )
    }
    /// Timer records resting on `eik` within instance `ik`, ascending by key.
    pub fn timers_on_in(&self, ik: Key, eik: Key) -> impl Iterator<Item = &Timer> + '_ {
        records_on_in(&self.timers, &self.element_resources.timers, ik, eik)
    }
    /// MessageSubscription records resting on `eik` within instance `ik`, ascending by key.
    pub fn message_subscriptions_on_in(
        &self,
        ik: Key,
        eik: Key,
    ) -> impl Iterator<Item = &MessageSubscription> + '_ {
        records_on_in(
            &self.message_subscriptions,
            &self.element_resources.message_subscriptions,
            ik,
            eik,
        )
    }
    /// SignalSubscription records resting on `eik` within instance `ik`, ascending by key.
    pub fn signal_subscriptions_on_in(
        &self,
        ik: Key,
        eik: Key,
    ) -> impl Iterator<Item = &SignalSubscription> + '_ {
        records_on_in(
            &self.signal_subscriptions,
            &self.element_resources.signal_subscriptions,
            ik,
            eik,
        )
    }
    /// ConditionalSubscription records resting on `eik` within instance `ik`, ascending by key.
    pub fn conditional_subscriptions_on_in(
        &self,
        ik: Key,
        eik: Key,
    ) -> impl Iterator<Item = &ConditionalSubscription> + '_ {
        records_on_in(
            &self.conditional_subscriptions,
            &self.element_resources.conditional_subscriptions,
            ik,
            eik,
        )
    }
}
