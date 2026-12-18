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
//!
//! The same index also keys every timer, message / signal / conditional
//! subscription and user-task record by its owning process instance
//! (#3010), so instance teardown reads only the instance's own resources
//! instead of scanning every resource map. Jobs use the pre-existing
//! [`State::jobs_by_instance`] reverse index. Both views of one record are
//! written by the same [`ResourceIndex`] operation, so they cannot drift
//! apart.

use std::collections::BTreeSet;

use super::types::{
    ConditionalSubscription, Incident, IncidentState, Job, JobState, Key, MessageSubscription,
    MessageSubscriptionState, SignalSubscription, State, Timer, TimerState, UserTask,
    UserTaskState,
};

/// One resource map's index: `(element_instance_key, instance_key, record
/// key)` triples plus the `(instance_key, record key)` projection of the same
/// triples. Both sets are only written through [`Self::insert`] /
/// [`Self::remove`], so they always hold the same records.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ResourceIndex {
    pub by_element: BTreeSet<(Key, Key, Key)>,
    pub by_instance: BTreeSet<(Key, Key)>,
}

impl ResourceIndex {
    /// Indexes one `(element_instance_key, instance_key, record key)` triple.
    pub fn insert(&mut self, (eik, ik, key): (Key, Key, Key)) {
        self.by_element.insert((eik, ik, key));
        self.by_instance.insert((ik, key));
    }
    /// Drops one triple; returns whether it was indexed.
    pub fn remove(&mut self, &(eik, ik, key): &(Key, Key, Key)) -> bool {
        self.by_instance.remove(&(ik, key));
        self.by_element.remove(&(eik, ik, key))
    }
    /// Number of indexed records.
    pub fn len(&self) -> usize {
        self.by_element.len()
    }
    /// Whether no record is indexed.
    pub fn is_empty(&self) -> bool {
        self.by_element.is_empty()
    }
}

/// `(element_instance_key, instance_key, record key)` triples per resource
/// map. The process-instance key sits second so a lookup on a scope key that
/// is shared across instances (every process root uses scope key `0`) can be
/// narrowed to one instance instead of reading a partition-wide bucket.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ElementResourceIndex {
    pub jobs: BTreeSet<(Key, Key, Key)>,
    pub timers: ResourceIndex,
    pub message_subscriptions: ResourceIndex,
    pub signal_subscriptions: ResourceIndex,
    pub conditional_subscriptions: ResourceIndex,
    /// `(instance_key, user-task key)` for every user-task record (#3010).
    pub user_tasks: BTreeSet<(Key, Key)>,
    /// The per-instance live index (#2821), derived alongside so the
    /// rebuild and the drift assertion cover it too.
    pub live: LiveResourceIndex,
}

/// Per-process-instance index of every LIVE runtime record (#2821):
/// `(instance_key, record key)` pairs, ordered so one instance's live
/// records of a kind are a contiguous, key-ordered range. A record is a
/// member iff [`LiveOwned::is_live`] holds — exactly the records a cancel
/// would cancel (jobs in play, armed timers, open subscriptions, created
/// user tasks, active incidents). Lets the chunked cancel collectors read an
/// instance's remaining work in `O(log n + live records)` instead of
/// scanning the partition-wide maps (or re-walking the instance's already
/// cancelled prefix on every continuation chunk). Unlike the element index
/// it tracks state transitions: every writer of a record's liveness calls
/// the matching `State::resync_live_*`, and the test-build drift assertion
/// (after every command) proves it equals its derivation.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LiveResourceIndex {
    pub jobs: BTreeSet<(Key, Key)>,
    pub timers: BTreeSet<(Key, Key)>,
    pub message_subscriptions: BTreeSet<(Key, Key)>,
    pub signal_subscriptions: BTreeSet<(Key, Key)>,
    pub conditional_subscriptions: BTreeSet<(Key, Key)>,
    pub user_tasks: BTreeSet<(Key, Key)>,
    pub incidents: BTreeSet<(Key, Key)>,
    /// `(instance_key, element_instance_key, user task key)` of every live
    /// user task running a `canceling` listener chain
    /// ([`defers_canceling`]): the chains a chunked cancel retains. Lets a
    /// cancel chunk answer "does this element carry a retained chain?" and
    /// "is any chain still running?" in `O(log n)` instead of scanning the
    /// instance's live tasks once per incident (#2821 review).
    pub canceling_user_tasks: BTreeSet<(Key, Key, Key)>,
}

/// Whether `t` is a live user task running a `canceling` listener chain:
/// the single definition shared by [`LiveResourceIndex::canceling_user_tasks`]
/// and the cancel collectors.
pub fn defers_canceling(t: &UserTask) -> bool {
    t.state == UserTaskState::Created
        && matches!(
            t.pending.as_ref().map(|p| p.event_type),
            Some(crate::model::TaskListenerEventType::Canceling)
        )
}

fn canceling_triple(t: &UserTask) -> (Key, Key, Key) {
    (t.instance_key, t.element_instance_key, t.key)
}

fn resync_canceling(
    tasks: &crate::shared_map::SharedMap<Key, UserTask>,
    index: &mut BTreeSet<(Key, Key, Key)>,
    key: Key,
) {
    if let Some(t) = tasks.get(&key) {
        if defers_canceling(t) {
            index.insert(canceling_triple(t));
        } else {
            index.remove(&canceling_triple(t));
        }
    }
}

/// A runtime record that a process-instance cancel may cancel: the single
/// liveness definition shared by the live index, the cancel collectors and
/// the descendant teardown (#2821).
pub trait LiveOwned {
    /// `(instance_key, record key)`.
    fn live_pair(&self) -> (Key, Key);
    /// Whether a cancel of its instance still has to cancel it.
    fn is_live(&self) -> bool;
}

macro_rules! live_owned {
    ($($t:ty => |$v:ident| $live:expr),* $(,)?) => {$(
        impl LiveOwned for $t {
            fn live_pair(&self) -> (Key, Key) {
                (self.instance_key, self.key)
            }
            fn is_live(&self) -> bool {
                let $v = self;
                $live
            }
        }
    )*};
}
live_owned!(
    Job => |j| matches!(j.state, JobState::Created | JobState::Activated | JobState::Failed),
    Timer => |t| t.state == TimerState::Created,
    MessageSubscription => |s| matches!(
        s.state,
        MessageSubscriptionState::Open | MessageSubscriptionState::Opening
    ),
    SignalSubscription => |s| s.state == MessageSubscriptionState::Open,
    ConditionalSubscription => |s| s.state == MessageSubscriptionState::Open,
    UserTask => |t| t.state == UserTaskState::Created,
    Incident => |i| i.state == IncidentState::Active,
);

#[cfg(test)]
thread_local! {
    /// Test-build traversal counter (#2821): how many records the live-index
    /// readers have visited, so a regression test can bound the work a
    /// chunked cancel does instead of only the events it emits.
    static LIVE_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Records visited through [`live_of`] on this thread since the last reset.
#[cfg(test)]
pub(crate) fn live_visits() -> usize {
    LIVE_VISITS.with(std::cell::Cell::get)
}

/// Resets the [`live_visits`] counter.
#[cfg(test)]
pub(crate) fn reset_live_visits() {
    LIVE_VISITS.with(|c| c.set(0));
}

/// The live records of `map` owned by instance `ik`, ascending by key.
pub fn live_of<'a, V>(
    map: &'a crate::shared_map::SharedMap<Key, V>,
    index: &'a BTreeSet<(Key, Key)>,
    ik: Key,
) -> impl Iterator<Item = &'a V> + 'a {
    index
        .range((ik, Key::MIN)..=(ik, Key::MAX))
        .filter_map(move |&(_, key)| {
            #[cfg(test)]
            LIVE_VISITS.with(|c| c.set(c.get().saturating_add(1)));
            map.get(&key)
        })
}

/// The records of `map` owned by process instance `ik`, ascending by key.
pub fn records_of<'a, V>(
    map: &'a crate::shared_map::SharedMap<Key, V>,
    index: &'a BTreeSet<(Key, Key)>,
    ik: Key,
) -> impl Iterator<Item = &'a V> + 'a {
    index
        .range((ik, Key::MIN)..=(ik, Key::MAX))
        .filter_map(move |&(_, key)| map.get(&key))
}

/// An element index over `(element_instance_key, instance_key, record key)`
/// triples, so [`put`] serves both the plain triple set and [`ResourceIndex`].
pub trait TripleIndex {
    /// Indexes one triple.
    fn insert_triple(&mut self, t: (Key, Key, Key));
    /// Drops one triple.
    fn remove_triple(&mut self, t: &(Key, Key, Key));
}

impl TripleIndex for BTreeSet<(Key, Key, Key)> {
    fn insert_triple(&mut self, t: (Key, Key, Key)) {
        self.insert(t);
    }
    fn remove_triple(&mut self, t: &(Key, Key, Key)) {
        self.remove(t);
    }
}

impl TripleIndex for ResourceIndex {
    fn insert_triple(&mut self, t: (Key, Key, Key)) {
        self.insert(t);
    }
    fn remove_triple(&mut self, t: &(Key, Key, Key)) {
        self.remove(t);
    }
}

fn resync_live<V: LiveOwned + Clone>(
    map: &crate::shared_map::SharedMap<Key, V>,
    index: &mut BTreeSet<(Key, Key)>,
    key: Key,
) {
    if let Some(v) = map.get(&key) {
        if v.is_live() {
            index.insert(v.live_pair());
        } else {
            index.remove(&v.live_pair());
        }
    }
}

fn put_live<V: LiveOwned + Clone>(
    map: &mut crate::shared_map::SharedMap<Key, V>,
    index: &mut BTreeSet<(Key, Key)>,
    key: Key,
    v: V,
) {
    if let Some(old) = map.insert(key, v) {
        index.remove(&old.live_pair());
    }
    resync_live(map, index, key);
}

fn derive_live<V: LiveOwned + Clone>(
    map: &crate::shared_map::SharedMap<Key, V>,
) -> BTreeSet<(Key, Key)> {
    map.values()
        .filter(|v| v.is_live())
        .map(LiveOwned::live_pair)
        .collect()
}

fn forget_live<V: LiveOwned>(index: &mut BTreeSet<(Key, Key)>, removed: &[V]) {
    for v in removed {
        index.remove(&v.live_pair());
    }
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

fn put<V: ElementOwned + LiveOwned + Clone>(
    map: &mut crate::shared_map::SharedMap<Key, V>,
    index: &mut impl TripleIndex,
    live: &mut BTreeSet<(Key, Key)>,
    v: V,
) {
    let new = pair(&v);
    let key = v.record_key();
    if let Some(old) = map.insert(key, v) {
        index.remove_triple(&pair(&old));
        live.remove(&old.live_pair());
    }
    index.insert_triple(new);
    resync_live(map, live, key);
}

fn derive<V: ElementOwned, I: TripleIndex + Default>(
    map: &crate::shared_map::SharedMap<Key, V>,
) -> I {
    let mut index = I::default();
    for v in map.values() {
        index.insert_triple(pair(v));
    }
    index
}

/// Records removed from the resource maps, to drop from the index.
#[derive(Default)]
pub struct RemovedResources<'a> {
    pub jobs: &'a [Job],
    pub timers: &'a [Timer],
    pub message_subscriptions: &'a [MessageSubscription],
    pub signal_subscriptions: &'a [SignalSubscription],
    pub conditional_subscriptions: &'a [ConditionalSubscription],
    pub user_tasks: &'a [UserTask],
    pub incidents: &'a [Incident],
}

impl State {
    /// Inserts (or replaces) a job record, keeping the element index in lockstep.
    pub fn put_job(&mut self, job: Job) {
        put(
            &mut self.jobs,
            &mut self.element_resources.jobs,
            &mut self.element_resources.live.jobs,
            job,
        );
    }
    /// Inserts (or replaces) a timer record, keeping the element index in lockstep.
    pub fn put_timer(&mut self, timer: Timer) {
        put(
            &mut self.timers,
            &mut self.element_resources.timers,
            &mut self.element_resources.live.timers,
            timer,
        );
    }
    /// Inserts (or replaces) a message subscription, keeping the element index in lockstep.
    pub fn put_message_subscription(&mut self, sub: MessageSubscription) {
        put(
            &mut self.message_subscriptions,
            &mut self.element_resources.message_subscriptions,
            &mut self.element_resources.live.message_subscriptions,
            sub,
        );
    }
    /// Inserts (or replaces) a signal subscription, keeping the element index in lockstep.
    pub fn put_signal_subscription(&mut self, sub: SignalSubscription) {
        put(
            &mut self.signal_subscriptions,
            &mut self.element_resources.signal_subscriptions,
            &mut self.element_resources.live.signal_subscriptions,
            sub,
        );
    }
    /// Inserts (or replaces) a conditional subscription, keeping the element index in lockstep.
    pub fn put_conditional_subscription(&mut self, sub: ConditionalSubscription) {
        put(
            &mut self.conditional_subscriptions,
            &mut self.element_resources.conditional_subscriptions,
            &mut self.element_resources.live.conditional_subscriptions,
            sub,
        );
    }

    /// Inserts (or replaces) a user task, keeping the live index in lockstep.
    pub fn put_user_task(&mut self, task: UserTask) {
        let key = task.key;
        if let Some(old) = self.user_tasks.get(&key) {
            self.element_resources
                .live
                .canceling_user_tasks
                .remove(&canceling_triple(old));
            self.element_resources
                .user_tasks
                .remove(&(old.instance_key, old.key));
        }
        self.element_resources
            .user_tasks
            .insert((task.instance_key, task.key));
        put_live(
            &mut self.user_tasks,
            &mut self.element_resources.live.user_tasks,
            key,
            task,
        );
        resync_canceling(
            &self.user_tasks,
            &mut self.element_resources.live.canceling_user_tasks,
            key,
        );
    }
    /// Inserts (or replaces) an incident, keeping the live index in lockstep.
    pub fn put_incident(&mut self, incident: Incident) {
        let key = incident.key;
        put_live(
            &mut self.incidents,
            &mut self.element_resources.live.incidents,
            key,
            incident,
        );
    }
    /// Re-reads job `key`'s liveness into the live index (#2821).
    pub fn resync_live_job(&mut self, key: Key) {
        resync_live(&self.jobs, &mut self.element_resources.live.jobs, key);
    }
    /// Re-reads timer `key`'s liveness into the live index (#2821).
    pub fn resync_live_timer(&mut self, key: Key) {
        resync_live(&self.timers, &mut self.element_resources.live.timers, key);
    }
    /// Re-reads message subscription `key`'s liveness into the live index.
    pub fn resync_live_message_subscription(&mut self, key: Key) {
        resync_live(
            &self.message_subscriptions,
            &mut self.element_resources.live.message_subscriptions,
            key,
        );
    }
    /// Re-reads signal subscription `key`'s liveness into the live index.
    pub fn resync_live_signal_subscription(&mut self, key: Key) {
        resync_live(
            &self.signal_subscriptions,
            &mut self.element_resources.live.signal_subscriptions,
            key,
        );
    }
    /// Re-reads conditional subscription `key`'s liveness into the live index.
    pub fn resync_live_conditional_subscription(&mut self, key: Key) {
        resync_live(
            &self.conditional_subscriptions,
            &mut self.element_resources.live.conditional_subscriptions,
            key,
        );
    }
    /// Re-reads user task `key`'s liveness into the live index (#2821).
    /// Also re-reads whether it runs a `canceling` chain: call it after any
    /// change to the task's state or `pending` transition.
    pub fn resync_live_user_task(&mut self, key: Key) {
        resync_live(
            &self.user_tasks,
            &mut self.element_resources.live.user_tasks,
            key,
        );
        resync_canceling(
            &self.user_tasks,
            &mut self.element_resources.live.canceling_user_tasks,
            key,
        );
    }
    /// Whether a user task of instance `ik` on element instance `eik` runs a
    /// `canceling` listener chain, in `O(log n)` (#2821 review).
    pub fn canceling_chain_on(&self, ik: Key, eik: Key) -> bool {
        self.element_resources
            .live
            .canceling_user_tasks
            .range((ik, eik, Key::MIN)..=(ik, eik, Key::MAX))
            .next()
            .is_some()
    }
    /// Whether any user task of instance `ik` runs a `canceling` listener
    /// chain, in `O(log n)` (#2821 review).
    pub fn any_canceling_chain(&self, ik: Key) -> bool {
        self.element_resources
            .live
            .canceling_user_tasks
            .range((ik, Key::MIN, Key::MIN)..=(ik, Key::MAX, Key::MAX))
            .next()
            .is_some()
    }
    /// Re-reads incident `key`'s liveness into the live index (#2821).
    pub fn resync_live_incident(&mut self, key: Key) {
        resync_live(
            &self.incidents,
            &mut self.element_resources.live.incidents,
            key,
        );
    }

    /// Live jobs of instance `ik`, ascending by key (#2821).
    pub fn live_jobs_of(&self, ik: Key) -> impl Iterator<Item = &Job> + '_ {
        live_of(&self.jobs, &self.element_resources.live.jobs, ik)
    }
    /// Live (armed) timers of instance `ik`, ascending by key (#2821).
    pub fn live_timers_of(&self, ik: Key) -> impl Iterator<Item = &Timer> + '_ {
        live_of(&self.timers, &self.element_resources.live.timers, ik)
    }
    /// Open message subscriptions of instance `ik`, ascending by key.
    pub fn live_message_subscriptions_of(
        &self,
        ik: Key,
    ) -> impl Iterator<Item = &MessageSubscription> + '_ {
        live_of(
            &self.message_subscriptions,
            &self.element_resources.live.message_subscriptions,
            ik,
        )
    }
    /// Open signal subscriptions of instance `ik`, ascending by key.
    pub fn live_signal_subscriptions_of(
        &self,
        ik: Key,
    ) -> impl Iterator<Item = &SignalSubscription> + '_ {
        live_of(
            &self.signal_subscriptions,
            &self.element_resources.live.signal_subscriptions,
            ik,
        )
    }
    /// Open conditional subscriptions of instance `ik`, ascending by key.
    pub fn live_conditional_subscriptions_of(
        &self,
        ik: Key,
    ) -> impl Iterator<Item = &ConditionalSubscription> + '_ {
        live_of(
            &self.conditional_subscriptions,
            &self.element_resources.live.conditional_subscriptions,
            ik,
        )
    }
    /// Created user tasks of instance `ik`, ascending by key (#2821).
    pub fn live_user_tasks_of(&self, ik: Key) -> impl Iterator<Item = &UserTask> + '_ {
        live_of(
            &self.user_tasks,
            &self.element_resources.live.user_tasks,
            ik,
        )
    }
    /// Active incidents of instance `ik`, ascending by key (#2821).
    pub fn live_incidents_of(&self, ik: Key) -> impl Iterator<Item = &Incident> + '_ {
        live_of(&self.incidents, &self.element_resources.live.incidents, ik)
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
        forget_live(&mut ix.live.jobs, removed.jobs);
        forget_live(&mut ix.live.timers, removed.timers);
        forget_live(
            &mut ix.live.message_subscriptions,
            removed.message_subscriptions,
        );
        forget_live(
            &mut ix.live.signal_subscriptions,
            removed.signal_subscriptions,
        );
        forget_live(
            &mut ix.live.conditional_subscriptions,
            removed.conditional_subscriptions,
        );
        forget_live(&mut ix.live.user_tasks, removed.user_tasks);
        for t in removed.user_tasks {
            ix.live.canceling_user_tasks.remove(&canceling_triple(t));
        }
        forget_live(&mut ix.live.incidents, removed.incidents);
        for v in removed.user_tasks {
            ix.user_tasks.remove(&(v.instance_key, v.key));
        }
    }

    /// The element index derived from the resource maps: the single
    /// derivation shared by the rebuild and the drift assertion.
    pub fn derive_element_resource_index(&self) -> ElementResourceIndex {
        ElementResourceIndex {
            jobs: self.jobs.values().map(pair).collect(),
            timers: derive(&self.timers),
            message_subscriptions: derive(&self.message_subscriptions),
            signal_subscriptions: derive(&self.signal_subscriptions),
            conditional_subscriptions: derive(&self.conditional_subscriptions),
            live: LiveResourceIndex {
                jobs: derive_live(&self.jobs),
                timers: derive_live(&self.timers),
                message_subscriptions: derive_live(&self.message_subscriptions),
                signal_subscriptions: derive_live(&self.signal_subscriptions),
                conditional_subscriptions: derive_live(&self.conditional_subscriptions),
                user_tasks: derive_live(&self.user_tasks),
                incidents: derive_live(&self.incidents),
                canceling_user_tasks: self
                    .user_tasks
                    .values()
                    .filter(|t| defers_canceling(t))
                    .map(canceling_triple)
                    .collect(),
            },
            user_tasks: self
                .user_tasks
                .values()
                .map(|t| (t.instance_key, t.key))
                .collect(),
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
        records_on(&self.timers, &self.element_resources.timers.by_element, eik)
    }
    /// Message subscriptions resting on `eik`, ascending by key.
    pub fn message_subscriptions_on(
        &self,
        eik: Key,
    ) -> impl Iterator<Item = &MessageSubscription> + '_ {
        records_on(
            &self.message_subscriptions,
            &self.element_resources.message_subscriptions.by_element,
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
            &self.element_resources.signal_subscriptions.by_element,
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
            &self.element_resources.conditional_subscriptions.by_element,
            eik,
        )
    }
    /// Timer records resting on `eik` within instance `ik`, ascending by key.
    pub fn timers_on_in(&self, ik: Key, eik: Key) -> impl Iterator<Item = &Timer> + '_ {
        records_on_in(
            &self.timers,
            &self.element_resources.timers.by_element,
            ik,
            eik,
        )
    }
    /// MessageSubscription records resting on `eik` within instance `ik`, ascending by key.
    pub fn message_subscriptions_on_in(
        &self,
        ik: Key,
        eik: Key,
    ) -> impl Iterator<Item = &MessageSubscription> + '_ {
        records_on_in(
            &self.message_subscriptions,
            &self.element_resources.message_subscriptions.by_element,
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
            &self.element_resources.signal_subscriptions.by_element,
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
            &self.element_resources.conditional_subscriptions.by_element,
            ik,
            eik,
        )
    }

    /// Live-or-not timers owned by instance `ik`, ascending by key (#3010).
    pub fn timers_of(&self, ik: Key) -> impl Iterator<Item = &Timer> + '_ {
        records_of(&self.timers, &self.element_resources.timers.by_instance, ik)
    }
    /// Message subscriptions owned by instance `ik`, ascending by key (#3010).
    pub fn message_subscriptions_of(
        &self,
        ik: Key,
    ) -> impl Iterator<Item = &MessageSubscription> + '_ {
        records_of(
            &self.message_subscriptions,
            &self.element_resources.message_subscriptions.by_instance,
            ik,
        )
    }
    /// Signal subscriptions owned by instance `ik`, ascending by key (#3010).
    pub fn signal_subscriptions_of(
        &self,
        ik: Key,
    ) -> impl Iterator<Item = &SignalSubscription> + '_ {
        records_of(
            &self.signal_subscriptions,
            &self.element_resources.signal_subscriptions.by_instance,
            ik,
        )
    }
    /// Conditional subscriptions owned by instance `ik`, ascending by key (#3010).
    pub fn conditional_subscriptions_of(
        &self,
        ik: Key,
    ) -> impl Iterator<Item = &ConditionalSubscription> + '_ {
        records_of(
            &self.conditional_subscriptions,
            &self.element_resources.conditional_subscriptions.by_instance,
            ik,
        )
    }
    /// User tasks owned by instance `ik`, ascending by key (#3010).
    pub fn user_tasks_of(&self, ik: Key) -> impl Iterator<Item = &UserTask> + '_ {
        records_of(&self.user_tasks, &self.element_resources.user_tasks, ik)
    }
    /// Jobs owned by instance `ik`, ascending by key, from the
    /// [`State::jobs_by_instance`] reverse index (#3010).
    pub fn jobs_of(&self, ik: Key) -> impl Iterator<Item = &Job> + '_ {
        self.jobs_by_instance
            .get(&ik)
            .into_iter()
            .flatten()
            .filter_map(move |key| self.jobs.get(key))
    }
}
