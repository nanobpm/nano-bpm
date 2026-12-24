//! Derived element-instance → runtime-resource index (#3349).
//!
//! Every element completion disarms the boundary events and event
//! sub-process triggers resting on its element instance, and looks up the
//! job parked on it. Answering those from the global resource maps cost
//! `O(total resources)` per completion, so a broadcast to N recipients was
//! `O(N²)`. This index keys every job, timer and message / signal /
//! conditional subscription record by its `element_instance_key` (regardless
//! of the record's state — liveness is filtered on read — except timers,
//! which are indexed only while armed so a repeating timer's fire history
//! does not grow the disarm read, #3441). It changes only when a record is inserted or removed: the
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

use super::types::{
    ConditionalSubscription, Incident, IncidentState, Job, JobState, Key, MessageSubscription,
    MessageSubscriptionState, SignalSubscription, State, Timer, TimerState, UserTask,
    UserTaskState,
};
use crate::shared_map::SharedSet;

/// One resource map's index: `(element_instance_key, instance_key, record
/// key)` triples plus the `(instance_key, record key)` projection of the same
/// triples. Both sets are only written through [`Self::insert`] /
/// [`Self::remove`], so they always hold the same records.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ResourceIndex {
    pub by_element: SharedSet<(Key, Key, Key)>,
    pub by_instance: SharedSet<(Key, Key)>,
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
    pub jobs: SharedSet<(Key, Key, Key)>,
    pub timers: ResourceIndex,
    pub message_subscriptions: ResourceIndex,
    pub signal_subscriptions: ResourceIndex,
    pub conditional_subscriptions: ResourceIndex,
    /// `(instance_key, user-task key)` for every user-task record (#3010).
    pub user_tasks: SharedSet<(Key, Key)>,
    /// `(instance_key, job key)` of every job that still holds secret
    /// provenance (#3562). Empty in the common case, so the per-write
    /// provenance revocation and the equal-write suppression check read
    /// `O(log n + provenance jobs)` instead of walking every job of the
    /// instance (which made draining `n` ad-hoc tools `O(n²)`). Tracks
    /// `Job::secret_provenance`: [`State::put_job`] and
    /// [`State::resync_provenance_job`] are its writers.
    pub provenance_jobs: SharedSet<(Key, Key)>,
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
    /// Live jobs a cancel cancels outright: every live job except the
    /// [`Self::retained_jobs`] (disjoint from them).
    pub jobs: SharedSet<(Key, Key)>,
    /// Live `canceling` task-listener jobs of a user task running its
    /// `canceling` chain ([`retains_job`]): a chunked cancel keeps them for
    /// the chain's drain. Kept apart from [`Self::jobs`] so a cancel chunk's
    /// job walk never re-visits them (#3583).
    pub retained_jobs: SharedSet<(Key, Key)>,
    pub timers: SharedSet<(Key, Key)>,
    pub message_subscriptions: SharedSet<(Key, Key)>,
    pub signal_subscriptions: SharedSet<(Key, Key)>,
    pub conditional_subscriptions: SharedSet<(Key, Key)>,
    pub user_tasks: SharedSet<(Key, Key)>,
    /// The live user tasks NOT running a `canceling` chain (the subset of
    /// [`Self::user_tasks`] outside [`Self::canceling_user_tasks`]), split by
    /// [`CancelSlot`] (#3583): a cancel walks only the slots it acts on, so
    /// its phase-5 walk never visits the chains still to start, and its
    /// chain-start walk never visits the tasks phase 5 cancels or the
    /// chains already running. Indexed by `CancelSlot as usize`.
    pub cancel_slots: [SharedSet<(Key, Key)>; 3],
    /// `(user task key, job key)` of every live `canceling` task-listener
    /// job, so a task entering or leaving its `canceling` chain re-reads the
    /// retention of its listener jobs in `O(log n)` without scanning the
    /// element's completed job history (#3583 review).
    pub canceling_listener_jobs: SharedSet<(Key, Key)>,
    pub incidents: SharedSet<(Key, Key)>,
    /// `(instance_key, element_instance_key, user task key)` of every live
    /// user task running a `canceling` listener chain
    /// ([`defers_canceling`]): the chains a chunked cancel retains. Lets a
    /// cancel chunk answer "does this element carry a retained chain?" and
    /// "is any chain still running?" in `O(log n)` instead of scanning the
    /// instance's live tasks once per incident (#2821 review).
    pub canceling_user_tasks: SharedSet<(Key, Key, Key)>,
    /// `(instance_key, user task key)` of the same tasks as
    /// [`Self::canceling_user_tasks`], ordered by task key, so an at-once
    /// cancel streams the running chains lazily in key order instead of
    /// collecting and sorting them (#3583 review).
    pub canceling_user_task_keys: SharedSet<(Key, Key)>,
    /// `(instance_key, deferred element_instance_key, user task key)` of
    /// every user task running a `canceling` chain an interrupting boundary
    /// waits on ([`deferred_boundary_chain`]), so the last-chain check of a
    /// deferred boundary interruption is `O(log n)` per drained chain
    /// instead of a scan of every user task (#3738).
    pub deferred_boundary_chains: SharedSet<(Key, Key, Key)>,
    /// The same entries keyed by task first (`(task, instance, deferred
    /// element instance)`), so a task whose deferral changes or clears is
    /// re-indexed without knowing its previous deferral.
    pub deferred_boundary_chains_by_task: SharedSet<(Key, Key, Key)>,
}

/// The `(instance_key, deferred element_instance_key)` of the interrupting
/// boundary user task `t`'s running `canceling` chain defers (#3464), if
/// any: the single definition shared by
/// [`LiveResourceIndex::deferred_boundary_chains`] and its derivation.
pub fn deferred_boundary_chain(t: &UserTask) -> Option<(Key, Key)> {
    let p = t.pending.as_ref()?;
    if p.event_type != crate::model::TaskListenerEventType::Canceling {
        return None;
    }
    p.interrupting_boundary
        .as_ref()
        .map(|d| (t.instance_key, d.element_instance_key))
}

/// Drops every [`LiveResourceIndex::deferred_boundary_chains`] entry of task
/// `key`.
fn forget_deferred_chain(live: &mut LiveResourceIndex, key: Key) {
    let entries: Vec<(Key, Key, Key)> = live
        .deferred_boundary_chains_by_task
        .range((key, Key::MIN, Key::MIN)..=(key, Key::MAX, Key::MAX))
        .copied()
        .collect();
    for (task, ik, eik) in entries {
        live.deferred_boundary_chains_by_task
            .remove(&(task, ik, eik));
        live.deferred_boundary_chains.remove(&(ik, eik, task));
    }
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

/// Whether a chunked cancel retains job `j`: a live `canceling` listener job
/// of a user task running its `canceling` chain. The single definition
/// shared by [`LiveResourceIndex::retained_jobs`] and its derivation.
pub fn retains_job(j: &Job, tasks: &crate::shared_map::SharedMap<Key, UserTask>) -> bool {
    j.is_live()
        && canceling_listener_of(j)
            .is_some_and(|task| tasks.get(&task).is_some_and(defers_canceling))
}

/// How a cancel treats a live user task not running a `canceling` chain
/// (#3583). The model part is fixed per element (a deployed definition never
/// changes); the global part is replicated configuration that a cancel reads
/// when it walks, so global-listener changes never touch the index.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CancelSlot {
    /// Cancelled outright (phase 5) whatever the global listeners: it
    /// defers another transition, or its element runs no task listeners.
    Free = 0,
    /// Idle on a user-task element without a model `canceling` listener:
    /// cancelled outright, or starts a chain when a global `canceling`
    /// listener is configured.
    Plain = 1,
    /// Idle on an element with a model `canceling` listener: starts a chain.
    Listening = 2,
}

/// The user task `j` runs a `canceling` listener for, if it is such a job
/// (live or not: a job's kind never changes).
fn canceling_listener_of(j: &Job) -> Option<Key> {
    match &j.kind {
        super::types::JobKind::TaskListener {
            event_type: crate::model::TaskListenerEventType::Canceling,
            user_task_key,
            ..
        } => Some(*user_task_key),
        _ => None,
    }
}

fn canceling_triple(t: &UserTask) -> (Key, Key, Key) {
    (t.instance_key, t.element_instance_key, t.key)
}

fn forget_slots(live: &mut LiveResourceIndex, pair: &(Key, Key)) {
    for set in &mut live.cancel_slots {
        set.remove(pair);
    }
}

/// Re-reads job `key`'s liveness and retention into the live index.
fn resync_job(
    jobs: &crate::shared_map::SharedMap<Key, Job>,
    tasks: &crate::shared_map::SharedMap<Key, UserTask>,
    live: &mut LiveResourceIndex,
    key: Key,
) {
    if let Some(j) = jobs.get(&key) {
        let pair = j.live_pair();
        live.jobs.remove(&pair);
        live.retained_jobs.remove(&pair);
        if let Some(task) = canceling_listener_of(j) {
            if j.is_live() {
                live.canceling_listener_jobs.insert((task, key));
            } else {
                live.canceling_listener_jobs.remove(&(task, key));
            }
        }
        if retains_job(j, tasks) {
            live.retained_jobs.insert(pair);
        } else if j.is_live() {
            live.jobs.insert(pair);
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
    index: &'a SharedSet<(Key, Key)>,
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
    index: &'a SharedSet<(Key, Key)>,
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

impl TripleIndex for SharedSet<(Key, Key, Key)> {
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
    index: &mut SharedSet<(Key, Key)>,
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
    index: &mut SharedSet<(Key, Key)>,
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
) -> SharedSet<(Key, Key)> {
    map.values()
        .filter(|v| v.is_live())
        .map(LiveOwned::live_pair)
        .collect()
}

fn forget_live<V: LiveOwned>(index: &mut SharedSet<(Key, Key)>, removed: &[V]) {
    for v in removed {
        index.remove(&v.live_pair());
    }
}

/// Merges two key-ascending, disjoint iterators into one, ascending.
fn merge_by_key<'a, V: 'a>(
    a: impl Iterator<Item = &'a V> + 'a,
    b: impl Iterator<Item = &'a V> + 'a,
    key: fn(&V) -> Key,
) -> impl Iterator<Item = &'a V> + 'a {
    let mut a = a.peekable();
    let mut b = b.peekable();
    std::iter::from_fn(move || match (a.peek(), b.peek()) {
        (Some(x), Some(y)) if key(x) > key(y) => b.next(),
        (Some(_), _) => a.next(),
        (None, _) => b.next(),
    })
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
    index: &'a SharedSet<(Key, Key, Key)>,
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
    index: &'a SharedSet<(Key, Key, Key)>,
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
    live: &mut SharedSet<(Key, Key)>,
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

/// The timer index holds only armed timers (#3441): see
/// [`State::resync_armed_timer`].
fn derive_armed_timers(map: &crate::shared_map::SharedMap<Key, Timer>) -> ResourceIndex {
    let mut index = ResourceIndex::default();
    for t in map.values() {
        if t.is_live() {
            index.insert_triple(pair(t));
        }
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
        let new = pair(&job);
        let key = job.key;
        if let Some(old) = self.jobs.get(&key) {
            self.element_resources
                .provenance_jobs
                .remove(&(old.instance_key, key));
        }
        if let Some(old) = self.jobs.insert(key, job) {
            let ix = &mut self.element_resources;
            ix.jobs.remove(&pair(&old));
            ix.live.jobs.remove(&old.live_pair());
            ix.live.retained_jobs.remove(&old.live_pair());
            if let Some(task) = canceling_listener_of(&old) {
                ix.live.canceling_listener_jobs.remove(&(task, key));
            }
        }
        self.element_resources.jobs.insert(new);
        self.resync_live_job(key);
        self.resync_provenance_job(key);
    }
    /// Re-reads job `key`'s secret provenance into the provenance index
    /// (#3562). Call after any write to `Job::secret_provenance`.
    pub fn resync_provenance_job(&mut self, key: Key) {
        if let Some(job) = self.jobs.get(&key) {
            let entry = (job.instance_key, key);
            if job.secret_provenance.is_empty() {
                self.element_resources.provenance_jobs.remove(&entry);
            } else {
                self.element_resources.provenance_jobs.insert(entry);
            }
        }
    }
    /// Keys of the jobs of instance `ik` that hold secret provenance,
    /// ascending (#3562).
    pub fn provenance_jobs_of(&self, ik: Key) -> impl Iterator<Item = Key> + '_ {
        self.element_resources
            .provenance_jobs
            .range((ik, Key::MIN)..=(ik, Key::MAX))
            .map(|&(_, k)| k)
    }
    /// Inserts (or replaces) a timer record, keeping the element index in lockstep.
    pub fn put_timer(&mut self, timer: Timer) {
        let key = timer.key;
        put(
            &mut self.timers,
            &mut self.element_resources.timers,
            &mut self.element_resources.live.timers,
            timer,
        );
        self.resync_armed_timer(key);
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
            let live = &mut self.element_resources.live;
            live.canceling_user_tasks.remove(&canceling_triple(old));
            live.canceling_user_task_keys.remove(&old.live_pair());
            forget_slots(live, &old.live_pair());
            forget_deferred_chain(live, key);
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
        self.resync_cancel_slot(key);
    }
    /// The user-task element `element_id` of instance `ik`'s definition, if
    /// it is one: the single model lookup behind the task-listener chains
    /// and [`CancelSlot`].
    pub fn user_task_model_listeners(
        &self,
        ik: Key,
        element_id: &str,
    ) -> Option<&[crate::model::TaskListener]> {
        let instance = self.instances.get(&ik)?;
        let process = &self.definition_for(instance)?.definition;
        match process.element(element_id) {
            Some(e) if matches!(e.kind, crate::model::ElementKind::UserTask(_)) => {
                Some(&e.task_listeners)
            }
            Some(_) => None,
            // A user-task ad-hoc TOOL is pruned from the executable graph and
            // lives only in its container's catalog (#3383): it is still a
            // user task (global listeners fire on it), but its own declared
            // listeners are pruned with it, so its model chain is empty.
            None if is_adhoc_user_task_tool(process, element_id) => Some(&[]),
            None => None,
        }
    }
    /// Where a cancel finds live user task `t`: `None` when it is not live
    /// or already runs its `canceling` chain (#3583).
    pub fn cancel_slot(&self, t: &UserTask) -> Option<CancelSlot> {
        if !t.is_live() || defers_canceling(t) {
            return None;
        }
        if t.pending.is_some() {
            return Some(CancelSlot::Free);
        }
        Some(
            match self.user_task_model_listeners(t.instance_key, &t.element_id) {
                None => CancelSlot::Free,
                Some(listeners)
                    if listeners.iter().any(|l| {
                        l.event_type == crate::model::TaskListenerEventType::Canceling
                    }) =>
                {
                    CancelSlot::Listening
                }
                Some(_) => CancelSlot::Plain,
            },
        )
    }
    /// Re-reads user task `key`'s `canceling` chain, its [`CancelSlot`] and
    /// the retention of its `canceling` listener jobs (#3583).
    fn resync_cancel_slot(&mut self, key: Key) {
        let Some(t) = self.user_tasks.get(&key) else {
            return;
        };
        let pair = t.live_pair();
        let triple = canceling_triple(t);
        let defers = defers_canceling(t);
        let slot = self.cancel_slot(t);
        let deferred = deferred_boundary_chain(t);
        let live = &mut self.element_resources.live;
        forget_deferred_chain(live, key);
        if let Some((ik, eik)) = deferred {
            live.deferred_boundary_chains.insert((ik, eik, key));
            live.deferred_boundary_chains_by_task.insert((key, ik, eik));
        }
        if defers {
            live.canceling_user_tasks.insert(triple);
            live.canceling_user_task_keys.insert(pair);
        } else {
            live.canceling_user_tasks.remove(&triple);
            live.canceling_user_task_keys.remove(&pair);
        }
        forget_slots(live, &pair);
        if let Some(slot) = slot {
            live.cancel_slots[slot as usize].insert(pair);
        }
        self.resync_task_listener_jobs(key);
    }
    /// Re-reads the retention of user task `task`'s live `canceling`
    /// listener jobs: a task entering or leaving its `canceling` chain moves
    /// them between [`LiveResourceIndex::jobs`] and
    /// [`LiveResourceIndex::retained_jobs`] (#3583).
    fn resync_task_listener_jobs(&mut self, task: Key) {
        let keys: Vec<Key> = self
            .element_resources
            .live
            .canceling_listener_jobs
            .range((task, Key::MIN)..=(task, Key::MAX))
            .map(|&(_, key)| key)
            .collect();
        for key in keys {
            self.resync_live_job(key);
        }
    }
    /// Re-reads the [`CancelSlot`]s of every instance of process `process_id`
    /// with a live user task: a deployment or deletion of that process id
    /// re-points the latest-by-id definition that a legacy unpinned instance
    /// (or one whose pinned version is gone) resolves through
    /// [`State::definition_for`], so its cached slots must follow (#3583
    /// review). Visits each such instance once, `O(log n)` per step, and
    /// re-reads only the ones whose resolved definition can have changed:
    /// those pinned to `changed_key` (the version just installed or
    /// deleted) and those resolving by id (unpinned, or pinned to a version
    /// no longer retained).
    pub fn resync_cancel_slots_of_process(&mut self, process_id: &str, changed_key: Key) {
        let mut affected: Vec<Key> = Vec::new();
        let mut cursor: Option<Key> = None;
        loop {
            let next = {
                let set = &self.element_resources.live.user_tasks;
                match cursor {
                    None => set.iter().next(),
                    Some(ik) if ik == Key::MAX => None,
                    Some(ik) => set.range((ik + 1, Key::MIN)..).next(),
                }
                .map(|&(ik, _)| ik)
            };
            let Some(ik) = next else { break };
            if self.instances.get(&ik).is_some_and(|i| {
                i.process_id == process_id
                    && (i.process_definition_key == 0
                        || i.process_definition_key == changed_key
                        || !self
                            .process_versions
                            .contains_key(&i.process_definition_key))
            }) {
                affected.push(ik);
            }
            cursor = Some(ik);
        }
        for ik in affected {
            self.resync_cancel_slots_of(ik);
        }
    }
    /// Whether live user task `t` sits in cancel slot `slot` (#3583).
    pub fn in_cancel_slot(&self, t: &UserTask, slot: CancelSlot) -> bool {
        self.element_resources.live.cancel_slots[slot as usize].contains(&t.live_pair())
    }
    /// Re-reads the [`CancelSlot`] of every live user task of instance `ik`:
    /// a migration re-points the instance to another definition (#3583).
    pub fn resync_cancel_slots_of(&mut self, ik: Key) {
        let keys: Vec<Key> = self
            .element_resources
            .live
            .user_tasks
            .range((ik, Key::MIN)..=(ik, Key::MAX))
            .map(|&(_, key)| key)
            .collect();
        for key in keys {
            self.resync_cancel_slot(key);
        }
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
        resync_job(
            &self.jobs,
            &self.user_tasks,
            &mut self.element_resources.live,
            key,
        );
    }
    /// Re-reads timer `key`'s liveness into the live index (#2821).
    pub fn resync_live_timer(&mut self, key: Key) {
        resync_live(&self.timers, &mut self.element_resources.live.timers, key);
        self.resync_armed_timer(key);
    }
    /// Keeps timer `key` in the element / instance index iff it is armed
    /// (#3441). A repeating timer retains one `Triggered` record per fire,
    /// and every reader wants only the armed ones, so indexing the fire
    /// history would make each per-completion disarm `O(fires)`. Liveness is
    /// [`LiveOwned::is_live`], the rule [`derive_armed_timers`] uses too.
    fn resync_armed_timer(&mut self, key: Key) {
        let ix = &mut self.element_resources.timers;
        match self.timers.get(&key) {
            Some(t) if t.is_live() => ix.insert(pair(t)),
            Some(t) => {
                ix.remove(&pair(t));
            }
            None => {}
        }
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
        self.resync_cancel_slot(key);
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
    /// Whether a user task of instance `ik` other than `except` still runs a
    /// `canceling` chain deferring the interrupting boundary on element
    /// instance `eik`, in `O(log n)` (#3738): at most two index entries are
    /// visited whatever the number of chains.
    pub fn other_deferred_boundary_chain(&self, ik: Key, eik: Key, except: Key) -> bool {
        self.element_resources
            .live
            .deferred_boundary_chains
            .range((ik, eik, Key::MIN)..=(ik, eik, Key::MAX))
            .take(2)
            .any(|&(_, _, task)| task != except)
    }
    /// The live user tasks of instance `ik` running a `canceling` listener
    /// chain, ascending by key, walked from the live index so a lookup on an
    /// instance with none costs `O(log n)` (#3464 review).
    pub fn canceling_user_tasks_of(&self, ik: Key) -> impl Iterator<Item = &UserTask> + '_ {
        live_of(
            &self.user_tasks,
            &self.element_resources.live.canceling_user_task_keys,
            ik,
        )
    }
    /// Re-reads incident `key`'s liveness into the live index (#2821).
    pub fn resync_live_incident(&mut self, key: Key) {
        resync_live(
            &self.incidents,
            &mut self.element_resources.live.incidents,
            key,
        );
    }

    /// Live jobs of instance `ik`, ascending by key (#2821): the merge of
    /// its cancelable and its retained live jobs.
    pub fn live_jobs_of(&self, ik: Key) -> impl Iterator<Item = &Job> + '_ {
        merge_by_key(
            live_of(&self.jobs, &self.element_resources.live.jobs, ik),
            live_of(&self.jobs, &self.element_resources.live.retained_jobs, ik),
            |j| j.key,
        )
    }
    /// Live jobs of instance `ik` a cancel cancels outright (not retained by
    /// a running `canceling` chain), ascending by key (#3583).
    pub fn cancelable_jobs_of(&self, ik: Key) -> impl Iterator<Item = &Job> + '_ {
        live_of(&self.jobs, &self.element_resources.live.jobs, ik)
    }
    /// Live user tasks of instance `ik` in cancel slot `slot`, ascending
    /// by key (#3583).
    pub fn cancel_slot_tasks_of(
        &self,
        ik: Key,
        slot: CancelSlot,
    ) -> impl Iterator<Item = &UserTask> + '_ {
        live_of(
            &self.user_tasks,
            &self.element_resources.live.cancel_slots[slot as usize],
            ik,
        )
    }
    /// The live user tasks of instance `ik` in slots `a` or `b`, merged
    /// ascending by key (#3583).
    pub fn cancel_slots_tasks_of(
        &self,
        ik: Key,
        a: CancelSlot,
        b: CancelSlot,
    ) -> impl Iterator<Item = &UserTask> + '_ {
        merge_by_key(
            self.cancel_slot_tasks_of(ik, a),
            self.cancel_slot_tasks_of(ik, b),
            |t| t.key,
        )
    }
    /// The live user tasks of instance `ik` that an at-once cancel cancels
    /// outright, ascending by key (#3583 review): the `Free` slot, the
    /// `Plain` slot unless `globals` routes it into a `canceling` chain, and
    /// every task already running its `canceling` chain. Walks only those
    /// indexes, never the `Listening` tasks it skips.
    pub fn at_once_cancel_tasks_of(
        &self,
        ik: Key,
        globals: bool,
    ) -> impl Iterator<Item = &UserTask> + '_ {
        let running = live_of(
            &self.user_tasks,
            &self.element_resources.live.canceling_user_task_keys,
            ik,
        );
        let slots: Box<dyn Iterator<Item = &UserTask> + '_> = if globals {
            Box::new(self.cancel_slot_tasks_of(ik, CancelSlot::Free))
        } else {
            Box::new(self.cancel_slots_tasks_of(ik, CancelSlot::Free, CancelSlot::Plain))
        };
        merge_by_key(slots, running, |t| t.key)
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
            ix.provenance_jobs.remove(&(v.instance_key, v.key));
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
        forget_live(&mut ix.live.retained_jobs, removed.jobs);
        for j in removed.jobs {
            if let Some(task) = canceling_listener_of(j) {
                ix.live.canceling_listener_jobs.remove(&(task, j.key));
            }
        }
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
            forget_slots(&mut ix.live, &t.live_pair());
        }
        for t in removed.user_tasks {
            ix.live.canceling_user_tasks.remove(&canceling_triple(t));
            ix.live.canceling_user_task_keys.remove(&t.live_pair());
            forget_deferred_chain(&mut ix.live, t.key);
        }
        forget_live(&mut ix.live.incidents, removed.incidents);
        for v in removed.user_tasks {
            ix.user_tasks.remove(&(v.instance_key, v.key));
        }
        for t in removed.user_tasks {
            self.resync_task_listener_jobs(t.key);
        }
    }

    /// The element index derived from the resource maps: the single
    /// derivation shared by the rebuild and the drift assertion.
    pub fn derive_element_resource_index(&self) -> ElementResourceIndex {
        ElementResourceIndex {
            jobs: self.jobs.values().map(pair).collect(),
            timers: derive_armed_timers(&self.timers),
            message_subscriptions: derive(&self.message_subscriptions),
            signal_subscriptions: derive(&self.signal_subscriptions),
            conditional_subscriptions: derive(&self.conditional_subscriptions),
            provenance_jobs: self
                .jobs
                .values()
                .filter(|j| !j.secret_provenance.is_empty())
                .map(|j| (j.instance_key, j.key))
                .collect(),
            live: LiveResourceIndex {
                jobs: self
                    .jobs
                    .values()
                    .filter(|j| j.is_live() && !retains_job(j, &self.user_tasks))
                    .map(LiveOwned::live_pair)
                    .collect(),
                retained_jobs: self
                    .jobs
                    .values()
                    .filter(|j| retains_job(j, &self.user_tasks))
                    .map(LiveOwned::live_pair)
                    .collect(),
                timers: derive_live(&self.timers),
                message_subscriptions: derive_live(&self.message_subscriptions),
                signal_subscriptions: derive_live(&self.signal_subscriptions),
                conditional_subscriptions: derive_live(&self.conditional_subscriptions),
                user_tasks: derive_live(&self.user_tasks),
                cancel_slots: [CancelSlot::Free, CancelSlot::Plain, CancelSlot::Listening].map(
                    |slot| {
                        self.user_tasks
                            .values()
                            .filter(|t| self.cancel_slot(t) == Some(slot))
                            .map(LiveOwned::live_pair)
                            .collect()
                    },
                ),
                canceling_listener_jobs: self
                    .jobs
                    .values()
                    .filter(|j| j.is_live())
                    .filter_map(|j| canceling_listener_of(j).map(|task| (task, j.key)))
                    .collect(),
                incidents: derive_live(&self.incidents),
                canceling_user_tasks: self
                    .user_tasks
                    .values()
                    .filter(|t| defers_canceling(t))
                    .map(canceling_triple)
                    .collect(),
                canceling_user_task_keys: self
                    .user_tasks
                    .values()
                    .filter(|t| defers_canceling(t))
                    .map(LiveOwned::live_pair)
                    .collect(),
                deferred_boundary_chains: self
                    .user_tasks
                    .values()
                    .filter_map(|t| deferred_boundary_chain(t).map(|(ik, eik)| (ik, eik, t.key)))
                    .collect(),
                deferred_boundary_chains_by_task: self
                    .user_tasks
                    .values()
                    .filter_map(|t| deferred_boundary_chain(t).map(|(ik, eik)| (t.key, ik, eik)))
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

    /// Armed timers owned by instance `ik` (#3441), ascending by key (#3010).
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

/// Whether `element_id` names a user-task ad-hoc tool of `process` (#3383):
/// pruned from the executable graph, kept only in its container's catalog.
pub fn is_adhoc_user_task_tool(
    process: &crate::model::ProcessDefinition,
    element_id: &str,
) -> bool {
    if process.adhoc.iter().any(|d| d.container_id == element_id) {
        return false;
    }
    process.adhoc.iter().any(|d| {
        d.tools.iter().any(|t| {
            t.element_id == element_id && matches!(t.kind, crate::model::AdHocToolKind::UserTask(_))
        })
    })
}
