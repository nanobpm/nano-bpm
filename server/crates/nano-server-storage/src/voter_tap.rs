//! The committed-entry queue a voter's projector reads (#4603, ADR 0075 §7).
//!
//! [`Journal::commit_raft_entry`](crate::journal::Journal::commit_raft_entry)
//! pushes each applied Raft entry here, in log order, and never waits: a slow
//! projector cannot hold back commits. The queue is bounded by events and by
//! bytes. Past a bound it drops its OLDEST entries, so the projector finds that
//! the next entry does not follow its cursor and marks its store incomplete,
//! instead of skipping the lost entries silently.

use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::Duration;

use nanobpmn_engine_core::{Event, ExportingPhase};

/// Default bound on queued events per partition.
pub const DEFAULT_QUEUE_EVENTS: usize = 500_000;
/// Bound on the bytes queued per partition, as [`TapEntry::bytes`] counts
/// them. A few large variables reach it long before the event bound.
pub const DEFAULT_QUEUE_BYTES: usize = 256 * 1024 * 1024;
/// [`VoterTap::take`] stops at this many bytes: what the projector took is no
/// longer in the queue's bound, and it keeps that through a pause or a gap.
const TAKE_BYTES: usize = 16 * 1024 * 1024;

/// One committed entry, as the projector takes it.
#[derive(Clone, Debug)]
pub struct TapEntry {
    /// The last non-blank entry applied before this one (`None`: the first).
    pub prev: Option<u64>,
    pub index: u64,
    pub events: Arc<Vec<Event>>,
    /// What the entry is charged with: the size of its journal records and of
    /// its events themselves. An estimate of the memory it keeps.
    pub bytes: usize,
}

/// What the projector takes from the tap.
#[derive(Clone, Debug)]
pub enum TapItem {
    Entry(TapEntry),
    /// The engine adopted a snapshot at this index: the entries up to it were
    /// never applied here, so no projection can follow from the log.
    /// `None`: the snapshot holds no applied entry.
    Adopted(Option<u64>),
}

/// The exporting-phase changes in `events`, in order, each with the revision
/// of the request that made it.
pub(crate) fn phase_changes(events: &[Event]) -> impl Iterator<Item = (ExportingPhase, u64)> {
    events.iter().filter_map(|e| match e {
        Event::ExportingPhaseSet { phase, revision } => Some((*phase, *revision)),
        _ => None,
    })
}

/// How an entry relates to a store's cursor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Follows {
    /// Already projected: skip it.
    Projected,
    /// The next entry: project it.
    Next,
    /// Entries between the cursor and this one are missing.
    Gap,
}

/// Classifies entry `index`, applied after `prev`, against `cursor` (the last
/// entry the store projected; `None` for an empty store).
pub fn follows(cursor: Option<u64>, prev: Option<u64>, index: u64) -> Follows {
    if cursor.is_some_and(|c| index <= c) {
        Follows::Projected
    } else if prev > cursor {
        // `None < Some(_)`: an empty store follows only from the first entry.
        Follows::Gap
    } else {
        Follows::Next
    }
}

/// Called once, on the engine's thread and before the adopted base is
/// durable, when a watched partition's own projection misses entries.
type OnGap = Box<dyn FnOnce() + Send>;

/// A tap over a partition this node projects otherwise (its owned shard):
/// nothing is queued until an adopted snapshot skips entries.
struct Watch {
    last: Option<u64>,
    on_gap: OnGap,
}

#[derive(Default)]
struct Queue {
    items: VecDeque<TapItem>,
    events: usize,
    bytes: usize,
    dropped: u64,
    closed: bool,
    watch: Option<Watch>,
    /// What the projector's store holds even after a power loss.
    durable: Durable,
    /// Log cleanup waits for the store to hold this entry durably.
    log_wanted: Option<u64>,
    /// The projector stopped at missing entries: only a copy helps it.
    stalled: bool,
    /// Times log cleanup went ahead of this projection.
    overruns: u64,
    /// The hard pause in effect after the newest entry.
    pause: Option<Pause>,
    /// The newest exporting request seen: a replayed older one is ignored.
    phase_revision: u64,
    /// Exporting was last not hard-paused after this entry: an earlier pause
    /// no longer holds the entries up to it.
    released: Option<u64>,
}

/// What a projector's store still holds after a power loss. The store commits
/// without a sync, so its cursor can be ahead of this.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Durable {
    /// The last entry it holds.
    pub cursor: Option<u64>,
    /// The hard pause it recorded: revision and boundary.
    pub pause: Option<(u64, u64)>,
}

/// A hard exporting pause.
#[derive(Clone, Copy)]
struct Pause {
    revision: u64,
    /// The last entry to project while it is in effect.
    index: Option<u64>,
}

impl Queue {
    /// Counts `entry` in. Every entry in `items` is counted exactly once.
    fn charge(&mut self, entry: &TapEntry) {
        self.events = self.events.saturating_add(entry.events.len());
        self.bytes = self.bytes.saturating_add(entry.bytes);
    }

    /// Counts `entry`, which left `items`, out again.
    fn discharge(&mut self, entry: &TapEntry) {
        self.events = self.events.saturating_sub(entry.events.len());
        self.bytes = self.bytes.saturating_sub(entry.bytes);
    }

    fn clear(&mut self) {
        self.items.clear();
        self.events = 0;
        self.bytes = 0;
    }

    /// Exporting is in `phase` after entry `index`. `seen`: every entry up to
    /// it passed through here, so no resume can have gone unnoticed.
    fn set_phase(&mut self, index: Option<u64>, phase: ExportingPhase, revision: u64, seen: bool) {
        if revision < self.phase_revision {
            return;
        }
        self.phase_revision = revision;
        if phase == ExportingPhase::Paused {
            // Pausing again keeps the boundary of the pause in effect. With
            // entries unseen, only the same request is surely the same pause.
            let index = self
                .pause
                .filter(|p| seen || p.revision == revision)
                .map_or(index, |p| p.index);
            self.pause = Some(Pause { revision, index });
        } else {
            self.pause = None;
            self.released = self.released.max(index);
        }
    }

    /// Whether the pause in effect keeps entry `index` from being projected.
    fn holds(&self, index: u64) -> bool {
        self.pause
            .is_some_and(|p| p.index < Some(index) && self.released < Some(index))
    }
}

/// A bounded, never-blocking queue between one partition's journal and its
/// projector.
pub struct VoterTap {
    queue: Mutex<Queue>,
    ready: Condvar,
    limit: usize,
    byte_limit: usize,
}

impl VoterTap {
    pub fn new(limit: usize) -> Self {
        Self {
            queue: Mutex::new(Queue::default()),
            ready: Condvar::new(),
            limit: limit.max(1),
            byte_limit: DEFAULT_QUEUE_BYTES,
        }
    }

    #[cfg(test)]
    fn with_byte_limit(mut self, byte_limit: usize) -> Self {
        self.byte_limit = byte_limit;
        self
    }

    /// A tap that queues nothing until a snapshot past `last` is adopted;
    /// `on_gap` runs then, and the queue starts at that adoption.
    pub fn watching(limit: usize, last: Option<u64>, on_gap: OnGap) -> Self {
        let tap = Self::new(limit);
        tap.lock().watch = Some(Watch { last, on_gap });
        tap
    }

    /// Whether the tap only watches for skipped entries.
    pub fn is_watching(&self) -> bool {
        self.lock().watch.is_some()
    }

    /// The projector's progress: what its store holds durably, and whether it
    /// stopped at missing entries.
    pub fn note_projected(&self, durable: Durable, stalled: bool) {
        let mut q = self.lock();
        q.durable = durable;
        q.stalled = stalled;
    }

    /// Whether log cleanup waits for a store that ends at `cursor` to be
    /// synced. Asked once per request: [`Self::holds_log`] asks again.
    pub(crate) fn take_sync_request(&self, cursor: Option<u64>) -> bool {
        let mut q = self.lock();
        let due = q.log_wanted.is_some_and(|wanted| cursor >= Some(wanted));
        if due {
            q.log_wanted = None;
        }
        due
    }

    /// Whether removing the log up to `index` would take entries the
    /// projection still needs after a restart, also one after a power loss. If
    /// so, asks the projector to sync its store. A projection that already
    /// stopped at a gap needs a copy, not the log.
    pub fn holds_log(&self, index: u64) -> bool {
        let mut q = self.lock();
        // A pause can last for days: the entries it holds are not waited for.
        // The log then no longer tells where the pause began, so the store
        // must. Revision 0 is an older release's pause, which is not recorded.
        let (wanted, pause) = match q.pause {
            Some(Pause {
                revision,
                index: Some(start),
            }) if start < index => (Some(start), (revision > 0).then_some((revision, start))),
            Some(Pause { index: None, .. }) => (None, None),
            _ => (Some(index), None),
        };
        let held = q.watch.is_none()
            && !q.closed
            && !q.stalled
            && (q.durable.cursor < wanted || (pause.is_some() && q.durable.pause != pause));
        q.log_wanted = wanted.filter(|_| held);
        held
    }

    /// Records the partition's exporting phase as of its applied entry
    /// `index`, for changes that never pass through here as entries.
    pub fn sync_phase(&self, index: Option<u64>, phase: ExportingPhase, revision: u64) {
        self.lock().set_phase(index, phase, revision, false);
        self.ready.notify_all();
    }

    /// Restores where pause `revision` began, which the store recorded: a
    /// snapshot taken during a pause tells only that there is one. Ignored
    /// when a newer request was seen.
    pub fn restore_pause(&self, index: u64, revision: u64) {
        let mut q = self.lock();
        if revision > q.phase_revision {
            q.phase_revision = revision;
            q.pause = Some(Pause {
                revision,
                index: Some(index),
            });
        }
    }

    /// The revision of the hard pause in effect after the newest entry.
    pub fn pause(&self) -> Option<u64> {
        self.lock().pause.map(|p| p.revision)
    }

    /// The revision of the hard pause in effect, once a store that ends at
    /// `cursor` holds everything before it.
    pub fn pause_reached(&self, cursor: Option<u64>) -> Option<u64> {
        self.reached_pause(cursor).map(|(revision, _)| revision)
    }

    /// [`Self::pause_reached`] with the last entry before the pause.
    pub(crate) fn reached_pause(&self, cursor: Option<u64>) -> Option<(u64, Option<u64>)> {
        let pause = self.lock().pause?;
        (cursor >= pause.index).then_some((pause.revision, pause.index))
    }

    /// Whether a hard pause keeps entry `index` from being projected.
    pub fn is_held(&self, index: u64) -> bool {
        self.lock().holds(index)
    }

    /// Waits up to `wait` until no pause holds entry `index` or the tap
    /// closes.
    pub fn wait_released(&self, index: u64, wait: Duration) {
        let _ = self
            .ready
            .wait_timeout_while(self.lock(), wait, |q| q.holds(index) && !q.closed)
            .unwrap_or_else(|e| e.into_inner());
    }

    /// Records that log cleanup no longer waited for this projection.
    pub fn note_overrun(&self) {
        let mut q = self.lock();
        q.overruns = q.overruns.saturating_add(1);
    }

    /// Times log cleanup went ahead of this projection since start.
    pub fn overruns(&self) -> u64 {
        self.lock().overruns
    }

    fn lock(&self) -> MutexGuard<'_, Queue> {
        self.queue.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// [`Self::push_sized_entry`] for tests that do not depend on the size.
    #[cfg(test)]
    pub(crate) fn push_entry(&self, prev: Option<u64>, index: u64, events: Arc<Vec<Event>>) {
        self.push_sized_entry(prev, index, events, 0);
    }

    /// Queues one applied entry, whose journal records take `record_bytes`.
    /// Drops the oldest items past a bound, but always keeps the newest, so a
    /// lost entry shows as a gap. This also bounds what a long hard pause keeps
    /// in memory: the partition owner's journal keeps all of it, and a copy of
    /// the owner's store fills the gap.
    pub fn push_sized_entry(
        &self,
        prev: Option<u64>,
        index: u64,
        events: Arc<Vec<Event>>,
        record_bytes: usize,
    ) {
        let mut q = self.lock();
        if q.closed {
            return;
        }
        for (phase, revision) in phase_changes(&events) {
            q.set_phase(Some(index), phase, revision, true);
        }
        if let Some(watch) = &mut q.watch {
            watch.last = Some(index);
            return;
        }
        let bytes = std::mem::size_of_val(events.as_slice()).saturating_add(record_bytes);
        let entry = TapEntry {
            prev,
            index,
            events,
            bytes,
        };
        q.charge(&entry);
        q.items.push_back(TapItem::Entry(entry));
        while (q.events > self.limit || q.bytes > self.byte_limit) && q.items.len() > 1 {
            // Only entries go: a lost one shows as a gap, a lost
            // adoption would not.
            let Some(oldest) = q.items.iter().position(|i| matches!(i, TapItem::Entry(_))) else {
                break;
            };
            if oldest + 1 == q.items.len() {
                break;
            }
            if let Some(TapItem::Entry(lost)) = q.items.remove(oldest) {
                q.discharge(&lost);
                q.dropped = q.dropped.saturating_add(1);
            }
        }
        drop(q);
        self.ready.notify_one();
    }

    /// The engine adopted a snapshot at `index`, taken in exporting phase
    /// `phase`. Entries queued before it are superseded.
    pub fn push_adopted(&self, index: Option<u64>, phase: ExportingPhase, revision: u64) {
        let mut q = self.lock();
        if q.closed {
            return;
        }
        q.set_phase(index, phase, revision, false);
        let mut on_gap = None;
        if let Some(watch) = q.watch.take() {
            if index <= watch.last {
                q.watch = Some(watch);
                return;
            }
            on_gap = Some(watch.on_gap);
        }
        q.clear();
        q.items.push_back(TapItem::Adopted(index));
        drop(q);
        self.ready.notify_one();
        if let Some(on_gap) = on_gap {
            on_gap();
        }
    }

    /// Takes up to `max_events` events' worth of items (at least one item), or
    /// fewer when they are large ([`TAKE_BYTES`]), waiting up to `wait` for the
    /// first. Empty on timeout or once closed.
    pub fn take(&self, max_events: usize, wait: Duration) -> Vec<TapItem> {
        let q = self.lock();
        let (mut q, _) = self
            .ready
            .wait_timeout_while(q, wait, |q| q.items.is_empty() && !q.closed)
            .unwrap_or_else(|e| e.into_inner());
        let mut out = Vec::new();
        let mut taken = 0usize;
        let mut taken_bytes = 0usize;
        while taken < max_events && taken_bytes < TAKE_BYTES {
            let Some(item) = q.items.pop_front() else {
                break;
            };
            if let TapItem::Entry(e) = &item {
                taken = taken.saturating_add(e.events.len());
                taken_bytes = taken_bytes.saturating_add(e.bytes);
                q.discharge(e);
            }
            out.push(item);
        }
        out
    }

    /// Events queued and not yet taken.
    pub fn queued_events(&self) -> usize {
        self.lock().events
    }

    /// Bytes queued and not yet taken, as [`TapEntry::bytes`] counts them.
    pub fn queued_bytes(&self) -> usize {
        self.lock().bytes
    }

    /// Entries dropped at a bound since start.
    pub fn dropped_entries(&self) -> u64 {
        self.lock().dropped
    }

    /// Ends the projector's wait; later pushes are ignored.
    pub fn close(&self) {
        let mut q = self.lock();
        q.closed = true;
        q.clear();
        drop(q);
        self.ready.notify_all();
    }

    pub fn is_closed(&self) -> bool {
        self.lock().closed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn events(n: usize) -> Arc<Vec<Event>> {
        Arc::new(vec![Event::DeploymentInstallStagingCleared {}; n])
    }

    fn indices(items: &[TapItem]) -> Vec<u64> {
        items
            .iter()
            .map(|i| match i {
                TapItem::Entry(e) => e.index,
                TapItem::Adopted(i) => i.unwrap_or(0),
            })
            .collect()
    }

    /// Every cursor, prev and index up to a bound, against the definition: a
    /// store holds exactly the entries up to its cursor.
    #[test]
    fn an_entry_is_projected_only_when_nothing_before_it_is_missing() {
        let options = || std::iter::once(None).chain((0..6).map(Some));
        for cursor in options() {
            for prev in options() {
                for index in prev.map_or(0, |p| p + 1)..7 {
                    let want = if cursor >= Some(index) {
                        Follows::Projected
                    } else if prev <= cursor {
                        Follows::Next
                    } else {
                        Follows::Gap
                    };
                    assert_eq!(follows(cursor, prev, index), want);
                }
            }
        }
    }

    #[test]
    fn a_watched_partition_queues_nothing_until_a_snapshot_skips_entries() {
        let gaps = Arc::new(Mutex::new(0));
        let seen = Arc::clone(&gaps);
        let tap = VoterTap::watching(100, Some(3), Box::new(move || *seen.lock().unwrap() += 1));
        tap.push_entry(Some(3), 4, events(1));
        tap.push_adopted(Some(4), ExportingPhase::Exporting, 0);
        assert!(tap.is_watching(), "nothing was skipped");
        assert!(!tap.holds_log(9), "the owned shard has its own journal");
        assert!(tap.take(usize::MAX, Duration::ZERO).is_empty());
        tap.push_adopted(Some(9), ExportingPhase::Exporting, 0);
        tap.push_entry(Some(9), 10, events(1));
        assert_eq!(*gaps.lock().unwrap(), 1);
        assert_eq!(indices(&tap.take(usize::MAX, Duration::ZERO)), [9, 10]);
    }

    #[test]
    fn the_log_is_held_until_the_projection_covers_it_or_needs_a_copy() {
        let tap = VoterTap::new(100);
        assert!(tap.holds_log(5));
        let synced = Durable {
            cursor: Some(4),
            pause: None,
        };
        tap.note_projected(synced, false);
        assert!(!tap.holds_log(4));
        assert!(!tap.take_sync_request(Some(9)), "nothing waits");
        assert!(tap.holds_log(5));
        assert!(!tap.take_sync_request(Some(4)), "a sync would not help yet");
        assert!(tap.take_sync_request(Some(5)));
        assert!(!tap.take_sync_request(Some(5)), "one sync per request");
        tap.note_projected(synced, true);
        assert!(!tap.holds_log(5));
    }

    #[test]
    fn past_the_bound_the_oldest_entries_go_and_the_loss_shows_as_a_gap() {
        let tap = VoterTap::new(5);
        for i in 1..=4u64 {
            tap.push_entry(i.checked_sub(1).filter(|p| *p > 0), i, events(2));
        }
        assert_eq!((tap.queued_events(), tap.dropped_entries()), (4, 2));
        let items = tap.take(usize::MAX, Duration::ZERO);
        assert_eq!(indices(&items), [3, 4]);
        let TapItem::Entry(first) = &items[0] else {
            panic!("an entry");
        };
        assert_eq!(follows(None, first.prev, first.index), Follows::Gap);
    }

    /// 4,096 entries of 1 MiB are far below the event bound. Every way out of
    /// the queue gives the bytes back.
    #[test]
    fn large_entries_are_bounded_by_bytes_and_the_loss_shows_as_a_gap() {
        const MIB: usize = 1024 * 1024;
        let push = |tap: &VoterTap, range: std::ops::RangeInclusive<u64>| {
            for i in range {
                tap.push_sized_entry(i.checked_sub(1).filter(|p| *p > 0), i, events(1), MIB);
            }
        };
        let tap = VoterTap::new(DEFAULT_QUEUE_EVENTS);
        push(&tap, 1..=4096);
        assert!(tap.queued_bytes() <= DEFAULT_QUEUE_BYTES);
        assert!(tap.dropped_entries() > 0);

        // What the projector takes at once is bounded too.
        let mut taken = 0;
        let mut first = None;
        loop {
            let items = tap.take(usize::MAX, Duration::ZERO);
            let Some(TapItem::Entry(head)) = items.first() else {
                break;
            };
            first.get_or_insert((head.prev, head.index));
            assert!(items.len() * MIB <= TAKE_BYTES, "{} entries", items.len());
            taken += items.len();
        }
        assert_eq!(taken as u64 + tap.dropped_entries(), 4096);
        let (prev, index) = first.expect("the newest entries are kept");
        assert_eq!(follows(Some(1), prev, index), Follows::Gap);
        assert_eq!((tap.queued_events(), tap.queued_bytes()), (0, 0));

        let tap = VoterTap::new(100).with_byte_limit(3 * MIB);
        push(&tap, 1..=2);
        tap.push_adopted(Some(9), ExportingPhase::Exporting, 0);
        assert_eq!(tap.queued_bytes(), 0);
        push(&tap, 10..=14);
        let kept = indices(&tap.take(usize::MAX, Duration::ZERO));
        assert_eq!(kept, [9, 13, 14], "an adoption is never dropped");
        // The newest entry is delivered even when it alone is too large.
        tap.push_sized_entry(Some(14), 15, events(1), 9 * MIB);
        assert_eq!(indices(&tap.take(1, Duration::ZERO)), [15]);
        push(&tap, 16..=17);
        tap.close();
        assert_eq!(tap.queued_bytes(), 0);
    }

    #[test]
    fn a_hard_pause_holds_what_follows_it_until_resume() {
        let set = |phase, revision| Arc::new(vec![Event::ExportingPhaseSet { phase, revision }]);
        let tap = VoterTap::new(4);
        tap.push_entry(None, 5, set(ExportingPhase::Paused, 7));
        assert_eq!(tap.pause(), Some(7));
        assert!(!tap.is_held(5) && tap.is_held(6));
        assert_eq!(tap.pause_reached(Some(4)), None);
        assert_eq!(tap.pause_reached(Some(5)), Some(7));
        assert!(tap.holds_log(9), "up to the pause the log is needed");
        let synced = |pause| Durable {
            cursor: Some(5),
            pause,
        };
        tap.note_projected(synced(None), false);
        assert!(!tap.holds_log(5), "the log still has the pause");
        assert!(tap.holds_log(9), "nothing else tells where the pause began");
        tap.note_projected(synced(Some((7, 5))), false);
        assert!(!tap.holds_log(9), "the log does not wait for a resume");

        // Pausing again does not move the boundary.
        tap.push_entry(Some(5), 6, set(ExportingPhase::Paused, 8));
        assert!(tap.is_held(6));
        assert_eq!(tap.pause_reached(Some(5)), Some(8));
        assert!(tap.holds_log(9), "the store names the earlier request");
        tap.note_projected(synced(Some((8, 5))), false);
        assert!(!tap.holds_log(9));

        // A rebuilt replica applies its log again: older changes are ignored.
        tap.sync_phase(Some(3), ExportingPhase::Exporting, 2);
        tap.push_entry(None, 5, set(ExportingPhase::Paused, 7));
        assert_eq!(tap.pause(), Some(8));

        for i in 7..=20u64 {
            tap.push_entry(Some(i - 1), i, events(2));
        }
        assert!(tap.queued_events() <= 4, "a long pause stays bounded");
        tap.push_entry(Some(20), 21, set(ExportingPhase::Exporting, 9));
        assert_eq!(tap.pause(), None);
        assert!(!tap.is_held(6));
        tap.push_entry(Some(21), 22, set(ExportingPhase::Paused, 10));
        assert!(!tap.is_held(20) && !tap.is_held(22) && tap.is_held(23));
    }

    #[test]
    fn an_entry_larger_than_the_bound_is_still_delivered() {
        let tap = VoterTap::new(1);
        tap.push_entry(None, 1, events(9));
        assert_eq!(indices(&tap.take(1, Duration::ZERO)), [1]);
        assert_eq!(tap.queued_events(), 0);
    }

    #[test]
    fn an_adopted_snapshot_supersedes_the_queued_entries() {
        let tap = VoterTap::new(100);
        tap.push_entry(None, 1, events(1));
        tap.push_adopted(Some(9), ExportingPhase::Exporting, 0);
        tap.push_entry(Some(9), 10, events(1));
        let items = tap.take(100, Duration::ZERO);
        assert!(matches!(items[0], TapItem::Adopted(Some(9))));
        assert_eq!(indices(&items), [9, 10]);
    }

    #[test]
    fn closing_wakes_the_projector() {
        let tap = Arc::new(VoterTap::new(10));
        let waiter = {
            let tap = Arc::clone(&tap);
            std::thread::spawn(move || tap.take(1, Duration::from_secs(60)).len())
        };
        tap.close();
        assert_eq!(waiter.join().expect("the waiter ends"), 0);
        tap.push_entry(None, 1, events(1));
        assert_eq!(tap.queued_events(), 0);
    }

    /// The journal feeds its tap every applied entry with its predecessor, and
    /// tells it when a snapshot replaces the entries it never applied.
    #[test]
    fn the_journal_feeds_entries_in_order_and_reports_an_adopted_snapshot() {
        let mut journal = crate::journal::Journal::in_memory_partition(1);
        let tap = Arc::new(VoterTap::new(100));
        assert_eq!(journal.set_voter_tap(Arc::clone(&tap)), None);
        let state = "s".repeat(10_000);
        for index in [2, 5] {
            journal.begin_raft_entry();
            let _ = journal
                .commit_raft_entry(index, state.clone())
                .expect("the entry commits");
        }
        assert!(tap.queued_bytes() > 2 * state.len(), "their content counts");
        let steps: Vec<_> = tap
            .take(usize::MAX, Duration::ZERO)
            .iter()
            .map(|i| match i {
                TapItem::Entry(e) => (e.prev, e.index),
                other => panic!("an entry, not {other:?}"),
            })
            .collect();
        assert_eq!(steps, [(None, 2), (Some(2), 5)]);

        let mut snapshot = journal.engine().snapshot();
        snapshot.raft_applied = Some((9, String::new()));
        journal
            .adopt_snapshot_as_base(snapshot, None)
            .expect("the snapshot is adopted");
        let items = tap.take(usize::MAX, Duration::ZERO);
        assert!(
            matches!(items.as_slice(), [TapItem::Adopted(Some(9))]),
            "{items:?}"
        );
    }

    /// A snapshot that ends in blank entries skips nothing before them: the
    /// adoption and every entry after it name the last journaled one.
    #[test]
    fn blank_entries_at_a_snapshots_end_are_not_reported_as_skipped() {
        let mut journal = crate::journal::Journal::in_memory_partition(1);
        let mut snapshot = journal.engine().snapshot();
        snapshot.raft_applied = Some((11, r#"{"journaled_index":10}"#.into()));
        let tap = Arc::new(VoterTap::new(100));
        journal.set_voter_tap(Arc::clone(&tap));
        journal
            .adopt_snapshot_as_base(snapshot, None)
            .expect("the snapshot is adopted");
        assert_eq!(journal.raft_applied().map(|(i, _)| i), Some(11));
        assert_eq!(journal.set_voter_tap(Arc::clone(&tap)), Some(10));
        journal.begin_raft_entry();
        let _ = journal
            .commit_raft_entry(12, String::new())
            .expect("the entry commits");
        let items = tap.take(usize::MAX, Duration::ZERO);
        let [TapItem::Adopted(Some(10)), TapItem::Entry(next)] = items.as_slice() else {
            panic!("{items:?}");
        };
        assert_eq!((next.prev, next.index), (Some(10), 12));
        assert_eq!(journal.last_journaled_entry(), Some(12));
    }
}
