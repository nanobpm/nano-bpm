//! The committed-entry queue a voter's projector reads (#4603, ADR 0075 §7).
//!
//! [`Journal::commit_raft_entry`](crate::journal::Journal::commit_raft_entry)
//! pushes each applied Raft entry here, in log order, and never waits: a slow
//! projector cannot hold back commits. The queue is bounded by events. Past
//! the bound it drops its OLDEST entries, so the projector finds that the next
//! entry does not follow its cursor and marks its store incomplete, instead of
//! skipping the lost entries silently.

use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::Duration;

use nanobpmn_engine_core::Event;

/// Default bound on queued events per partition.
pub const DEFAULT_QUEUE_EVENTS: usize = 500_000;

/// One committed entry, as the projector takes it.
#[derive(Clone, Debug)]
pub struct TapEntry {
    /// The last non-blank entry applied before this one (`None`: the first).
    pub prev: Option<u64>,
    pub index: u64,
    pub events: Arc<Vec<Event>>,
}

/// What the projector takes from the tap.
#[derive(Clone, Debug)]
pub enum TapItem {
    Entry(TapEntry),
    /// The engine adopted a snapshot at this index: the entries up to it were
    /// never applied here, so no projection can follow from the log.
    /// `None`: the snapshot holds no applied entry.
    Adopted(Option<u64>),
    /// Definitions installed outside the partition's log.
    Definitions(Arc<Vec<Event>>),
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
    dropped: u64,
    closed: bool,
    watch: Option<Watch>,
    /// The last entry the projector's store holds.
    projected: Option<u64>,
    /// The projector stopped at missing entries: only a copy helps it.
    stalled: bool,
    /// Times log cleanup went ahead of this projection.
    overruns: u64,
}

/// A bounded, never-blocking queue between one partition's journal and its
/// projector.
pub struct VoterTap {
    queue: Mutex<Queue>,
    ready: Condvar,
    limit: usize,
}

impl VoterTap {
    pub fn new(limit: usize) -> Self {
        Self {
            queue: Mutex::new(Queue::default()),
            ready: Condvar::new(),
            limit: limit.max(1),
        }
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

    /// The projector's progress: the last entry its store holds, and whether
    /// it stopped at missing entries.
    pub fn note_projected(&self, cursor: Option<u64>, stalled: bool) {
        let mut q = self.lock();
        q.projected = cursor;
        q.stalled = stalled;
    }

    /// Whether removing the log up to `index` would take entries the
    /// projection still needs after a restart. A projection that already
    /// stopped at a gap needs a copy, not the log.
    pub fn holds_log(&self, index: u64) -> bool {
        let q = self.lock();
        q.watch.is_none() && !q.closed && !q.stalled && q.projected < Some(index)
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

    /// Queues one applied entry. Drops the oldest items past the bound, but
    /// always keeps the newest, so a lost entry shows as a gap.
    pub fn push_entry(&self, prev: Option<u64>, index: u64, events: Arc<Vec<Event>>) {
        let mut q = self.lock();
        if q.closed {
            return;
        }
        if let Some(watch) = &mut q.watch {
            watch.last = Some(index);
            return;
        }
        q.events = q.events.saturating_add(events.len());
        q.items.push_back(TapItem::Entry(TapEntry {
            prev,
            index,
            events,
        }));
        while q.events > self.limit && q.items.len() > 1 {
            // Only entries go: a lost one shows as a gap, a lost definition
            // or adoption would not.
            let Some(oldest) = q.items.iter().position(|i| matches!(i, TapItem::Entry(_))) else {
                break;
            };
            if oldest + 1 == q.items.len() {
                break;
            }
            if let Some(TapItem::Entry(lost)) = q.items.remove(oldest) {
                q.events = q.events.saturating_sub(lost.events.len());
                q.dropped = q.dropped.saturating_add(1);
            }
        }
        drop(q);
        self.ready.notify_one();
    }

    /// The engine adopted a snapshot at `index`. Entries queued before it are
    /// superseded.
    pub fn push_adopted(&self, index: Option<u64>) {
        let mut q = self.lock();
        if q.closed {
            return;
        }
        let mut on_gap = None;
        if let Some(watch) = q.watch.take() {
            if index <= watch.last {
                q.watch = Some(watch);
                return;
            }
            on_gap = Some(watch.on_gap);
        }
        q.items.retain(|i| matches!(i, TapItem::Definitions(_)));
        q.events = 0;
        q.items.push_back(TapItem::Adopted(index));
        drop(q);
        self.ready.notify_one();
        if let Some(on_gap) = on_gap {
            on_gap();
        }
    }

    /// Queues definitions installed outside the log.
    pub fn push_definitions(&self, events: Arc<Vec<Event>>) {
        let mut q = self.lock();
        if q.closed || q.watch.is_some() || events.is_empty() {
            return;
        }
        q.items.push_back(TapItem::Definitions(events));
        drop(q);
        self.ready.notify_one();
    }

    /// Takes up to `max_events` events' worth of items (at least one item),
    /// waiting up to `wait` for the first. Empty on timeout or once closed.
    pub fn take(&self, max_events: usize, wait: Duration) -> Vec<TapItem> {
        let q = self.lock();
        let (mut q, _) = self
            .ready
            .wait_timeout_while(q, wait, |q| q.items.is_empty() && !q.closed)
            .unwrap_or_else(|e| e.into_inner());
        let mut out = Vec::new();
        let mut taken = 0usize;
        while taken < max_events {
            let Some(item) = q.items.pop_front() else {
                break;
            };
            if let TapItem::Entry(e) = &item {
                taken = taken.saturating_add(e.events.len());
                q.events = q.events.saturating_sub(e.events.len());
            }
            out.push(item);
        }
        out
    }

    /// Events queued and not yet taken.
    pub fn queued_events(&self) -> usize {
        self.lock().events
    }

    /// Entries dropped at the bound since start.
    pub fn dropped_entries(&self) -> u64 {
        self.lock().dropped
    }

    /// Ends the projector's wait; later pushes are ignored.
    pub fn close(&self) {
        let mut q = self.lock();
        q.closed = true;
        q.items.clear();
        q.events = 0;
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
                TapItem::Definitions(_) => 0,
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
        tap.push_adopted(Some(4));
        assert!(tap.is_watching(), "nothing was skipped");
        assert!(!tap.holds_log(9), "the owned shard has its own journal");
        assert!(tap.take(usize::MAX, Duration::ZERO).is_empty());
        tap.push_adopted(Some(9));
        tap.push_entry(Some(9), 10, events(1));
        assert_eq!(*gaps.lock().unwrap(), 1);
        assert_eq!(indices(&tap.take(usize::MAX, Duration::ZERO)), [9, 10]);
    }

    #[test]
    fn the_log_is_held_until_the_projection_covers_it_or_needs_a_copy() {
        let tap = VoterTap::new(100);
        assert!(tap.holds_log(5));
        tap.note_projected(Some(4), false);
        assert!(tap.holds_log(5));
        assert!(!tap.holds_log(4));
        tap.note_projected(Some(4), true);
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
        tap.push_adopted(Some(9));
        tap.push_entry(Some(9), 10, events(1));
        let items = tap.take(100, Duration::ZERO);
        assert!(matches!(items[0], TapItem::Adopted(Some(9))));
        assert_eq!(indices(&items), [9, 10]);
    }

    #[test]
    fn definitions_survive_the_bound_and_an_adoption() {
        let tap = VoterTap::new(2);
        tap.push_definitions(events(1));
        for i in 1..=5u64 {
            tap.push_entry(Some(i - 1), i, events(2));
        }
        tap.push_adopted(Some(5));
        let items = tap.take(100, Duration::ZERO);
        assert!(matches!(items[0], TapItem::Definitions(_)));
        assert!(matches!(items[1], TapItem::Adopted(Some(5))));
        assert_eq!(items.len(), 2);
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
        for index in [2, 5] {
            journal.begin_raft_entry();
            let _ = journal
                .commit_raft_entry(index, String::new())
                .expect("the entry commits");
        }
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
}
