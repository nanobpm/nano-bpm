//! Remote-mode restart under a saturated transport with a concurrent snapshot
//! install (#2775, follow-up of https://github.com/nanobpm/nano-bpm/pull/2669).
//!
//! The helper-level tests in `remote_sink.rs` pin each piece of the remote
//! exporter alone. This test runs them together, on real threads, across
//! repeated crashes and restarts of one partition over a file-backed watermark
//! store:
//!
//! * an **engine** thread appends to the journal step by step and, once per
//!   run, adopts a Raft snapshot (its position jumps ahead in one step, and the
//!   instances the snapshot no longer holds vanish without a terminal event:
//!   both journal terminals it jumps past, and orphan keys that never get one);
//! * an **exporter** thread redelivers the unacknowledged boot tail (seeded by
//!   `active_at_watermark`), marks the boot redelivered, then exports new
//!   events through `RemoteSink`, publishing each outcome to the in-flight
//!   gauge before calling `outcome_published`;
//! * a **transport** with a two-slot queue and several slow delivery workers is
//!   saturated: `send` blocks, and acks arrive out of order;
//! * a **reconcile** thread runs the in-flight sweep against the engine's live
//!   set while the snapshot is adopted (candidates first, then the live set,
//!   then the drain fence, as the runtime does; the fence is the upstream
//!   exporter queue, like the runtime's `exporter_queue_drained`);
//! * an **observer** thread polls the ack-gated watermark and acts as the
//!   compactor, deleting journal entries up to it; every restart reads its
//!   boot tail back from the surviving entries.
//!
//! The in-flight gauge mirrors production: unsigned and saturating, seeded at
//! boot with the recovered live count, with no boot-tail delta applied.
//!
//! Each run ends with a crash: the transport stops acknowledging while batches
//! are still queued or being delivered. The properties checked:
//!
//! * the watermark never regresses, within a run or across a restart, and every
//!   event below it was delivered to the remote target (no compaction past an
//!   undelivered event, so every boot tail is still in the journal);
//! * no lost delivery: after the last run drains, every journal event reached
//!   the remote target and the watermark sits at the journal end;
//! * no duplicate delivery: an event is delivered more than once only when it
//!   was in an unacknowledged boot tail, at most once more per such restart;
//! * the in-flight gauge and the index land exactly on the engine's live count,
//!   so a snapshot-dropped key is retired exactly once;
//! * every exported terminal is reported in `terminal_keys` exactly once, even
//!   when the sweep retired its key before the terminal was exported.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "non-production target (integration tests / examples)"
)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use nano_server_storage::readstore::{ProjectionSink, ReadStore};
use nano_server_storage::remote_sink::{Ack, BatchTransport, BootSeed, InflightIndex, RemoteSink};
use nanobpmn_engine_core::{Event, Key};

/// Deterministic xorshift, so a failure reproduces.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
}

fn created(key: Key) -> Event {
    Event::ProcessInstanceCreated {
        instance_key: key,
        process_id: "p".into(),
        variables: BTreeMap::new(),
        created_at: 0,
        tags: Vec::new(),
        business_id: None,
        process_definition_key: 0,
        version: 0,
        parent_process_instance_key: None,
        parent_element_instance_key: None,
    }
}

/// The identity of an instance lifecycle event: (is terminal, instance key).
/// Every key is created once and terminates at most once, so it is unique.
fn identity(event: &Event) -> (bool, Key) {
    match event {
        Event::ProcessInstanceCreated { instance_key, .. } => (false, *instance_key),
        Event::ProcessInstanceCompleted { instance_key }
        | Event::ProcessInstanceTerminated { instance_key, .. } => (true, *instance_key),
        other => panic!("unexpected event {other:?}"),
    }
}

/// Whether an instance never terminates in the journal: only a snapshot
/// adoption can remove it from the engine (no terminal event is ever exported).
fn is_orphan(key: Key) -> bool {
    key.is_multiple_of(8)
}

/// A journal of creations and terminals in a random interleaving. Orphan keys
/// ([`is_orphan`]) are created but never terminated.
fn journal(len: usize, rng: &mut Rng) -> Vec<Event> {
    let mut out = Vec::with_capacity(len);
    let mut live: Vec<Key> = Vec::new();
    let mut next: Key = 1;
    while out.len() < len {
        if live.is_empty() || rng.below(5) < 3 {
            out.push(created(next));
            if !is_orphan(next) {
                live.push(next);
            }
            next += 1;
        } else {
            let k = live.swap_remove(rng.below(live.len() as u64) as usize);
            if rng.below(2) == 0 {
                out.push(Event::ProcessInstanceCompleted { instance_key: k });
            } else {
                out.push(Event::ProcessInstanceTerminated {
                    instance_key: k,
                    terminated_at: 0,
                });
            }
        }
    }
    out
}

/// The engine's live set after the first `pos` journal events, for every `pos`.
fn live_prefixes(journal: &[Event]) -> Vec<BTreeSet<Key>> {
    let mut out = Vec::with_capacity(journal.len() + 1);
    let mut live = BTreeSet::new();
    out.push(live.clone());
    for e in journal {
        match identity(e) {
            (false, k) => live.insert(k),
            (true, k) => live.remove(&k),
        };
        out.push(live.clone());
    }
    out
}

/// What the remote target received, per journal index.
struct Remote {
    index_of: BTreeMap<(bool, Key), usize>,
    delivered: Mutex<Vec<u32>>,
}

impl Remote {
    fn record(&self, payload: &[u8]) {
        let events: Vec<Event> = serde_json::from_slice(payload).expect("batch payload");
        let mut delivered = self.delivered.lock().unwrap();
        for e in &events {
            delivered[self.index_of[&identity(e)]] += 1;
        }
    }
}

/// One queued batch: its payload and the ack that advances the watermark.
type Queued = (Vec<u8>, Ack);

/// A saturated transport: a two-slot queue (so `send` blocks the exporter)
/// drained by several slow workers that acknowledge out of order. After
/// [`crash`](Self::crash) nothing is acknowledged any more: queued batches are
/// lost and a batch mid-delivery reaches the remote target without its ack.
struct SaturatedTransport {
    tx: Mutex<Option<SyncSender<Queued>>>,
    crashed: Arc<AtomicBool>,
    workers: Mutex<Vec<thread::JoinHandle<()>>>,
}

impl SaturatedTransport {
    fn start(remote: Arc<Remote>, seed: u64) -> Arc<Self> {
        let (tx, rx) = sync_channel::<Queued>(2);
        let rx = Arc::new(Mutex::new(rx));
        let crashed = Arc::new(AtomicBool::new(false));
        let workers = (0..3u64)
            .map(|w| {
                let rx: Arc<Mutex<Receiver<Queued>>> = rx.clone();
                let remote = remote.clone();
                let crashed = crashed.clone();
                thread::spawn(move || {
                    let mut rng = Rng(seed ^ (w + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15));
                    loop {
                        let next = rx.lock().unwrap().recv();
                        let Ok((payload, ack)) = next else { return };
                        if crashed.load(Ordering::SeqCst) {
                            continue; // queued at the crash: never delivered
                        }
                        thread::sleep(Duration::from_micros(200 + rng.below(800)));
                        remote.record(&payload);
                        thread::sleep(Duration::from_micros(rng.below(300)));
                        if !crashed.load(Ordering::SeqCst) {
                            ack.ack();
                        }
                    }
                })
            })
            .collect();
        Arc::new(Self {
            tx: Mutex::new(Some(tx)),
            crashed,
            workers: Mutex::new(workers),
        })
    }

    /// The process dies: from now on nothing is acknowledged.
    fn die(&self) {
        self.crashed.store(true, Ordering::SeqCst);
    }

    /// Stops acknowledging and joins the workers (the process died).
    fn crash(&self) {
        self.die();
        self.tx.lock().unwrap().take();
        for w in self.workers.lock().unwrap().drain(..) {
            w.join().unwrap();
        }
    }

    /// Lets in-flight deliveries finish, then stops (a clean drain).
    fn shut_down(&self) {
        self.tx.lock().unwrap().take();
        for w in self.workers.lock().unwrap().drain(..) {
            w.join().unwrap();
        }
    }
}

impl BatchTransport for SaturatedTransport {
    fn send(&self, _partition: u64, payload: Vec<u8>, ack: Ack) {
        let tx = self.tx.lock().unwrap().clone();
        if let Some(tx) = tx {
            // Blocks while the queue is full: the saturation backpressure.
            let _ = tx.send((payload, ack));
        }
    }
}

/// The engine's live set at `pos`, minus the orphans an adopted snapshot dropped.
fn engine_live(lives: &[BTreeSet<Key>], pos: usize, dropped: &BTreeSet<Key>) -> BTreeSet<Key> {
    lives[pos].difference(dropped).copied().collect()
}

/// The production gauge update (`inflight_saturating_add_signed` in
/// `server/src/main.rs`): unsigned and saturating, so a decrement published
/// before its increment at zero leaves the gauge one too high, where a signed
/// counter would cancel and hide it.
fn gauge_add(gauge: &AtomicUsize, delta: i64) {
    let mut cur = gauge.load(Ordering::SeqCst);
    loop {
        let next = if delta >= 0 {
            cur.saturating_add(delta as usize)
        } else {
            cur.saturating_sub(delta.unsigned_abs() as usize)
        };
        match gauge.compare_exchange_weak(cur, next, Ordering::SeqCst, Ordering::SeqCst) {
            Ok(_) => return,
            Err(observed) => cur = observed,
        }
    }
}

/// One reconcile sweep, in the runtime's order: candidates, then the engine's
/// live/resident set, then the drain fence. The fence is the upstream exporter
/// queue (events the engine committed that the exporter has not yet applied),
/// as the runtime's `exporter_queue_drained`, NOT the remote acks: an acked
/// transport says nothing about terminals still waiting to be exported.
/// Returns the gauge decrement.
fn sweep(
    index: &InflightIndex,
    engine_pos: &AtomicUsize,
    dropped: &Mutex<BTreeSet<Key>>,
    queued: &AtomicU64,
    lives: &[BTreeSet<Key>],
) -> usize {
    let candidates = index.candidates();
    let pos = engine_pos.load(Ordering::SeqCst);
    let live = engine_live(lives, pos, &dropped.lock().unwrap());
    let drained = queued.load(Ordering::SeqCst) == 0;
    index.retire_absent(&candidates, &live, &live, drained, &|_| true)
}

#[test]
fn remote_restart_with_saturated_transport_and_concurrent_snapshot_install() {
    const LEN: usize = 1200;
    const RUNS: usize = 4;
    let mut rng = Rng(0x2775_2669_dead_beef);
    let journal = Arc::new(journal(LEN, &mut rng));
    let lives = Arc::new(live_prefixes(&journal));
    let index_of = journal
        .iter()
        .enumerate()
        .map(|(i, e)| (identity(e), i))
        .collect();
    // The journal as stored on disk: compaction really deletes entries, and
    // every restart reads its boot tail from what survives.
    let stored: Arc<Mutex<Vec<Option<Event>>>> =
        Arc::new(Mutex::new(journal.iter().cloned().map(Some).collect()));
    // Orphans dropped by adopted snapshots; persists across restarts.
    let dropped: Arc<Mutex<BTreeSet<Key>>> = Arc::new(Mutex::new(BTreeSet::new()));
    let mut dropped_total = 0usize;
    let remote = Arc::new(Remote {
        index_of,
        delivered: Mutex::new(vec![0; LEN]),
    });

    let dir = std::env::temp_dir().join(format!(
        "nano-remote-restart-{}-{}",
        std::process::id(),
        rng.next()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("shard.sqlite");
    let base = ReadStore::open(Some(&db)).unwrap().exported_position();

    // Redelivery budget per journal index: one per restart whose boot tail
    // covered it.
    let mut allowed = vec![1u32; LEN];
    let mut compacted = 0usize;
    let mut last_watermark = 0usize;
    let mut prev_limit = 0usize;

    for run in 0..RUNS {
        let last = run + 1 == RUNS;
        let limit = if last { LEN } else { LEN * (run + 1) / RUNS };
        let store = Arc::new(ReadStore::open(Some(&db)).unwrap());
        let wm = store.exported_position() - base;
        assert!(wm >= last_watermark, "watermark regressed across restart");
        assert!(wm >= compacted, "journal compacted past the watermark");
        assert!(wm <= prev_limit);
        if run > 0 {
            assert!(wm < prev_limit, "run {run}: the crash left no unacked tail");
        }
        for slot in &mut allowed[wm..prev_limit] {
            *slot += 1;
        }

        // Boot: the engine recovered to `prev_limit`; the unacked tail is read
        // back from the surviving journal, so a premature compaction fails here.
        let tail: Vec<Event> = stored.lock().unwrap()[wm..prev_limit]
            .iter()
            .enumerate()
            .map(|(i, e)| {
                e.clone()
                    .unwrap_or_else(|| panic!("boot tail event {} was compacted", wm + i))
            })
            .collect();
        let boot_live = engine_live(&lives, prev_limit, &dropped.lock().unwrap());
        let seed = BootSeed::new(boot_live.clone(), &tail);
        let transport = SaturatedTransport::start(remote.clone(), rng.next());
        let sink =
            Arc::new(RemoteSink::new(0, store.clone(), transport.clone()).with_active_seed(seed));
        let index = sink.index_handle();
        // Remote mode seeds the gauge with the recovered live count and does
        // not apply the boot-tail delta (`boot_gauge_plan` in server/src/main.rs).
        let gauge = Arc::new(AtomicUsize::new(boot_live.len()));
        let engine_pos = Arc::new(AtomicUsize::new(prev_limit));
        // Events committed by the engine and not yet applied by the exporter.
        let queued = Arc::new(AtomicU64::new((prev_limit - wm) as u64));
        let reported: Arc<Mutex<Vec<Key>>> = Arc::new(Mutex::new(Vec::new()));
        // Completed reconcile sweeps, so the exporter can force a sweep into
        // the window between a snapshot jump and the export of its backlog.
        let sweeps = Arc::new(AtomicUsize::new(0));
        let exporter_done = Arc::new(AtomicBool::new(false));
        let stop = Arc::new(AtomicBool::new(false));
        let compacted_now = Arc::new(AtomicUsize::new(compacted));

        // Engine: appends, and adopts a snapshot once mid-run.
        let engine = {
            let (engine_pos, queued, dropped, lives) = (
                engine_pos.clone(),
                queued.clone(),
                dropped.clone(),
                lives.clone(),
            );
            let mut rng = Rng(rng.next());
            thread::spawn(move || {
                let mut pos = prev_limit;
                let adopt_at = prev_limit + (limit - prev_limit) / 3;
                let mut adopted = false;
                while pos < limit {
                    let install = !adopted && pos >= adopt_at;
                    let step = if install {
                        adopted = true;
                        (limit - prev_limit) / 3 // snapshot install
                    } else {
                        1 + rng.below(6) as usize
                    };
                    let next = (pos + step).min(limit);
                    // Committed events enter the exporter queue before the
                    // engine's state shows them.
                    queued.fetch_add((next - pos) as u64, Ordering::SeqCst);
                    if install {
                        // The snapshot no longer holds some live orphans
                        // (already created, many already exported): they
                        // vanish with no terminal event.
                        let mut d = dropped.lock().unwrap();
                        let gone: Vec<Key> = lives[pos]
                            .iter()
                            .filter(|k| is_orphan(**k) && !d.contains(k))
                            .step_by(2)
                            .copied()
                            .collect();
                        d.extend(gone);
                    }
                    pos = next;
                    engine_pos.store(pos, Ordering::SeqCst);
                    thread::sleep(Duration::from_micros(100 + rng.below(400)));
                }
            })
        };

        // Exporter: boot redelivery, then new events up to the engine.
        let exporter = {
            let sweeps = sweeps.clone();
            let stop_sweeps = stop.clone();
            let (transport, sink, stored, engine_pos, gauge, done, queued, reported) = (
                transport.clone(),
                sink.clone(),
                stored.clone(),
                engine_pos.clone(),
                gauge.clone(),
                exporter_done.clone(),
                queued.clone(),
                reported.clone(),
            );
            let mut rng = Rng(rng.next());
            thread::spawn(move || {
                let publish = |events: &[Event], count: bool| {
                    let refs: Vec<&Event> = events.iter().collect();
                    let o = sink.export_at(None, &refs).unwrap();
                    if count {
                        gauge_add(&gauge, o.inflight_delta);
                    }
                    sink.outcome_published();
                    reported.lock().unwrap().extend(o.terminal_keys);
                    queued.fetch_sub(events.len() as u64, Ordering::SeqCst);
                };
                for chunk in tail.chunks(7) {
                    publish(chunk, false);
                }
                sink.boot_redelivered();
                let mut pos = prev_limit;
                while pos < limit {
                    let head = engine_pos.load(Ordering::SeqCst);
                    if head == pos {
                        thread::yield_now();
                        continue;
                    }
                    if head - pos > 24 {
                        // Snapshot install: its backlog (terminals included)
                        // is still queued. Let the sweep run first, so keys
                        // whose terminal is queued are retired ahead of it.
                        let seen = sweeps.load(Ordering::SeqCst);
                        while sweeps.load(Ordering::SeqCst) < seen + 2
                            && !stop_sweeps.load(Ordering::SeqCst)
                        {
                            thread::yield_now();
                        }
                    }
                    let end = head.min(pos + 1 + rng.below(9) as usize);
                    if !last && end + 24 >= limit {
                        // The process dies with this stretch unacknowledged
                        // (queued, or delivered without its ack).
                        transport.die();
                    }
                    let batch: Vec<Event> = stored.lock().unwrap()[pos..end]
                        .iter()
                        .enumerate()
                        .map(|(i, e)| {
                            e.clone().unwrap_or_else(|| {
                                panic!("event {} compacted before export", pos + i)
                            })
                        })
                        .collect();
                    publish(&batch, true);
                    pos = end;
                }
                done.store(true, Ordering::SeqCst);
            })
        };

        // Reconcile sweep, racing the snapshot install and the exporter.
        let reconcile = {
            let sweeps = sweeps.clone();
            let (index, engine_pos, dropped, queued, lives, gauge, stop) = (
                index.clone(),
                engine_pos.clone(),
                dropped.clone(),
                queued.clone(),
                lives.clone(),
                gauge.clone(),
                stop.clone(),
            );
            thread::spawn(move || {
                while !stop.load(Ordering::SeqCst) {
                    let removed = sweep(&index, &engine_pos, &dropped, &queued, &lives);
                    gauge_add(&gauge, -(removed as i64));
                    sweeps.fetch_add(1, Ordering::SeqCst);
                    thread::sleep(Duration::from_micros(150));
                }
            })
        };

        // Observer + compactor: the watermark is monotonic and never passes
        // an undelivered event.
        let observer = {
            let (store, remote, stop, compacted_now, stored) = (
                store.clone(),
                remote.clone(),
                stop.clone(),
                compacted_now.clone(),
                stored.clone(),
            );
            thread::spawn(move || {
                let mut seen = wm;
                loop {
                    let finished = stop.load(Ordering::SeqCst);
                    let now = store.exported_position() - base;
                    assert!(now >= seen, "watermark regressed: {seen} -> {now}");
                    assert!(now <= limit, "watermark passed the journal");
                    let delivered = remote.delivered.lock().unwrap();
                    if let Some(j) = (0..now).find(|&j| delivered[j] == 0) {
                        panic!("watermark {now} passed undelivered event {j}");
                    }
                    drop(delivered);
                    // Compact: really delete the journal below the watermark.
                    let from = compacted_now.fetch_max(now, Ordering::SeqCst);
                    if now > from {
                        for e in &mut stored.lock().unwrap()[from..now] {
                            *e = None;
                        }
                    }
                    seen = now;
                    if finished {
                        return;
                    }
                    thread::sleep(Duration::from_micros(100));
                }
            })
        };

        engine.join().unwrap();
        exporter.join().unwrap();
        assert!(exporter_done.load(Ordering::SeqCst));
        if last {
            transport.shut_down();
            assert_eq!(sink.unacked_batches(), 0, "a batch was never acknowledged");
        }
        stop.store(true, Ordering::SeqCst);
        reconcile.join().unwrap();
        observer.join().unwrap();

        // Gauge and index are exact against the engine at `limit`.
        let removed = sweep(&index, &engine_pos, &dropped, &queued, &lives);
        gauge_add(&gauge, -(removed as i64));
        assert_eq!(
            queued.load(Ordering::SeqCst),
            0,
            "exporter queue not drained"
        );
        let live = engine_live(&lives, limit, &dropped.lock().unwrap()).len();
        assert_eq!(
            gauge.load(Ordering::SeqCst),
            live,
            "run {run}: gauge drifted"
        );
        assert_eq!(index.active_count(), live, "run {run}: index drifted");

        // Every terminal this run exported (boot tail included) was reported
        // exactly once, even when the sweep retired its key first because the
        // snapshot install jumped the engine past it.
        let mut expected: Vec<Key> = journal[wm..limit]
            .iter()
            .filter_map(|e| match identity(e) {
                (true, k) => Some(k),
                (false, _) => None,
            })
            .collect();
        expected.sort_unstable();
        let mut got = reported.lock().unwrap().clone();
        got.sort_unstable();
        assert_eq!(got, expected, "run {run}: terminal reports lost or doubled");

        // The snapshot really removed published live keys without a terminal.
        let d = dropped.lock().unwrap().len();
        assert!(
            d > dropped_total,
            "run {run}: the snapshot dropped no live key"
        );
        dropped_total = d;

        if !last {
            // Crash while the saturated transport still holds unacked batches.
            transport.crash();
        }
        let wm_end = store.exported_position() - base;
        assert!(wm_end >= compacted_now.load(Ordering::SeqCst));
        compacted = compacted_now.load(Ordering::SeqCst);
        last_watermark = wm_end;
        prev_limit = limit;
        drop(sink);
        drop(store);
    }

    // No loss, no unexplained duplicate.
    let store = ReadStore::open(Some(&db)).unwrap();
    assert_eq!(
        store.exported_position() - base,
        LEN,
        "watermark short of the journal end"
    );
    let delivered = remote.delivered.lock().unwrap();
    for j in 0..LEN {
        assert!(delivered[j] >= 1, "event {j} was never delivered");
        assert!(
            delivered[j] <= allowed[j],
            "event {j} delivered {} times, only {} restart(s) redelivered it",
            delivered[j],
            allowed[j] - 1
        );
    }
    drop(delivered);
    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}
