//! Remote read-model projection sinks (pluggable-exporter epic, issue #133, M2).
//!
//! Two sinks are provided on top of the [`ProjectionSink`] seam:
//!
//! * [`RemoteSink`] — computes the engine-facing [`ExportOutcome`] from a tiny
//!   in-RAM in-flight index (no disk), ships the batch's events to a central
//!   exporter over a [`BatchTransport`], and advances only the local shard's
//!   compaction watermark. This is the "decoupled disk IOPS / data-lake" mode:
//!   the heavy projection (instances, variables, jobs) leaves the node entirely.
//! * [`TeeSink`] — projects to a local (authoritative) sink AND mirrors the same
//!   batch to a remote sink. The local outcome is returned, so in-flight
//!   accounting, queries, and the compaction watermark stay exactly as today
//!   while a durable copy is streamed downstream. The safe intermediate.
//!
//! The projection contract (idempotent, never-drop-a-batch, per-shard order) is
//! documented on [`ProjectionSink`]; both sinks uphold it. Remote **delivery**
//! is **ack-gated** for [`RemoteSink`] (#2271): the compaction watermark
//! advances only once the transport reports the batch acknowledged by the
//! remote target (see [`AckTracker`]), and only through the contiguous prefix of
//! acknowledged batches, so the journal never compacts past a batch the
//! exporter has not durably accepted, except one it permanently rejected (a
//! non-retryable 4xx), which is counted as dropped and resolved. [`TeeSink`] keeps its local sink as the
//! watermark owner, so its remote mirror is not ack-gated.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;

use nanobpmn_engine_core::{Event, Key, State};

use crate::readstore::{ExportOutcome, ProjectionSink, ReadStore};

/// Request header carrying the shared exporter secret on `POST /ingest`. The
/// single source of truth for both the node-side [`HttpBatchTransport`] and the
/// `nano-exporter` service (issue #2302 item 5).
pub const EXPORTER_SECRET_HEADER: &str = "x-nano-exporter-secret";

/// Checks a presented exporter secret against the configured one. A missing
/// header, or an empty configured secret, is rejected. The comparison is
/// [`nano_server_net::secret_eq`], the gateway's single length-independent
/// shared-secret compare, so neither content nor length is a timing oracle.
pub fn exporter_secret_ok(presented: Option<&[u8]>, expected: &[u8]) -> bool {
    let Some(presented) = presented else {
        return false;
    };
    // The single canonical comparison (issue #2302); an empty configured
    // secret never authenticates.
    !expected.is_empty() && nano_server_net::secret_eq(presented, expected)
}

/// Validates a configured exporter secret (single source of truth for the
/// node-side `NANOBPMN_EXPORTER_SECRET` and the service's
/// `NANO_EXPORTER_SECRET`; issue #2302). Rejects a blank value, surrounding
/// whitespace (e.g. a trailing newline from a secret file), any control
/// character, and anything that is not a valid HTTP header value — a secret
/// that cannot be sent in [`EXPORTER_SECRET_HEADER`] would otherwise fail every
/// delivery while the process reports healthy.
pub fn validate_exporter_secret(raw: &str) -> Result<&str, &'static str> {
    if raw.trim().is_empty() {
        return Err("secret is blank");
    }
    if raw.trim() != raw {
        return Err("secret has leading or trailing whitespace");
    }
    if raw.chars().any(char::is_control) {
        return Err("secret contains a control character");
    }
    if reqwest::header::HeaderValue::from_str(raw).is_err() {
        return Err("secret is not a valid HTTP header value");
    }
    Ok(raw)
}

/// `endpoint` made safe to log: any userinfo (username/password), query and
/// fragment are removed, since each can carry a credential. An unparseable
/// endpoint is not echoed at all (fail closed: it may be a mangled secret).
pub fn redact_endpoint(endpoint: &str) -> String {
    let Ok(mut url) = reqwest::Url::parse(endpoint.trim()) else {
        return "<unparseable endpoint>".to_string();
    };
    let _ = url.set_username("");
    let _ = url.set_password(None);
    url.set_query(None);
    url.set_fragment(None);
    url.to_string()
}

/// True when `endpoint` would carry export batches (and the shared secret) in
/// clear text over a network: an `http://` URL whose host is not loopback.
/// `https://` and loopback `http://` endpoints are not flagged. The URL is
/// parsed with the same WHATWG parser the HTTP client uses (`reqwest::Url`),
/// so the host inspected here is exactly the host the request goes to. An
/// unparseable endpoint is flagged (fail closed).
pub fn endpoint_is_insecure(endpoint: &str) -> bool {
    let Ok(url) = reqwest::Url::parse(endpoint.trim()) else {
        return true;
    };
    if url.scheme() != "http" {
        return false;
    }
    let Some(host) = url.host_str() else {
        return true;
    };
    if host.eq_ignore_ascii_case("localhost") {
        return false;
    }
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    match bare.parse::<std::net::IpAddr>() {
        Ok(ip) => !ip.is_loopback(),
        Err(_) => true,
    }
}

/// Max serialized size (bytes) of a single outbound export POST body. A drained
/// batch is split into as many order-preserving JSON-array chunks as needed to
/// keep each POST under this budget, so a large batch is delivered as several
/// POSTs rather than rejected by the exporter as `413 Payload Too Large` (which
/// used to poison the pipeline). Kept well under the exporter's request body
/// limit (see `nano-exporter`'s `DefaultBodyLimit`). Overridable via
/// `NANOBPMN_EXPORTER_MAX_BODY_BYTES` (default 4 MiB).
fn max_body_bytes() -> usize {
    static CACHED: OnceLock<usize> = OnceLock::new();
    *CACHED.get_or_init(|| {
        std::env::var("NANOBPMN_EXPORTER_MAX_BODY_BYTES")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(4 * 1024 * 1024)
    })
}

/// Serializes a log-ordered event slice into one or more order-preserving JSON
/// arrays, each with a serialized size at or under `budget` bytes. A single
/// event larger than `budget` is emitted alone (it cannot be split further — the
/// exporter body limit must accommodate the largest single event). The
/// concatenation of the chunks' element sequences equals the input order, so
/// per-shard delivery order is preserved. Each chunk is paired with the number
/// of events it carries (the unit the ack-gated watermark advances by).
/// Each event is exported [`Event::redacted_for_export`]: one event out per
/// event in, so counts and positions are unaffected.
fn serialize_chunks(events: &[&Event], budget: usize) -> anyhow::Result<Vec<(Vec<u8>, usize)>> {
    let mut chunks = Vec::new();
    let mut cur: Vec<u8> = Vec::new();
    let mut count = 0usize;
    for &event in events {
        // The single point every remote export (live and recovery) is
        // serialized through: secrets never leave the server (#2701).
        let enc = serde_json::to_vec(event.redacted_for_export().as_ref())?;
        // Bytes added to the in-progress array by appending this element:
        // a separating comma when not the first element, plus the element.
        let add = enc.len() + usize::from(count > 0);
        // Close and flush the current chunk when the next element would push it
        // (including the closing `]`) over budget. Never flush an empty chunk —
        // an oversized single event still goes out on its own.
        if count > 0 && cur.len() + add + 1 > budget {
            cur.push(b']');
            chunks.push((std::mem::take(&mut cur), count));
            count = 0;
        }
        cur.push(if count == 0 { b'[' } else { b',' });
        cur.extend_from_slice(&enc);
        count += 1;
    }
    if count > 0 {
        cur.push(b']');
        chunks.push((cur, count));
    }
    Ok(chunks)
}

/// Ephemeral, in-RAM index of a shard's currently-Active instance keys.
///
/// Reproduces the SQLite projection's *genuine-transition* semantics (see
/// `readstore::project`) so an [`ExportOutcome`] can be derived without a
/// disk-backed read store: a `ProcessInstanceCreated` for a key not already
/// Active is `+1`; a `ProcessInstanceCompleted`/`Terminated` for a currently
/// Active key is `-1` and evicts it. Every other event is irrelevant to the
/// in-flight gauge and terminal eviction, so it is ignored. The set is
/// idempotent under replay: a re-delivered create (`insert` returns `false`) or
/// a re-delivered terminal (`remove` returns `false`) contributes zero, exactly
/// as the `INSERT ... DO NOTHING` / `UPDATE ... AND state = 0` guards do in SQL.
///
/// Memory is one `Key` (8 bytes) per *currently in-flight* instance only —
/// terminals are removed immediately — so it tracks the live working set, not
/// cumulative throughput.
#[derive(Default)]
pub struct InflightIndex {
    active: Mutex<BTreeSet<Key>>,
    /// Keys the reconcile sweep retired (#2634 review) whose terminal has not
    /// been exported yet. A later exported terminal for one still reports the
    /// key in `terminal_keys` (hot-state eviction, follower retirement) with a
    /// zero gauge delta, then drops it. A key is kept while the engine still
    /// holds the instance in ANY state, or while the exporter queue has not
    /// been observed drained since the engine stopped holding it (snapshot
    /// adoption evicts terminal shells whose completions are still queued).
    /// Only then is its terminal either already exported or never coming, so
    /// nothing leaks and no queued terminal loses its report.
    retired: Mutex<BTreeSet<Key>>,
    /// `true` while an applied batch created keys whose `+1` the exporter has
    /// not yet added to the gauge (#2634 review). Read and written under the
    /// `active` lock. While set, [`candidates`](Self::candidates) is empty, so
    /// the sweep never retires (and decrements) a key whose increment is still
    /// unpublished, e.g. while the export is blocked in the transport.
    unpublished: std::sync::atomic::AtomicBool,
    /// `true` from boot seeding until the boot tail has been redelivered
    /// (#2634 review): while booting, the index may still hold instances the
    /// tail completes but the post-tail gauge seed already excludes, so the
    /// reconcile sweep must not see them as candidates.
    booting: std::sync::atomic::AtomicBool,
    /// The engine's recovered live set, when seeded through [`BootSeed`]
    /// (#2775). The boot tail can recreate keys a snapshot adopted before the
    /// crash already dropped (no terminal ever follows); the gauge is seeded
    /// with the live count and never counted them, so
    /// [`finish_boot`](Self::finish_boot) moves every Active key outside this
    /// set to `retired` WITHOUT a gauge decrement, leaving the index equal to
    /// the gauge seed.
    boot_live: Mutex<Option<BTreeSet<Key>>>,
    /// How many engine states [`adopt`](Self::adopt) took over (#5179). Read
    /// and written under the `active` lock. An adoption can make a tracked key
    /// live again, so a sweep that began before it must not retire.
    adoptions: std::sync::atomic::AtomicU64,
}

/// What a reconcile sweep may retire, from [`InflightIndex::candidates`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetireCandidates {
    keys: Vec<Key>,
    /// The index's adoption count when `keys` was read.
    adoptions: u64,
}

impl RetireCandidates {
    /// The keys that were tracked as Active.
    pub fn keys(&self) -> &[Key] {
        &self.keys
    }
}

/// Boot state for a remote sink's in-flight index (#2634, #2775): the Active
/// set at the ack watermark plus the engine's recovered live set, derived from
/// one `(live, tail)` pair so the two can never disagree.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BootSeed {
    /// Active at the ack watermark (see [`active_at_watermark`]).
    pub active: BTreeSet<Key>,
    /// The engine's live set after full replay (the gauge seed).
    pub live: BTreeSet<Key>,
}

impl BootSeed {
    /// Derives the boot seed from the engine's recovered `live` set and the
    /// unacknowledged `tail` about to be redelivered.
    pub fn new(live: BTreeSet<Key>, tail: &[Event]) -> Self {
        Self {
            active: active_at_watermark(&live, tail),
            live,
        }
    }
}

impl InflightIndex {
    pub fn new() -> Self {
        Self::default()
    }

    /// Applies a log-ordered batch, returning the exact net in-flight delta and
    /// the keys that made a genuine Active->terminal transition in this batch.
    pub fn apply(&self, events: &[&Event]) -> ExportOutcome {
        let mut active = self.active.lock().unwrap_or_else(|e| e.into_inner());
        let mut inflight_delta: i64 = 0;
        let mut terminal_keys = Vec::new();
        for &event in events {
            match event {
                Event::ProcessInstanceCreated { instance_key, .. } => {
                    if active.insert(*instance_key) {
                        inflight_delta += 1;
                        self.unpublished
                            .store(true, std::sync::atomic::Ordering::Release);
                    }
                }
                Event::ProcessInstanceCompleted { instance_key }
                | Event::ProcessInstanceTerminated { instance_key, .. } => {
                    if active.remove(instance_key) {
                        inflight_delta -= 1;
                        terminal_keys.push(*instance_key);
                    } else if self
                        .retired
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(instance_key)
                    {
                        // Retired by the reconcile sweep ahead of its queued
                        // terminal: already uncounted, still report it.
                        terminal_keys.push(*instance_key);
                    }
                }
                _ => {}
            }
        }
        ExportOutcome {
            terminal_keys,
            inflight_delta,
        }
    }

    /// Aligns the index with an engine `state` adopted from a leader's Raft
    /// snapshot at runtime (#4499), returning the net in-flight delta. The
    /// adopted instances' creates are never exported here, so without this
    /// they would stay uncounted for good.
    ///
    /// Must run in exporter order, after every event journaled before the
    /// adoption. Each instance `state` holds live becomes Active (`+1` unless
    /// already tracked); each one it holds terminal stops being Active (`-1`
    /// if tracked) and is kept as retired, so a terminal that still arrives is
    /// reported without a second decrement. A tracked key `state` does not
    /// hold is left to the reconcile sweep, as the local projection does.
    /// Idempotent: a repeated adoption of the same state returns zero.
    pub fn adopt(&self, state: &State) -> i64 {
        let mut active = self.active.lock().unwrap_or_else(|e| e.into_inner());
        let mut retired = self.retired.lock().unwrap_or_else(|e| e.into_inner());
        self.adoptions
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut inflight_delta: i64 = 0;
        for inst in state.instances.values() {
            if crate::journal::live_instance_state(inst.state) {
                if active.insert(inst.key) {
                    retired.remove(&inst.key);
                    inflight_delta += 1;
                    self.unpublished
                        .store(true, std::sync::atomic::Ordering::Release);
                }
            } else if active.remove(&inst.key) {
                retired.insert(inst.key);
                inflight_delta -= 1;
            }
        }
        inflight_delta
    }

    /// An index whose Active set starts at `seed` (#2634): boot recovery seeds
    /// it with the instances that were Active as of the acknowledged prefix
    /// (see [`active_at_watermark`]) so the redelivered tail's terminals are
    /// recognised as genuine transitions (retired, gauge-exact) even when their
    /// creation was acknowledged before the crash.
    pub fn seeded(seed: BTreeSet<Key>) -> Self {
        Self {
            active: Mutex::new(seed),
            retired: Mutex::new(BTreeSet::new()),
            booting: std::sync::atomic::AtomicBool::new(true),
            unpublished: std::sync::atomic::AtomicBool::new(false),
            boot_live: Mutex::new(None),
            adoptions: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// An index seeded from a [`BootSeed`] (#2775): as [`seeded`](Self::seeded),
    /// and [`finish_boot`](Self::finish_boot) then trims the Active set to the
    /// recovered live set, so keys the boot tail recreated for instances the
    /// engine already dropped are never decremented from the gauge.
    pub fn seeded_for_boot(seed: BootSeed) -> Self {
        let index = Self::seeded(seed.active);
        *index.boot_live.lock().unwrap_or_else(|e| e.into_inner()) = Some(seed.live);
        index
    }

    /// Marks the boot tail as fully redelivered, enabling the reconcile sweep.
    /// With a [`BootSeed`], every Active key absent from the recovered live
    /// set is moved to `retired` (no gauge change: the gauge seed never
    /// counted it; a terminal that still arrives is reported with zero delta).
    pub fn finish_boot(&self) {
        if let Some(live) = self
            .boot_live
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            let mut active = self.active.lock().unwrap_or_else(|e| e.into_inner());
            let mut retired = self.retired.lock().unwrap_or_else(|e| e.into_inner());
            let gone: Vec<Key> = active.difference(&live).copied().collect();
            for key in gone {
                active.remove(&key);
                retired.insert(key);
            }
        }
        self.booting
            .store(false, std::sync::atomic::Ordering::Release);
    }

    /// Called by the exporter once the outcome of every applied batch has been
    /// added to the in-flight gauge, re-enabling the reconcile sweep.
    pub fn outcome_published(&self) {
        let _active = self.active.lock().unwrap_or_else(|e| e.into_inner());
        self.unpublished
            .store(false, std::sync::atomic::Ordering::Release);
    }

    /// Number of reconcile-retired keys still awaiting a possible terminal.
    pub fn retired_count(&self) -> usize {
        self.retired.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    /// Number of instances currently tracked as Active.
    pub fn active_count(&self) -> usize {
        self.active.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    /// The keys currently tracked as Active (#2634 reconcile, step 1). Take
    /// this BEFORE collecting the engine's live set, then pass it to
    /// [`retire_absent`](Self::retire_absent).
    /// Empty while the boot tail is still being redelivered.
    pub fn candidates(&self) -> RetireCandidates {
        // Read before the lock: `finish_boot` clears it after its own trim.
        let booting = self.booting.load(std::sync::atomic::Ordering::Acquire);
        let active = self.active.lock().unwrap_or_else(|e| e.into_inner());
        let hidden = booting || self.unpublished.load(std::sync::atomic::Ordering::Acquire);
        RetireCandidates {
            keys: if hidden {
                Vec::new()
            } else {
                active.iter().copied().collect()
            },
            adoptions: self.adoptions.load(std::sync::atomic::Ordering::Relaxed),
        }
    }

    /// Retires every `candidate` absent from the engine's `live` set and still
    /// tracked, returning how many were removed (the gauge decrement). Corrects
    /// keys the engine dropped without exporting a terminal (e.g. a newer Raft
    /// snapshot adopted at startup that no longer holds them, #2634).
    ///
    /// Race-safe when `candidates` was taken before `live` was collected: an
    /// instance tracked before the live snapshot and absent from it has
    /// terminated, and an instance created after the candidate snapshot is
    /// never a candidate. Only an adopted snapshot can make an absent key live
    /// again (#5179), so nothing is retired or dropped when the index adopted
    /// one since `candidates` was taken: `live` and `resident` may be older
    /// than it, and the next sweep does the work. An adoption the index has yet
    /// to apply needs no such check: it counts the key again itself. A later
    /// exported terminal for a retired key finds it gone and contributes zero,
    /// so nothing is counted twice.
    ///
    /// `resident` is every instance key the engine still holds in any state
    /// (collected with `live`). Residency alone is NOT a fence for a queued
    /// terminal: snapshot adoption evicts terminal shells while their
    /// completions may still sit in the exporter queue. So every retired key
    /// is kept, and one absent from `resident` is dropped only when
    /// `exporter_drained` holds: the exporter queue was observed empty AFTER
    /// `resident` was collected, so every terminal enqueued before has been
    /// applied (and reported), and a non-resident instance emits no more.
    /// Callers must pass `false` when the queue is not observable (a journal
    /// whose exporter batches are not counted in the gauge): retired keys are
    /// then kept rather than dropped on a meaningless zero reading.
    ///
    /// `in_scope` names the keys whose partition the sweep actually collected
    /// (#3723): `resident` says nothing about any other partition, so a retired
    /// key out of scope is always kept, never dropped as non-resident, and a
    /// candidate out of scope is never retired.
    pub fn retire_absent(
        &self,
        candidates: &RetireCandidates,
        live: &BTreeSet<Key>,
        resident: &BTreeSet<Key>,
        exporter_drained: bool,
        in_scope: &dyn Fn(Key) -> bool,
    ) -> usize {
        let mut active = self.active.lock().unwrap_or_else(|e| e.into_inner());
        let mut retired = self.retired.lock().unwrap_or_else(|e| e.into_inner());
        if self.adoptions.load(std::sync::atomic::Ordering::Relaxed) != candidates.adoptions {
            return 0;
        }
        if exporter_drained {
            retired.retain(|key| resident.contains(key) || !in_scope(*key));
        }
        let mut removed = 0usize;
        for key in &candidates.keys {
            if in_scope(*key) && !live.contains(key) && active.remove(key) {
                if !exporter_drained || resident.contains(key) {
                    retired.insert(*key);
                }
                removed = removed.saturating_add(1);
            }
        }
        removed
    }
}

/// Ack-gated advancement of a shard's compaction watermark (#2271).
///
/// Every batch handed to a [`BatchTransport`] is issued a sequence number and
/// its event count. Acknowledgements may arrive out of order (pipelined
/// delivery), but the watermark only ever advances through the *contiguous*
/// prefix of acknowledged batches: batch `n` is committed only once every batch
/// before it is acknowledged too. A batch whose [`Ack`] is dropped without
/// being acknowledged (transport shut down) therefore holds the watermark back
/// forever, which is the fail-safe direction: compaction stalls, nothing is
/// lost.
pub struct AckTracker {
    state: Mutex<AckState>,
    commit: Box<dyn Fn(usize) -> anyhow::Result<()> + Send + Sync>,
}

#[derive(Default)]
struct AckState {
    /// Next sequence number to issue.
    next: u64,
    /// Lowest sequence number not yet acknowledged.
    floor: u64,
    /// Acknowledged batches above `floor` (out-of-order acks), coalesced into
    /// disjoint, non-adjacent ranges keyed by start: `start -> (end_exclusive,
    /// events)`. Coalescing bounds the map by the number of *gaps* (batches
    /// still unacknowledged), not by the number of acks behind a stalled batch.
    early: std::collections::BTreeMap<u64, (u64, usize)>,
    /// Events acknowledged contiguously but not yet committed (a commit failed).
    uncommitted: usize,
    /// Callbacks to run once every batch below their sequence number is
    /// committed, in issue order: at most [`WAITING_CAP`].
    waiting: std::collections::VecDeque<(u64, Box<dyn FnOnce() + Send>)>,
}

/// Most callbacks waiting behind an unacknowledged batch. Past it the newest
/// replaces the one before it, which it covers; the older ones stay, so a batch
/// stream that never drains still runs some.
const WAITING_CAP: usize = 64;

impl AckState {
    /// Takes the callbacks whose batches are all committed.
    fn take_due(&mut self) -> Vec<Box<dyn FnOnce() + Send>> {
        if self.uncommitted > 0 {
            return Vec::new();
        }
        let due = self.waiting.partition_point(|(seq, _)| *seq <= self.floor);
        self.waiting.drain(..due).map(|(_, then)| then).collect()
    }
}

impl AckTracker {
    /// A tracker that commits contiguous acknowledged event counts through
    /// `commit` (e.g. [`ReadStore::advance_exported`]).
    pub fn new(commit: impl Fn(usize) -> anyhow::Result<()> + Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(AckState::default()),
            commit: Box::new(commit),
        })
    }

    /// Issues the ack handle for the next batch, carrying `events` events.
    pub fn issue(self: &Arc<Self>, events: usize) -> Ack {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let seq = st.next;
        st.next = st.next.saturating_add(1);
        Ack {
            inner: Some((self.clone(), seq, events)),
        }
    }

    /// Batches issued but not yet committed to the watermark.
    pub fn outstanding(&self) -> u64 {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.next.saturating_sub(st.floor)
    }

    /// Runs `then` once every batch issued so far is acknowledged and
    /// committed, on the thread that commits the last one. Behind a stalled
    /// batch, a later callback may replace `then` (see
    /// [`ProjectionSink::once_acknowledged`]).
    fn once_committed(&self, then: Box<dyn FnOnce() + Send>) {
        let due = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            let next = st.next;
            if st.waiting.len() >= WAITING_CAP {
                st.waiting.pop_back();
            }
            st.waiting.push_back((next, then));
            st.take_due()
        };
        due.into_iter().for_each(|then| then());
    }

    fn acknowledge(&self, seq: u64, events: usize) {
        let due = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            self.commit_acknowledged(&mut st, seq, events);
            st.take_due()
        };
        // Outside the lock: a callback may use the tracker.
        due.into_iter().for_each(|then| then());
    }

    fn commit_acknowledged(&self, st: &mut AckState, seq: u64, events: usize) {
        if seq >= st.floor {
            let mut start = seq;
            let mut end = seq.saturating_add(1);
            let mut n = events;
            // Merge with the range ending exactly at `seq`.
            let prev = st
                .early
                .range(..seq)
                .next_back()
                .map(|(s, (e, c))| (*s, *e, *c));
            if let Some((ps, _, pc)) = prev.filter(|(_, pe, _)| *pe == seq) {
                st.early.remove(&ps);
                start = ps;
                n = n.saturating_add(pc);
            }
            // Merge with the range starting right after `seq`.
            if let Some((ne, nc)) = st.early.remove(&end) {
                end = ne;
                n = n.saturating_add(nc);
            }
            st.early.insert(start, (end, n));
        }
        let floor = st.floor;
        if let Some((end, n)) = st.early.remove(&floor) {
            st.uncommitted = st.uncommitted.saturating_add(n);
            st.floor = end;
        }
        if st.uncommitted == 0 {
            return;
        }
        // Committed under the lock so concurrent acks never reorder commits.
        match (self.commit)(st.uncommitted) {
            Ok(()) => st.uncommitted = 0,
            // Kept and retried on the next ack; the watermark only lags.
            Err(e) => tracing::warn!("remote exporter: watermark advance failed (will retry): {e}"),
        }
    }
}

/// Acknowledgement handle for one transported batch. Call [`Ack::ack`] once
/// the remote target has durably accepted the batch. Dropping it unacked keeps
/// the watermark from passing the batch.
#[must_use = "an unacknowledged batch holds the compaction watermark back"]
pub struct Ack {
    inner: Option<(Arc<AckTracker>, u64, usize)>,
}

impl Ack {
    /// An ack that gates nothing (a transport mirror whose watermark is owned
    /// elsewhere, e.g. [`TeeSink`]).
    pub fn detached() -> Self {
        Self { inner: None }
    }

    /// Reports the batch acknowledged by the remote target.
    pub fn ack(mut self) {
        if let Some((tracker, seq, events)) = self.inner.take() {
            tracker.acknowledge(seq, events);
        }
    }
}

/// Ships a serialized, log-ordered event batch for one shard to a central
/// exporter. Implementations MUST preserve per-shard ordering and MUST apply
/// backpressure (block or bounded-buffer) rather than silently dropping — the
/// record stream must not lose a batch. `partition` is the shard's global
/// partition id (the ordering/routing key downstream).
pub trait BatchTransport: Send + Sync {
    /// Enqueue one shard batch (already serialized) for delivery. The
    /// transport MUST call [`Ack::ack`] only once the remote target has
    /// acknowledged the batch (or it was resolved as a counted permanent drop),
    /// never on enqueue.
    fn send(&self, partition: u64, payload: Vec<u8>, ack: Ack);

    /// Best-effort count of batches still buffered, for metrics/backpressure.
    /// Consumed by the remote-exporter metrics wiring (M3, issue #133).
    #[allow(dead_code)]
    fn queued(&self) -> usize {
        0
    }
}

/// A transport that discards batches — used when remote export is selected but
/// no endpoint is configured (or in tests). Counts drops so misconfiguration is
/// visible rather than silent. It acknowledges every batch (discarding is its
/// explicit, logged contract), so the watermark does not wedge compaction.
#[derive(Default)]
pub struct NullTransport {
    dropped: std::sync::atomic::AtomicU64,
}

impl BatchTransport for NullTransport {
    fn send(&self, _partition: u64, _payload: Vec<u8>, ack: Ack) {
        self.dropped
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        ack.ack();
    }
}

impl NullTransport {
    #[cfg(test)]
    pub fn dropped(&self) -> u64 {
        self.dropped.load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// One shard batch queued for HTTP delivery to the central exporter.
struct HttpBatch {
    partition: u64,
    payload: Vec<u8>,
    ack: Ack,
}

/// Ships shard batches to a central exporter over HTTP `POST {endpoint}`.
///
/// The per-shard exporter runs on a plain OS thread (outside any tokio context)
/// and `reqwest` here is async-only, so delivery is driven by ONE dedicated
/// sender thread hosting a current-thread runtime. `send` enqueues onto a
/// bounded [`tokio::sync::mpsc`] channel; a full queue BLOCKS the caller
/// (backpressure), never drops — upholding the never-lose-a-batch invariant.
///
/// **Pipelined delivery.** Each POST is a full network round-trip to the central
/// exporter and on to Elasticsearch; delivering strictly one-at-a-time made that
/// round-trip latency the throughput ceiling (one in-flight POST per shard). The
/// sender therefore keeps up to `concurrency` POSTs in flight at once (a
/// [`tokio::sync::Semaphore`] bounds it), overlapping the round-trips. When all
/// permits are taken the recv loop stalls, the channel fills, and `send` blocks —
/// so backpressure still holds end-to-end.
///
/// **Ordering.** With `concurrency > 1`, batches for this shard may be delivered
/// out of order (and a retried batch may land after a later one). That is safe
/// for the reference append-only target: each event is an independent document,
/// and the journal-compaction watermark advances on remote *ack*, only through
/// the contiguous acknowledged prefix ([`AckTracker`], #2271), so out-of-order
/// delivery never lets compaction pass an unacknowledged batch. `concurrency = 1` restores strictly-ordered, one-at-a-time
/// delivery for a future order-sensitive target. Failed POSTs (5xx / network)
/// are retried with a capped backoff; a permanent 4xx (except 401/403, which are retried) is dropped (counted) so a
/// poison batch cannot head-of-line-block the pipeline.
pub struct HttpBatchTransport {
    tx: tokio::sync::mpsc::Sender<HttpBatch>,
    depth: Arc<std::sync::atomic::AtomicUsize>,
}

impl HttpBatchTransport {
    /// Spawns the sender thread. `endpoint` is the central exporter's batch URL
    /// (e.g. `http://exporter-host:9700/ingest`); `capacity` bounds the in-RAM
    /// queue of undelivered batches (backpressure threshold); `concurrency`
    /// bounds the number of POSTs kept in flight at once (pipeline depth).
    // expect_used: spawning the exporter thread fails only on OS resource
    // exhaustion; a transport with no sender thread would silently drop every
    // batch, so construction aborts loudly instead.
    #[allow(
        clippy::expect_used,
        reason = "thread spawn failure is a fatal OS resource error at transport construction"
    )]
    pub fn new(
        endpoint: String,
        secret: Option<String>,
        capacity: usize,
        concurrency: usize,
    ) -> Self {
        let secret: Option<Arc<str>> = secret.map(Arc::from);
        let (tx, mut rx) = tokio::sync::mpsc::channel::<HttpBatch>(capacity.max(1));
        let depth = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let depth_bg = depth.clone();
        let concurrency = concurrency.max(1);
        std::thread::Builder::new()
            .name("nanobpmn-exporter-http".into())
            .spawn(move || {
                let rt = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(rt) => rt,
                    Err(e) => {
                        tracing::error!("remote exporter: failed to build runtime: {e}");
                        return;
                    }
                };
                // Never follow redirects: a 3xx would re-send the batch AND the
                // shared-secret header to whatever host the response names
                // (reqwest does not strip custom headers cross-origin).
                let client = match build_exporter_client() {
                    Ok(c) => c,
                    Err(e) => {
                        tracing::error!("remote exporter: failed to build HTTP client: {e}");
                        return;
                    }
                };
                let sem = Arc::new(tokio::sync::Semaphore::new(concurrency));
                rt.block_on(async move {
                    while let Some(batch) = rx.recv().await {
                        // Bound in-flight POSTs: this awaits (stalling the recv
                        // loop → filling the channel → blocking `send`) once
                        // `concurrency` deliveries are already outstanding.
                        let Ok(permit) = sem.clone().acquire_owned().await else {
                            break; // semaphore closed — shutting down
                        };
                        let client = client.clone();
                        let endpoint = endpoint.clone();
                        let secret = secret.clone();
                        let depth_task = depth_bg.clone();
                        tokio::spawn(async move {
                            deliver_batch(&client, &endpoint, secret.as_deref(), &batch).await;
                            // The ack commits the watermark (a synchronous
                            // SQLite write): run it on the blocking pool so it
                            // never stalls this current-thread runtime's other
                            // deliveries and retry timers.
                            let ack = batch.ack;
                            let _ = tokio::task::spawn_blocking(move || ack.ack()).await;
                            depth_task.fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
                            drop(permit);
                        });
                    }
                });
            })
            .expect("spawn remote exporter thread");
        Self { tx, depth }
    }
}

/// Delivers one batch, retrying transient failures with a capped backoff and
/// dropping a permanent 4xx other than 401/403 (so it cannot head-of-line-block). Returns once the
/// batch is either acked (2xx) or permanently dropped.
async fn deliver_batch(
    client: &reqwest::Client,
    endpoint: &str,
    secret: Option<&str>,
    batch: &HttpBatch,
) {
    let mut backoff = std::time::Duration::from_millis(50);
    loop {
        let mut req = client
            .post(endpoint)
            .header("x-nano-partition", batch.partition)
            .header(reqwest::header::CONTENT_TYPE, "application/json");
        if let Some(secret) = secret {
            req = req.header(EXPORTER_SECRET_HEADER, secret);
        }
        let res = req.body(batch.payload.clone()).send().await;
        match res {
            Ok(r) if r.status().is_success() => return,
            // 401/403 are a fixable MISCONFIGURATION (unset/wrong/rotated
            // `NANOBPMN_EXPORTER_SECRET`), not a poison body: dropping would
            // silently lose every batch. Retry with backoff so it backpressures
            // exactly like a 503 until the operator fixes the secret.
            Ok(r) if is_auth_rejection(r.status()) => tracing::error!(
                "remote exporter: partition {} POST -> {} (auth rejected; check NANOBPMN_EXPORTER_SECRET — retrying)",
                batch.partition,
                r.status()
            ),
            Ok(r) if r.status().is_client_error() => {
                // A 4xx (e.g. 413 Payload Too Large, 400 Bad Request) is
                // PERMANENT for this exact body: retrying the identical bytes can
                // never succeed and would hold a delivery slot forever, throttling
                // the pipeline (and, at concurrency 1, freezing it — the M2
                // wedge). Drop it (loud), count it, and resolve it as acked so
                // the watermark (and journal compaction) is not wedged forever
                // behind a body no retry can ever deliver.
                tracing::error!(
                    "remote exporter: partition {} POST -> {} (permanent; dropping {}-byte batch)",
                    batch.partition,
                    r.status(),
                    batch.payload.len()
                );
                crate::metrics::record_read_model_export_drop();
                return;
            }
            Ok(r) => tracing::warn!(
                "remote exporter: partition {} POST -> {}",
                batch.partition,
                r.status()
            ),
            Err(e) => tracing::warn!(
                "remote exporter: partition {} POST failed: {e}",
                batch.partition
            ),
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(std::time::Duration::from_secs(5));
    }
}

/// The exporter HTTP client: redirects disabled so the batch and the
/// [`EXPORTER_SECRET_HEADER`] can never be forwarded to another origin.
pub(crate) fn build_exporter_client() -> reqwest::Result<reqwest::Client> {
    nano_tls::reqwest_client_builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()
}

/// Whether a response status is an authentication/authorization rejection,
/// which is retried (fixable config) rather than dropped as a permanent 4xx.
fn is_auth_rejection(status: reqwest::StatusCode) -> bool {
    status == reqwest::StatusCode::UNAUTHORIZED || status == reqwest::StatusCode::FORBIDDEN
}

impl BatchTransport for HttpBatchTransport {
    fn send(&self, partition: u64, payload: Vec<u8>, ack: Ack) {
        self.depth
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        // Called from the exporter's plain OS thread (never inside a tokio
        // runtime), so `blocking_send` is safe: it blocks the caller when the
        // channel is full, which is the intended backpressure.
        if self
            .tx
            .blocking_send(HttpBatch {
                partition,
                payload,
                ack,
            })
            .is_err()
        {
            // Receiver gone (shutdown): undo the depth bump. The ack is dropped
            // unacknowledged, so the watermark never passes this batch.
            self.depth
                .fetch_sub(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    fn queued(&self) -> usize {
        self.depth.load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// The instances Active as of the remote ack watermark on boot (#2634) —
/// the seed for a recovering [`RemoteSink`]'s [`InflightIndex`].
///
/// `live` is the engine's authoritative live set for this shard after full
/// journal replay (so it already reflects every event in `tail`), and `tail`
/// is the log-ordered unacknowledged journal suffix about to be redelivered.
/// Undoing the tail's effect on `live` yields the Active set at the watermark:
///
/// * a key created in the tail was not yet Active at the watermark (its
///   creation is redelivered and counted then);
/// * a key with a terminal in the tail but no creation in it was Active at the
///   watermark (its creation was acknowledged before the crash), so its
///   redelivered terminal is a genuine transition that retires it.
///
/// Applying `tail` to the result therefore ends exactly at `live`, and reports
/// every instance the tail drives terminal. The function is pure and depends
/// only on its inputs, so re-running boot recovery over the same
/// unacknowledged tail (a second crash before the ack) is idempotent.
pub fn active_at_watermark(live: &BTreeSet<Key>, tail: &[Event]) -> BTreeSet<Key> {
    let mut created_in_tail: BTreeSet<Key> = BTreeSet::new();
    let mut seed: BTreeSet<Key> = BTreeSet::new();
    for event in tail {
        match event {
            Event::ProcessInstanceCreated { instance_key, .. } => {
                created_in_tail.insert(*instance_key);
            }
            Event::ProcessInstanceCompleted { instance_key }
            | Event::ProcessInstanceTerminated { instance_key, .. }
                if !created_in_tail.contains(instance_key) =>
            {
                seed.insert(*instance_key);
            }
            _ => {}
        }
    }
    seed.extend(
        live.iter()
            .filter(|k| !created_in_tail.contains(k))
            .copied(),
    );
    seed
}

/// Remote-only projection sink: derive the engine-facing outcome locally from
/// the in-flight index, hand the batch to the transport, and advance the local
/// shard's compaction watermark once the remote target acknowledges it
/// (ack-gated, #2271). See the module docs.
pub struct RemoteSink {
    partition: u64,
    index: Arc<InflightIndex>,
    /// Local shard retained ONLY to persist `exported_position` (the journal
    /// compaction watermark). Never receives the projected payload — that is
    /// offloaded to the remote target — so its per-batch disk cost is a single
    /// integer `UPDATE`.
    watermark: Arc<ReadStore>,
    /// Advances `watermark` through the contiguous acknowledged prefix.
    acks: Arc<AckTracker>,
    transport: Arc<dyn BatchTransport>,
}

impl RemoteSink {
    pub fn new(
        partition: u64,
        watermark: Arc<ReadStore>,
        transport: Arc<dyn BatchTransport>,
    ) -> Self {
        let store = watermark.clone();
        let acks = AckTracker::new(move |n| Ok(store.advance_exported(n)?));
        Self {
            partition,
            index: Arc::new(InflightIndex::new()),
            watermark,
            acks,
            transport,
        }
    }

    /// Seeds the in-flight index with the instances Active at the ack
    /// watermark (#2634, see [`active_at_watermark`]). Boot only: call before
    /// the first export.
    pub fn with_active_seed(mut self, seed: BootSeed) -> Self {
        self.index = Arc::new(InflightIndex::seeded_for_boot(seed));
        self
    }

    /// Currently in-flight instance count on this shard (from the index).
    /// Exposed for the remote-exporter metrics wiring (M3, issue #133).
    #[allow(dead_code)]
    pub fn active_count(&self) -> usize {
        self.index.active_count()
    }

    /// Shared handle to the in-flight index, for the runtime reconcile sweep
    /// (#2634) that retires keys the engine dropped without a terminal event.
    pub fn index_handle(&self) -> Arc<InflightIndex> {
        self.index.clone()
    }

    /// Batches shipped but not yet acknowledged into the watermark.
    pub fn unacked_batches(&self) -> u64 {
        self.acks.outstanding()
    }

    /// The shard store keeping the compaction watermark.
    pub fn watermark_store(&self) -> &Arc<ReadStore> {
        &self.watermark
    }
}

impl ProjectionSink for RemoteSink {
    fn exporting_state(
        &self,
    ) -> anyhow::Result<(nanobpmn_engine_core::ExportingPhase, Option<u64>)> {
        self.watermark.try_exporting_state().map_err(Into::into)
    }

    fn record_exporting_phase(
        &self,
        phase: nanobpmn_engine_core::ExportingPhase,
        revision: u64,
    ) -> anyhow::Result<()> {
        crate::readstore::record_store_exporting_phase(&self.watermark, phase, revision)
    }

    fn acknowledged_watermark(&self) -> Option<u64> {
        Some(self.watermark.exported_position() as u64)
    }

    fn once_acknowledged(&self, then: Box<dyn FnOnce() + Send>) {
        self.acks.once_committed(then);
    }

    fn boot_redelivered(&self) {
        self.index.finish_boot();
    }

    fn export_drained(&self) -> bool {
        self.acks.outstanding() == 0
    }

    fn outcome_published(&self) {
        self.index.outcome_published();
    }

    fn reseed_from_adopted_state(&self, state: &State, _skipped: bool) -> anyhow::Result<i64> {
        // Only the in-flight index: the local shard holds no projection.
        Ok(self.index.adopt(state))
    }

    fn export_at(&self, base: Option<u64>, events: &[&Event]) -> anyhow::Result<ExportOutcome> {
        // #3611: the remote target keeps no journal cursor here; its watermark
        // advances by acknowledged event count, and the in-flight index is
        // idempotent, so the batch is shipped whole. `base` only matters to a
        // position-keeping sink (the local store of a tee).
        let _ = base;
        // Engine-facing outcome first: this drives terminal eviction and the
        // in-flight gauge, and must be exact and synchronous regardless of the
        // remote target's state.
        let outcome = self.index.apply(events);
        // Serialize as one or more JSON arrays, each under the body budget, so a
        // large drained batch is split across several POSTs instead of being
        // rejected `413 Payload Too Large`. Order is preserved across chunks.
        // Each chunk's ack advances the compaction watermark by its event count
        // once the remote target acknowledged it (never on enqueue), so the
        // journal cannot compact past an undelivered batch. Cheap integer write
        // — the payload never touches this shard.
        for (chunk, n) in serialize_chunks(events, max_body_bytes())? {
            self.transport
                .send(self.partition, chunk, self.acks.issue(n));
        }
        Ok(outcome)
    }

    // `prune_terminal_step` keeps the default no-op: the remote target owns retention
    // of its own store; this node holds no projected history to prune.
}

/// Tee sink: project to a local authoritative sink AND mirror each batch to a
/// remote transport. Returns the LOCAL outcome, so in-flight accounting,
/// terminal eviction, queries, and the compaction watermark are byte-for-byte as
/// the local sink alone — the remote copy is a decoupled downstream feed. The
/// remote side ships the serialized batch only; it does NOT touch the watermark
/// (the local sink owns it) and needs no in-flight index (the local outcome is
/// authoritative).
pub struct TeeSink {
    partition: u64,
    local: Arc<dyn ProjectionSink>,
    transport: Arc<dyn BatchTransport>,
}

impl TeeSink {
    pub fn new(
        partition: u64,
        local: Arc<dyn ProjectionSink>,
        transport: Arc<dyn BatchTransport>,
    ) -> Self {
        Self {
            partition,
            local,
            transport,
        }
    }
}

impl ProjectionSink for TeeSink {
    fn export_at(&self, base: Option<u64>, events: &[&Event]) -> anyhow::Result<ExportOutcome> {
        // Local is authoritative: its result is what the engine acts on, and a
        // local failure must surface (retried by the exporter loop) so the
        // never-drop-a-batch invariant holds for the canonical read model. Only
        // mirror to the remote once the local projection succeeded.
        let outcome = self.local.export_at(base, events)?;
        match serialize_chunks(events, max_body_bytes()) {
            Ok(chunks) => {
                for (chunk, _) in chunks {
                    self.transport.send(self.partition, chunk, Ack::detached());
                }
            }
            Err(e) => {
                crate::metrics::record_read_model_export_retry();
                tracing::warn!("tee: remote mirror serialization failed (local unaffected): {e}");
            }
        }
        Ok(outcome)
    }

    fn set_projection_behind(&self, behind: bool) {
        self.local.set_projection_behind(behind);
    }

    fn captures_pending(&self) -> bool {
        self.local.captures_pending()
    }

    fn captures_finished(&self) -> u64 {
        self.local.captures_finished()
    }

    fn last_export_stages(&self) -> Option<nanobpmn_read_model::ExportStages> {
        self.local.last_export_stages()
    }

    fn wal_bytes(&self) -> Option<nanobpmn_read_model::WalBytes> {
        self.local.wal_bytes()
    }

    fn acknowledged_watermark(&self) -> Option<u64> {
        // The local sink owns the watermark; the mirror never moves it.
        self.local.acknowledged_watermark()
    }

    fn once_acknowledged(&self, then: Box<dyn FnOnce() + Send>) {
        self.local.once_acknowledged(then)
    }

    fn outcome_published(&self) {
        self.local.outcome_published()
    }

    fn prune_terminal_step(
        &self,
        max_keep: usize,
        sweep: &mut nanobpmn_read_model::RetentionSweep,
    ) -> anyhow::Result<Option<nanobpmn_read_model::EvictionSummary>> {
        // Retention applies to the local authoritative store; the remote target
        // manages its own history.
        self.local.prune_terminal_step(max_keep, sweep)
    }

    fn disable_correlation_gc(&self) -> anyhow::Result<()> {
        self.local.disable_correlation_gc()
    }

    fn reseed_from_adopted_state(
        &self,
        state: &nanobpmn_engine_core::State,
        skipped: bool,
    ) -> anyhow::Result<i64> {
        self.local.reseed_from_adopted_state(state, skipped)
    }

    fn exporting_state(
        &self,
    ) -> anyhow::Result<(nanobpmn_engine_core::ExportingPhase, Option<u64>)> {
        self.local.exporting_state()
    }

    fn record_exporting_phase(
        &self,
        phase: nanobpmn_engine_core::ExportingPhase,
        revision: u64,
    ) -> anyhow::Result<()> {
        self.local.record_exporting_phase(phase, revision)
    }

    fn boot_redelivered(&self) {
        self.local.boot_redelivered()
    }

    fn export_drained(&self) -> bool {
        self.local.export_drained() && self.transport.queued() == 0
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use nanobpmn_engine_core::Event;
    use nanobpmn_engine_core::ProcessInstanceState;

    use super::*;

    #[test]
    fn redact_endpoint_strips_credentials() {
        assert_eq!(
            redact_endpoint("https://user:pw@exp.example:9700/ingest?token=abc#f"),
            "https://exp.example:9700/ingest"
        );
        assert_eq!(
            redact_endpoint("http://tok@10.0.0.5/ingest"),
            "http://10.0.0.5/ingest"
        );
        assert_eq!(
            redact_endpoint("not a url secret"),
            "<unparseable endpoint>"
        );
    }

    #[test]
    fn validate_exporter_secret_rejects_header_invalid_values() {
        for bad in [
            "",
            " ",
            "\n",
            "secret\n",
            "secret\r\n",
            " secret",
            "secret\t",
            "se\ncret",
            "se\rcret",
            "se\u{7f}cret",
            "se\0cret",
            "se\tcret",
            "s\u{e9}cret\u{85}",
        ] {
            assert!(validate_exporter_secret(bad).is_err(), "{bad:?} accepted");
        }
        for good in ["topsecret", "a b", "s3cr3t!@#$%^&*()_+-=", "x"] {
            assert_eq!(validate_exporter_secret(good), Ok(good));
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

    fn completed(key: Key) -> Event {
        Event::ProcessInstanceCompleted { instance_key: key }
    }

    fn terminated(key: Key) -> Event {
        Event::ProcessInstanceTerminated {
            instance_key: key,
            terminated_at: 0,
        }
    }

    /// The engine's authoritative live set after replaying `journal`.
    fn engine_live(journal: &[Event]) -> BTreeSet<Key> {
        let mut live = BTreeSet::new();
        for e in journal {
            match e {
                Event::ProcessInstanceCreated { instance_key, .. } => {
                    live.insert(*instance_key);
                }
                Event::ProcessInstanceCompleted { instance_key }
                | Event::ProcessInstanceTerminated { instance_key, .. } => {
                    live.remove(instance_key);
                }
                _ => {}
            }
        }
        live
    }

    /// One boot of a remote-mode node over `journal` (#2634): seed the index
    /// from the engine's live set and the unacknowledged tail above the
    /// persisted watermark, then redeliver that tail in `window`-sized
    /// exports, exactly as `build_server` does. Returns the sink, the boot
    /// gauge (seed + redelivery delta) and the merged outcome.
    fn boot(
        store: &Arc<ReadStore>,
        base: usize,
        journal: &[Event],
        transport: Arc<HoldingTransport>,
        window: usize,
    ) -> (RemoteSink, usize, ExportOutcome) {
        let live = engine_live(journal);
        let tail = &journal[store.exported_position() - base..];
        let seed = BootSeed::new(live.clone(), tail);
        let gauge_base = seed.active.len();
        let sink = RemoteSink::new(0, store.clone(), transport).with_active_seed(seed);
        let mut total = ExportOutcome {
            terminal_keys: Vec::new(),
            inflight_delta: 0,
        };
        for chunk in tail.chunks(window) {
            let o = sink
                .export_at(None, &chunk.iter().collect::<Vec<_>>())
                .unwrap();
            total.inflight_delta += o.inflight_delta;
            total.terminal_keys.extend(o.terminal_keys);
        }
        let gauge = (gauge_base as i64 + total.inflight_delta) as usize;
        assert_eq!(
            gauge,
            live.len(),
            "boot gauge lands on the engine live count"
        );
        (sink, gauge, total)
    }

    /// Runs the pre-crash node: exports `journal`, acknowledging only the
    /// first `acked` batches (one event each), then "crashes".
    fn pre_crash(store: &Arc<ReadStore>, journal: &[Event], acked: usize) {
        let transport = Arc::new(HoldingTransport::default());
        let sink = RemoteSink::new(0, store.clone(), transport.clone());
        for e in journal {
            sink.export_at(None, &[e]).unwrap();
        }
        let held = std::mem::take(&mut *transport.held.lock().unwrap());
        for (i, ack) in held.into_iter().enumerate() {
            if i < acked {
                ack.ack();
            }
        }
    }

    /// c1 c2 c3 | done1 c4 term2 — the first three were acknowledged before
    /// the crash; 1 and 2 complete in the unacknowledged tail although their
    /// creations were acknowledged; 4 is created in the tail.
    fn crash_journal() -> Vec<Event> {
        vec![
            created(1),
            created(2),
            created(3),
            completed(1),
            created(4),
            terminated(2),
        ]
    }

    /// #2634 review: a newer Raft snapshot adopted at startup drops a live key
    /// without exporting its terminal. The reconcile sweep must retire it from
    /// the seeded index exactly once, never retire a still-live key, and a later
    /// exported terminal for the retired key must not decrement again.
    #[test]
    fn retire_absent_drops_snapshot_removed_keys_once() {
        let index = InflightIndex::seeded([1, 2, 3].into_iter().collect());
        index.finish_boot();
        let candidates = index.candidates();
        // Snapshot adoption removed key 2; key 4 was created after the
        // candidate snapshot (live, but not a candidate).
        let live: BTreeSet<Key> = [1, 3, 4].into_iter().collect();
        // Key 2's terminal is still queued, so its shell is resident.
        let resident: BTreeSet<Key> = [1, 2, 3, 4].into_iter().collect();
        assert_eq!(
            index.retire_absent(&candidates, &live, &resident, true, &|_| true),
            1
        );
        assert_eq!(index.active_count(), 2);
        // Idempotent: a second sweep retires nothing more.
        assert_eq!(
            index.retire_absent(&candidates, &live, &resident, true, &|_| true),
            0
        );
        // A late terminal for the retired key contributes zero to the gauge
        // but is still reported once, so eviction/retirement still happen.
        let late = completed(2);
        let o = index.apply(&[&late]);
        assert_eq!((o.inflight_delta, o.terminal_keys), (0, vec![2]));
        let again = index.apply(&[&late]);
        assert_eq!((again.inflight_delta, again.terminal_keys), (0, vec![]));
    }

    /// #2634 review: a retired key whose terminal is never exported (dropped by
    /// snapshot adoption, so the engine no longer holds it) is not kept.
    #[test]
    fn retired_key_no_longer_resident_is_dropped() {
        let index = InflightIndex::seeded([1, 2].into_iter().collect());
        index.finish_boot();
        let live: BTreeSet<Key> = [1].into_iter().collect();
        assert_eq!(
            index.retire_absent(&index.candidates(), &live, &live, true, &|_| true),
            1
        );
        assert_eq!(index.retired_count(), 0);
        let late = completed(2);
        let o = index.apply(&[&late]);
        assert_eq!((o.inflight_delta, o.terminal_keys), (0, vec![]));
    }

    /// #3723 review: an already-retired key whose partition the sweep did NOT
    /// collect is absent from `resident` only because nothing was gathered for
    /// it; a drained sweep must keep it so its later terminal is still reported.
    #[test]
    fn retired_key_of_uncollected_partition_survives_drained_sweep() {
        let index = InflightIndex::seeded([2].into_iter().collect());
        index.finish_boot();
        let resident: BTreeSet<Key> = [2].into_iter().collect();
        assert_eq!(
            index.retire_absent(
                &index.candidates(),
                &BTreeSet::new(),
                &resident,
                true,
                &|_| true
            ),
            1
        );
        assert_eq!(index.retired_count(), 1);
        let empty = BTreeSet::new();
        index.retire_absent(&index.candidates(), &empty, &empty, true, &|k| k != 2);
        assert_eq!(index.retired_count(), 1);
        assert_eq!(index.apply(&[&completed(2)]).terminal_keys, vec![2]);
    }

    /// #3723: a candidate of a partition the sweep did not collect is absent
    /// from `live` only because nothing was gathered for it.
    #[test]
    fn candidate_of_uncollected_partition_is_not_retired() {
        let index = InflightIndex::seeded([1, 2].into_iter().collect());
        index.finish_boot();
        let empty = BTreeSet::new();
        assert_eq!(
            index.retire_absent(&index.candidates(), &empty, &empty, true, &|k| k != 2),
            1
        );
        assert_eq!(index.candidates().keys(), [2]);
    }

    /// #2634 review: a terminal queued behind a saturated transport keeps its
    /// shell resident, so its retired key survives any number of sweeps and
    /// the terminal is still reported; once the shell is gone it is dropped.
    #[test]
    fn queued_terminal_reported_after_many_sweeps() {
        let index = InflightIndex::seeded([2].into_iter().collect());
        index.finish_boot();
        let live = BTreeSet::new();
        let resident: BTreeSet<Key> = [2].into_iter().collect();
        assert_eq!(
            index.retire_absent(&index.candidates(), &live, &resident, true, &|_| true),
            1
        );
        for _ in 0..5 {
            index.retire_absent(&index.candidates(), &live, &resident, true, &|_| true);
        }
        assert_eq!(index.retired_count(), 1);
        let late = completed(2);
        assert_eq!(index.apply(&[&late]).terminal_keys, vec![2]);
        assert_eq!(index.retired_count(), 0);
        // A retired key whose shell later vanishes is forgotten by the sweep.
        let index = InflightIndex::seeded([3].into_iter().collect());
        index.finish_boot();
        let resident: BTreeSet<Key> = [3].into_iter().collect();
        index.retire_absent(&index.candidates(), &live, &resident, true, &|_| true);
        assert_eq!(index.retired_count(), 1);
        index.retire_absent(&index.candidates(), &live, &BTreeSet::new(), true, &|_| {
            true
        });
        assert_eq!(index.retired_count(), 0);
    }

    /// #2634 review: snapshot adoption evicts a terminal shell while its
    /// completion is still queued behind a blocked export. Until the exporter
    /// queue is observed drained, the retired key is kept even though the
    /// engine no longer holds it, so the late terminal is still reported.
    #[test]
    fn queued_terminal_survives_snapshot_eviction_until_exporter_drains() {
        let index = InflightIndex::seeded([5, 6].into_iter().collect());
        index.finish_boot();
        let none = BTreeSet::new();
        // Key 5 retired while its shell was already evicted, queue busy.
        assert_eq!(
            index.retire_absent(&index.candidates(), &none, &none, false, &|_| true),
            2
        );
        assert_eq!(index.retired_count(), 2);
        // Further busy sweeps never drop them.
        index.retire_absent(&index.candidates(), &none, &none, false, &|_| true);
        assert_eq!(index.retired_count(), 2);
        let late = completed(5);
        assert_eq!(index.apply(&[&late]).terminal_keys, vec![5]);
        // Once drained, the non-resident remainder is forgotten.
        index.retire_absent(&index.candidates(), &none, &none, true, &|_| true);
        assert_eq!(index.retired_count(), 0);
    }

    /// #2634 review: while an export's +1 is not yet in the gauge (e.g. the
    /// send is blocked in transport) its key must not be retired, or the
    /// decrement saturates at zero and the late +1 inflates the gauge.
    #[test]
    fn unpublished_create_is_not_a_reconcile_candidate() {
        let index = InflightIndex::new();
        let c = created(9);
        assert_eq!(index.apply(&[&c]).inflight_delta, 1);
        assert!(index.candidates().keys().is_empty());
        let empty = BTreeSet::new();
        assert_eq!(
            index.retire_absent(&index.candidates(), &empty, &empty, true, &|_| true),
            0
        );
        assert_eq!(index.active_count(), 1);
        index.outcome_published();
        assert_eq!(index.candidates().keys(), [9]);
    }

    /// The remote sink forwards `outcome_published` to its index.
    #[test]
    fn remote_sink_outcome_published_enables_candidates() {
        let store = Arc::new(ReadStore::open(None).expect("open in-memory store"));
        let sink = RemoteSink::new(0, store, Arc::new(NullTransport::default()));
        let c = created(4);
        sink.export_at(None, &[&c]).expect("export");
        assert!(sink.index_handle().candidates().keys().is_empty());
        sink.outcome_published();
        assert_eq!(sink.index_handle().candidates().keys(), [4]);
    }

    /// #2634 review: reconciliation overtaking a queued completion (already
    /// absent from the engine's live set) must not suppress the terminal's
    /// report when the completion is exported afterwards.
    #[test]
    fn reconcile_overtaking_queued_completion_still_reports_terminal() {
        let index = InflightIndex::new();
        let c = created(5);
        index.apply(&[&c]);
        index.outcome_published();
        let candidates = index.candidates();
        let resident: BTreeSet<Key> = [5].into_iter().collect();
        assert_eq!(
            index.retire_absent(&candidates, &BTreeSet::new(), &resident, true, &|_| true),
            1
        );
        let done = completed(5);
        let o = index.apply(&[&done]);
        assert_eq!((o.inflight_delta, o.terminal_keys), (0, vec![5]));
    }

    /// #2634 review: while the boot tail is still being redelivered the seeded
    /// index may hold instances the tail completes (already excluded from the
    /// gauge seed); the sweep must see no candidates until boot finishes.
    #[test]
    fn boot_in_progress_index_exposes_no_candidates() {
        let index = InflightIndex::seeded([1, 2].into_iter().collect());
        let live: BTreeSet<Key> = [2].into_iter().collect();
        assert!(index.candidates().keys().is_empty());
        assert_eq!(
            index.retire_absent(&index.candidates(), &live, &live, true, &|_| true),
            0
        );
        let done = completed(1);
        assert_eq!(index.apply(&[&done]).inflight_delta, -1);
        index.finish_boot();
        assert_eq!(index.candidates().keys(), [2]);
        assert_eq!(
            index.retire_absent(&index.candidates(), &live, &live, true, &|_| true),
            0
        );
    }

    /// The remote sink finishes its index's boot when told the tail landed.
    #[test]
    fn remote_sink_boot_redelivered_enables_reconcile() {
        let store = Arc::new(ReadStore::open(None).expect("open in-memory store"));
        let sink = RemoteSink::new(0, store, Arc::new(NullTransport::default())).with_active_seed(
            BootSeed {
                active: [1].into_iter().collect(),
                live: [1].into_iter().collect(),
            },
        );
        assert!(sink.index_handle().candidates().keys().is_empty());
        sink.boot_redelivered();
        assert_eq!(sink.index_handle().candidates().keys(), [1]);
    }

    /// A key created after the candidate snapshot is never retired, even if it
    /// is absent from a live set collected before its creation.
    #[test]
    fn retire_absent_ignores_keys_created_after_candidates() {
        let index = InflightIndex::new();
        let candidates = index.candidates();
        let created_late = created(7);
        assert_eq!(index.apply(&[&created_late]).inflight_delta, 1);
        assert_eq!(
            index.retire_absent(
                &candidates,
                &BTreeSet::new(),
                &BTreeSet::new(),
                true,
                &|_| true
            ),
            0
        );
        assert_eq!(index.active_count(), 1);
    }

    /// #2634 (1): crash after some acks, restart, exports stall. The boot
    /// in-flight count is the engine's true count, the recovered index agrees
    /// with it, the watermark holds while stalled and catches up exactly once
    /// exports resume.
    #[test]
    fn boot_after_partial_ack_with_stalled_exports_keeps_inflight_exact() {
        let store = Arc::new(ReadStore::open(None).expect("open in-memory store"));
        let base = store.exported_position();
        let journal = crash_journal();
        pre_crash(&store, &journal, 3);
        assert_eq!(store.exported_position(), base + 3);

        let transport = Arc::new(HoldingTransport::default());
        let (sink, gauge, boot) = boot(&store, base, &journal, transport.clone(), 2);
        // Stalled: nothing acknowledged, the watermark holds.
        assert_eq!(store.exported_position(), base + 3);
        assert_eq!(gauge, 2, "in-flight = {{3, 4}}, the engine's live set");
        assert_eq!(sink.active_count(), gauge, "index agrees with the gauge");
        // Exact accounting: seed {{1,2,3}} + tail delta = live set.
        assert_eq!(3 + boot.inflight_delta, gauge as i64);
        // Exports resume: the watermark reaches the journal end, no further.
        for ack in std::mem::take(&mut *transport.held.lock().unwrap()) {
            ack.ack();
        }
        assert_eq!(store.exported_position(), base + journal.len());
        // Post-boot traffic stays exact: a pre-crash instance completing now
        // is a genuine terminal, and a new create counts.
        let o = outcome_of(&sink.index, &[created(5), completed(3)]);
        assert_eq!((o.inflight_delta, o.terminal_keys), (0, vec![3]));
        assert_eq!(sink.active_count(), 2);
    }

    /// #2634 (2): an instance completed before the crash whose creation was
    /// already acknowledged is retired by the boot redelivery.
    #[test]
    fn boot_retires_instance_whose_creation_was_acked_before_crash() {
        let store = Arc::new(ReadStore::open(None).expect("open in-memory store"));
        let base = store.exported_position();
        let journal = crash_journal();
        pre_crash(&store, &journal, 3);
        let (_, _, boot) = boot(
            &store,
            base,
            &journal,
            Arc::new(HoldingTransport::default()),
            1,
        );
        assert_eq!(boot.terminal_keys, vec![1, 2]);
    }

    /// #2634 (3): restarting twice in a row before any ack lands is
    /// idempotent: the same tail, the same accounting, the same retirements,
    /// and the watermark advances exactly once to the journal end.
    #[test]
    fn boot_redelivery_restart_twice_is_idempotent() {
        let store = Arc::new(ReadStore::open(None).expect("open in-memory store"));
        let base = store.exported_position();
        let journal = crash_journal();
        pre_crash(&store, &journal, 3);
        // First restart stalls and crashes again: its acks never land.
        let first_t = Arc::new(HoldingTransport::default());
        let (first, g1, o1) = boot(&store, base, &journal, first_t.clone(), 2);
        let first_count = first.active_count();
        drop(std::mem::take(&mut *first_t.held.lock().unwrap()));
        drop(first);
        assert_eq!(store.exported_position(), base + 3);
        // Second restart over the same watermark.
        let second_t = Arc::new(HoldingTransport::default());
        let (second, g2, o2) = boot(&store, base, &journal, second_t.clone(), 2);
        assert_eq!((g1, first_count), (g2, second.active_count()));
        assert_eq!(o1.inflight_delta, o2.inflight_delta);
        assert_eq!(o1.terminal_keys, o2.terminal_keys);
        for ack in std::mem::take(&mut *second_t.held.lock().unwrap()) {
            ack.ack();
        }
        assert_eq!(store.exported_position(), base + journal.len());
    }

    /// The seed kernel over every small create/terminal interleaving: the tail
    /// applied to the seed always lands on the live set, and reports exactly
    /// the keys the tail drives terminal that were not already terminal.
    #[test]
    fn active_at_watermark_replays_to_the_live_set() {
        // Three keys, each: never created / created only / created+terminal;
        // every split point of the resulting journal is a possible watermark.
        let shapes = [0u8, 1, 2];
        for a in shapes {
            for b in shapes {
                for c in shapes {
                    let mut journal = Vec::new();
                    for (k, s) in [(1, a), (2, b), (3, c)] {
                        if s >= 1 {
                            journal.push(created(k));
                        }
                    }
                    for (k, s) in [(1, a), (2, b), (3, c)] {
                        if s == 2 {
                            journal.push(completed(k));
                        }
                    }
                    let live = engine_live(&journal);
                    for w in 0..=journal.len() {
                        let tail = &journal[w..];
                        let idx = InflightIndex::seeded(active_at_watermark(&live, tail));
                        let o = outcome_of(&idx, tail);
                        let before = engine_live(&journal[..w]);
                        assert_eq!(idx.active.lock().unwrap().clone(), live);
                        assert_eq!(before.len() as i64 + o.inflight_delta, live.len() as i64);
                        let want: Vec<Key> = tail
                            .iter()
                            .filter_map(|e| match e {
                                Event::ProcessInstanceCompleted { instance_key } => {
                                    Some(*instance_key)
                                }
                                _ => None,
                            })
                            .collect();
                        assert_eq!(o.terminal_keys, want);
                    }
                }
            }
        }
    }

    fn outcome_of(idx: &InflightIndex, evs: &[Event]) -> ExportOutcome {
        let refs: Vec<&Event> = evs.iter().collect();
        idx.apply(&refs)
    }

    #[test]
    fn create_then_complete_nets_to_zero_inflight() {
        let idx = InflightIndex::new();
        let o = outcome_of(&idx, &[created(1), created(2), completed(1)]);
        assert_eq!(o.inflight_delta, 1); // +2 creates, -1 completion
        assert_eq!(o.terminal_keys, vec![1]);
        assert_eq!(idx.active_count(), 1); // key 2 still active
    }

    /// Epic #1357 failure-injection guard: a poisoned in-flight-index mutex must
    /// be RECOVERED, not panicked — the exporter path must keep projecting even
    /// if some thread panicked while holding the index lock.
    #[test]
    fn poisoned_inflight_lock_is_recovered_not_panicked() {
        let idx = InflightIndex::new();
        outcome_of(&idx, &[created(1)]);

        let active = &idx.active;
        let prev = std::panic::take_hook();
        std::panic::set_hook(Box::new(|_| {}));
        let poisoned = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = active.lock().unwrap();
            panic!("deliberate poison for the recovery test");
        }));
        std::panic::set_hook(prev);
        assert!(poisoned.is_err(), "the poisoning panic must propagate");
        assert!(
            idx.active.lock().is_err(),
            "the mutex is now poisoned (test precondition)"
        );

        // Both locked paths still work.
        let o = outcome_of(&idx, &[created(2), completed(1)]);
        assert_eq!(o.inflight_delta, 0);
        assert_eq!(idx.active_count(), 1);
    }

    #[test]
    fn redelivered_create_is_idempotent() {
        let idx = InflightIndex::new();
        assert_eq!(outcome_of(&idx, &[created(7)]).inflight_delta, 1);
        // Re-delivery of the same create must not move the gauge.
        let o = outcome_of(&idx, &[created(7)]);
        assert_eq!(o.inflight_delta, 0);
        assert!(o.terminal_keys.is_empty());
        assert_eq!(idx.active_count(), 1);
    }

    #[test]
    fn redelivered_terminal_is_idempotent() {
        let idx = InflightIndex::new();
        outcome_of(&idx, &[created(3)]);
        let first = outcome_of(&idx, &[completed(3)]);
        assert_eq!(first.inflight_delta, -1);
        assert_eq!(first.terminal_keys, vec![3]);
        // Re-delivered completion: already evicted, must be a no-op.
        let second = outcome_of(&idx, &[completed(3)]);
        assert_eq!(second.inflight_delta, 0);
        assert!(second.terminal_keys.is_empty());
        assert_eq!(idx.active_count(), 0);
    }

    #[test]
    fn terminated_counts_as_terminal() {
        let idx = InflightIndex::new();
        outcome_of(&idx, &[created(9)]);
        let o = outcome_of(&idx, &[terminated(9)]);
        assert_eq!(o.inflight_delta, -1);
        assert_eq!(o.terminal_keys, vec![9]);
    }

    #[test]
    fn terminal_without_matching_active_is_ignored() {
        let idx = InflightIndex::new();
        // Completion for a never-seen key: not a genuine transition.
        let o = outcome_of(&idx, &[completed(42)]);
        assert_eq!(o.inflight_delta, 0);
        assert!(o.terminal_keys.is_empty());
    }

    #[test]
    fn remote_sink_serializes_and_advances_watermark() {
        let store = Arc::new(ReadStore::open(None).expect("open in-memory store"));
        let transport = Arc::new(NullTransport::default());
        let sink = RemoteSink::new(0, store.clone(), transport.clone());
        let start = store.exported_position();
        let evs = [created(1), created(2), completed(1)];
        let refs: Vec<&Event> = evs.iter().collect();
        let o = sink.export_at(None, &refs).expect("remote export");
        assert_eq!(o.inflight_delta, 1);
        assert_eq!(o.terminal_keys, vec![1]);
        // Watermark advanced by event count; one batch shipped to transport.
        assert_eq!(store.exported_position(), start + 3);
        assert_eq!(transport.dropped(), 1);
    }

    /// A transport that holds every batch's ack until the test releases it.
    #[derive(Default)]
    struct HoldingTransport {
        held: Mutex<Vec<Ack>>,
    }

    impl BatchTransport for HoldingTransport {
        fn send(&self, _partition: u64, _payload: Vec<u8>, ack: Ack) {
            self.held.lock().unwrap().push(ack);
        }
    }

    #[test]
    fn remote_sink_watermark_waits_for_remote_ack() {
        // #2271: the watermark advanced on enqueue, so a crash could compact the
        // journal past a batch the exporter never accepted.
        let store = Arc::new(ReadStore::open(None).expect("open in-memory store"));
        let transport = Arc::new(HoldingTransport::default());
        let sink = RemoteSink::new(0, store.clone(), transport.clone());
        let start = store.exported_position();
        let a = [created(1), created(2)];
        let b = [completed(1)];
        sink.export_at(None, &a.iter().collect::<Vec<_>>()).unwrap();
        sink.export_at(None, &b.iter().collect::<Vec<_>>()).unwrap();
        assert_eq!(store.exported_position(), start, "nothing acked yet");
        assert_eq!(sink.unacked_batches(), 2);
        let mut held = std::mem::take(&mut *transport.held.lock().unwrap());
        let second = held.pop().unwrap();
        let first = held.pop().unwrap();
        // Out-of-order ack: the later batch alone must not move the watermark.
        second.ack();
        assert_eq!(store.exported_position(), start);
        first.ack();
        assert_eq!(store.exported_position(), start + 3);
        assert_eq!(sink.unacked_batches(), 0);
    }

    #[test]
    fn acks_behind_a_stalled_batch_coalesce_into_bounded_state() {
        let committed = Arc::new(Mutex::new(0usize));
        let c = committed.clone();
        let tracker = AckTracker::new(move |n| {
            *c.lock().unwrap() += n;
            Ok(())
        });
        let stalled = tracker.issue(1);
        // Ack later batches in a scrambled order behind the stalled one.
        let mut later: Vec<Ack> = (0..1000).map(|_| tracker.issue(2)).collect();
        let mut odd = Vec::new();
        let mut i = 0;
        while let Some(a) = later.pop() {
            if i % 2 == 0 {
                a.ack();
            } else {
                odd.push(a);
            }
            i += 1;
        }
        for a in odd {
            a.ack();
        }
        assert_eq!(tracker.state.lock().unwrap().early.len(), 1);
        assert_eq!(*committed.lock().unwrap(), 0);
        stalled.ack();
        assert_eq!(*committed.lock().unwrap(), 2001);
        assert_eq!(tracker.outstanding(), 0);
        assert!(tracker.state.lock().unwrap().early.is_empty());
    }

    #[test]
    fn dropped_ack_holds_the_watermark_forever() {
        let committed = Arc::new(Mutex::new(0usize));
        let c = committed.clone();
        let tracker = AckTracker::new(move |n| {
            *c.lock().unwrap() += n;
            Ok(())
        });
        let lost = tracker.issue(5);
        let later = tracker.issue(7);
        drop(lost);
        later.ack();
        assert_eq!(*committed.lock().unwrap(), 0);
        assert_eq!(tracker.outstanding(), 2);
    }

    /// #5018 review: with one batch stuck and later ones delivered, a callback
    /// per batch does not pile up. The oldest and the newest still run.
    #[test]
    fn callbacks_behind_a_stalled_batch_are_bounded() {
        let ran = Arc::new(Mutex::new(Vec::new()));
        let tracker = AckTracker::new(|_| Ok(()));
        let stalled = tracker.issue(1);
        for n in 0..10_000 {
            let ran = ran.clone();
            tracker.issue(1).ack();
            tracker.once_committed(Box::new(move || ran.lock().unwrap().push(n)));
        }
        assert_eq!(tracker.state.lock().unwrap().waiting.len(), WAITING_CAP);
        assert!(ran.lock().unwrap().is_empty());
        stalled.ack();
        let ran = ran.lock().unwrap();
        assert_eq!((ran.first(), ran.last()), (Some(&0), Some(&9_999)));
        assert_eq!(ran.len(), WAITING_CAP);
    }

    /// #5018 review: what waits for durable delivery runs once every batch
    /// issued before it is acknowledged and committed, and not earlier.
    #[test]
    fn callbacks_wait_for_every_earlier_batch() {
        use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
        let fail = Arc::new(AtomicBool::new(false));
        let f = fail.clone();
        let tracker = AckTracker::new(move |_| {
            anyhow::ensure!(!f.load(SeqCst), "injected");
            Ok(())
        });
        let ran = Arc::new(Mutex::new(Vec::new()));
        let wait = |name: &'static str| {
            let ran = ran.clone();
            tracker.once_committed(Box::new(move || ran.lock().unwrap().push(name)));
        };
        wait("idle");
        assert_eq!(*ran.lock().unwrap(), ["idle"]);
        let (first, second) = (tracker.issue(1), tracker.issue(1));
        wait("both");
        let third = tracker.issue(1);
        wait("all");
        second.ack();
        assert_eq!(*ran.lock().unwrap(), ["idle"]);
        fail.store(true, SeqCst);
        first.ack();
        assert_eq!(*ran.lock().unwrap(), ["idle"], "not committed");
        fail.store(false, SeqCst);
        third.ack();
        assert_eq!(*ran.lock().unwrap(), ["idle", "both", "all"]);
    }

    #[test]
    fn failed_commit_is_retried_on_the_next_ack() {
        let fail = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let committed = Arc::new(Mutex::new(0usize));
        let (f, c) = (fail.clone(), committed.clone());
        let tracker = AckTracker::new(move |n| {
            if f.load(std::sync::atomic::Ordering::SeqCst) {
                anyhow::bail!("injected");
            }
            *c.lock().unwrap() += n;
            Ok(())
        });
        tracker.issue(2).ack();
        assert_eq!(*committed.lock().unwrap(), 0);
        fail.store(false, std::sync::atomic::Ordering::SeqCst);
        tracker.issue(3).ack();
        assert_eq!(*committed.lock().unwrap(), 5);
    }

    #[test]
    fn http_transport_acks_only_after_a_2xx() {
        use std::sync::atomic::Ordering;
        let (addr, hits) = spawn_status_then_ok(
            b"HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
        );
        let committed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let hits_at_commit = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (c, h, seen) = (committed.clone(), hits.clone(), hits_at_commit.clone());
        let tracker = AckTracker::new(move |n| {
            seen.store(h.load(Ordering::SeqCst), Ordering::SeqCst);
            c.fetch_add(n, Ordering::SeqCst);
            Ok(())
        });
        let transport = HttpBatchTransport::new(format!("http://{addr}/ingest"), None, 4, 1);
        transport.send(1, b"[]".to_vec(), tracker.issue(4));
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while committed.load(Ordering::SeqCst) == 0 && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        assert_eq!(committed.load(Ordering::SeqCst), 4);
        // The first POST was refused (503): acking before the retry succeeded
        // would be the enqueue-time advance this guards against.
        assert!(
            hits_at_commit.load(Ordering::SeqCst) >= 2,
            "acked only after the retried POST succeeded"
        );
    }

    /// The watermark commit is a synchronous SQLite write; run on the sender's
    /// current-thread runtime it would stall every other in-flight delivery and
    /// retry timer, so it must run off that thread.
    #[test]
    fn http_transport_commits_off_the_sender_runtime_thread() {
        let (addr, _hits) = spawn_status_then_ok(
            b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
        );
        let (tx, rx) = std::sync::mpsc::channel::<Option<String>>();
        let tx = std::sync::Mutex::new(tx);
        let tracker = AckTracker::new(move |_| {
            let name = std::thread::current().name().map(str::to_owned);
            let _ = tx.lock().unwrap_or_else(|e| e.into_inner()).send(name);
            Ok(())
        });
        let transport = HttpBatchTransport::new(format!("http://{addr}/ingest"), None, 4, 1);
        transport.send(1, b"[]".to_vec(), tracker.issue(1));
        let name = rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("commit ran");
        assert_ne!(name.as_deref(), Some("nanobpmn-exporter-http"));
    }

    /// #4495: exporting through a sink over a local store only queues the
    /// archive capture, whatever its size. The store's capture worker archives
    /// it once the sink says that no more batches wait, also through a tee.
    #[test]
    fn local_sinks_leave_archiving_to_the_capture_worker() {
        for teed in [false, true] {
            let dir = std::env::temp_dir().join(format!(
                "nano-4534-paced-sink-{}-{teed}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            let store = Arc::new(ReadStore::open(Some(&dir.join("read-model.sqlite"))).unwrap());
            let archive = store.terminal_archive().unwrap().to_path_buf();
            let archived = || {
                rusqlite::Connection::open(&archive)
                    .unwrap()
                    .query_row("SELECT COUNT(*) FROM process_instances", [], |r| {
                        r.get::<_, i64>(0)
                    })
                    .unwrap_or(0)
            };
            let local = store.clone() as Arc<dyn ProjectionSink>;
            let sink: Arc<dyn ProjectionSink> = if teed {
                Arc::new(TeeSink::new(0, local, Arc::new(NullTransport::default())))
            } else {
                local
            };
            let evs: Vec<Event> = (100..200)
                .flat_map(|k| [created(k), completed(k)])
                .collect();
            sink.export_at(None, &evs.iter().collect::<Vec<_>>())
                .expect("export");
            assert_eq!(archived(), 0, "teed={teed}: archived with the export");
            assert!(!sink.captures_pending(), "teed={teed}: no worker runs");

            // The worker leaves so few to it while more batches wait.
            sink.set_projection_behind(true);
            let worker = store
                .start_capture_worker(Box::new(|_| {}))
                .unwrap()
                .expect("the store has an archive");
            assert!(sink.captures_pending(), "teed={teed}");
            assert_eq!(sink.captures_finished(), 0, "teed={teed}");
            sink.set_projection_behind(false);
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
            while sink.captures_pending() {
                assert!(std::time::Instant::now() < deadline, "teed={teed}: stuck");
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            assert_eq!(archived(), 100, "teed={teed}");
            assert!(sink.captures_finished() > 0, "teed={teed}");
            drop(worker);
            drop(sink);
            drop(store);
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    #[test]
    fn tee_returns_local_outcome_and_mirrors() {
        let local = Arc::new(ReadStore::open(None).unwrap());
        let transport = Arc::new(NullTransport::default());
        let tee = TeeSink::new(
            0,
            local.clone() as Arc<dyn ProjectionSink>,
            transport.clone(),
        );
        let evs = [created(5)];
        let refs: Vec<&Event> = evs.iter().collect();
        let o = tee.export_at(None, &refs).expect("tee export");
        assert_eq!(o.inflight_delta, 1);
        // Local projected (watermark advanced exactly once — no double count).
        assert_eq!(local.exported_position(), 1);
        // Batch mirrored to the transport exactly once.
        assert_eq!(transport.dropped(), 1);
    }

    /// #4619 review: a tee projects into the same local store as the default
    /// sink, so it reports that store's export stages and WAL sizes.
    #[test]
    fn tee_reports_the_local_stages_and_wal() {
        let dir = std::env::temp_dir().join(format!("nano-4619-tee-wal-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let local = Arc::new(ReadStore::open(Some(&dir.join("read-model.sqlite"))).unwrap());
        let tee = TeeSink::new(
            0,
            local.clone() as Arc<dyn ProjectionSink>,
            Arc::new(NullTransport::default()),
        );
        let evs = [created(5), created(6)];
        tee.export_at(None, &evs.iter().collect::<Vec<_>>())
            .expect("tee export");
        assert_eq!(tee.last_export_stages().map(|s| s.events), Some(2));
        assert!(tee.wal_bytes().is_some_and(|w| w.read_model > 0));
        drop(tee);
        drop(local);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #4619 review, the defect class: a defaulted [`ProjectionSink`] method
    /// the tee does not define silently answers for the local store. So the
    /// tee must define every method of the trait.
    #[test]
    fn tee_defines_every_projection_sink_method() {
        // The names of the methods directly inside the block opened by `head`.
        fn methods<'a>(source: &'a str, head: &str) -> Vec<&'a str> {
            let (_, body) = source.split_once(head).expect("the block exists");
            let (body, _) = body.split_once("\n}\n").expect("the block ends");
            body.lines()
                .filter_map(|l| l.strip_prefix("    fn ")?.split('(').next())
                .collect()
        }
        let declared = methods(
            include_str!("readstore.rs"),
            "\npub trait ProjectionSink: Send + Sync {",
        );
        let defined = methods(
            include_str!("remote_sink.rs"),
            "\nimpl ProjectionSink for TeeSink {",
        );
        assert!(declared.contains(&"export_at") && declared.contains(&"wal_bytes"));
        let missing: Vec<_> = declared.iter().filter(|m| !defined.contains(m)).collect();
        assert!(missing.is_empty(), "TeeSink does not forward {missing:?}");
    }

    /// #3611: the tee hands the batch's journal position to its local store,
    /// so a re-shipped overlapping prefix is skipped there and the local
    /// cursor does not move past journal events that were never delivered.
    #[test]
    fn tee_passes_the_batch_position_to_the_local_store() {
        let local = Arc::new(ReadStore::open(None).unwrap());
        let transport = Arc::new(NullTransport::default());
        let tee = TeeSink::new(
            0,
            local.clone() as Arc<dyn ProjectionSink>,
            transport.clone(),
        );
        let evs = [created(5), created(6)];
        let refs: Vec<&Event> = evs.iter().collect();
        tee.export_at(Some(0), &refs).expect("tee export");
        tee.export_at(Some(0), &refs).expect("overlap re-export");
        assert_eq!(local.exported_position(), 2, "the overlap is skipped");
    }

    #[test]
    fn serialize_chunks_single_when_under_budget() {
        let evs = [created(1), created(2), completed(1)];
        let refs: Vec<&Event> = evs.iter().collect();
        let chunks = serialize_chunks(&refs, 4 * 1024 * 1024).unwrap();
        assert_eq!(chunks.len(), 1);
        // Round-trips as a JSON array of exactly the input events, in order.
        let parsed: Vec<serde_json::Value> = serde_json::from_slice(&chunks[0].0).unwrap();
        assert_eq!(parsed.len(), 3);
    }

    #[test]
    fn serialize_chunks_splits_over_budget_preserving_order() {
        // Ten events; a tiny budget forces multiple chunks. Every chunk must be
        // a valid JSON array, none may exceed the budget (except a lone oversized
        // event), and concatenating the chunks' elements must equal the input.
        let evs: Vec<Event> = (0..10).map(|k| created(k as Key)).collect();
        let refs: Vec<&Event> = evs.iter().collect();
        let one = serde_json::to_vec(refs[0]).unwrap().len();
        let budget = one * 3; // ~a couple events per chunk
        let chunks = serialize_chunks(&refs, budget).unwrap();
        assert!(chunks.len() > 1, "expected the batch to split");
        let mut total = 0usize;
        for (chunk, n) in &chunks {
            let parsed: Vec<serde_json::Value> = serde_json::from_slice(chunk).unwrap();
            assert!(!parsed.is_empty());
            assert_eq!(*n, parsed.len(), "chunk event count matches its payload");
            total += parsed.len();
            // A multi-element chunk must respect the budget.
            if parsed.len() > 1 {
                assert!(
                    chunk.len() <= budget,
                    "chunk {} exceeded budget",
                    chunk.len()
                );
            }
        }
        assert_eq!(
            total, 10,
            "no event may be lost or duplicated across chunks"
        );
    }

    #[test]
    fn serialize_chunks_emits_oversized_single_event_alone() {
        // A single event larger than the budget cannot be split: it must still
        // be emitted (on its own) rather than dropped or looped forever.
        let evs = [created(1)];
        let refs: Vec<&Event> = evs.iter().collect();
        let chunks = serialize_chunks(&refs, 1).unwrap();
        assert_eq!(chunks.len(), 1);
        let parsed: Vec<serde_json::Value> = serde_json::from_slice(&chunks[0].0).unwrap();
        assert_eq!(parsed.len(), 1);
    }

    #[test]
    fn serialize_chunks_redacts_password_hashes_keeping_counts() {
        use nanobpmn_engine_core::identity::{IdentityRecord, User};
        let secret = "$argon2id$v=19$m=19456,t=2,p=1$U0VDUkVU$SECRETHASH";
        let user = Event::IdentityChanged {
            revision: 0,
            record: IdentityRecord::UserCreated(User {
                key: 7,
                username: "alice".into(),
                name: String::new(),
                email: String::new(),
                password_hash: secret.into(),
            }),
        };
        let staged = Event::DeploymentInstallStaged {
            records: vec![user.clone()],
            unit: 1,
            seq: 0,
            marked: true,
        };
        let fragment = Event::DeploymentInstallFragmentStaged {
            unit: 1,
            seq: 1,
            bytes: format!("{{\"password_hash\":\"{secret}"),
            identity: true,
            model_capabilities: Vec::new(),
            revision: false,
        };
        let events = [&user, &staged, &fragment];
        let chunks = serialize_chunks(&events, 4 * 1024 * 1024).unwrap();
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].1, 3, "one exported event per event");
        let body = String::from_utf8(chunks[0].0.clone()).unwrap();
        assert!(!body.contains("SECRETHASH"), "{body}");
        let decoded: Vec<Event> = serde_json::from_str(&body).unwrap();
        assert_eq!(decoded.len(), 3);
    }

    #[test]
    fn serialize_chunks_empty_is_no_chunks() {
        let chunks = serialize_chunks(&[], 4096).unwrap();
        assert!(chunks.is_empty());
    }

    /// Spawns a throwaway mock exporter on 127.0.0.1 that holds each request for
    /// `hold` and records the peak number of *simultaneous* in-flight requests.
    /// Returns (address, peak-counter, delivered-counter).
    fn spawn_mock_exporter(
        hold: std::time::Duration,
    ) -> (
        std::net::SocketAddr,
        Arc<std::sync::atomic::AtomicUsize>,
        Arc<std::sync::atomic::AtomicUsize>,
    ) {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let peak = Arc::new(AtomicUsize::new(0));
        let delivered = Arc::new(AtomicUsize::new(0));
        let (addr_tx, addr_rx) = std::sync::mpsc::channel();
        let peak_bg = peak.clone();
        let delivered_bg = delivered.clone();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                addr_tx.send(listener.local_addr().unwrap()).unwrap();
                let cur = Arc::new(AtomicUsize::new(0));
                loop {
                    let (mut sock, _) = listener.accept().await.unwrap();
                    let (peak, delivered, cur) =
                        (peak_bg.clone(), delivered_bg.clone(), cur.clone());
                    tokio::spawn(async move {
                        use tokio::io::{AsyncReadExt, AsyncWriteExt};
                        let now = cur.fetch_add(1, Ordering::SeqCst) + 1;
                        peak.fetch_max(now, Ordering::SeqCst);
                        let mut buf = [0u8; 8192];
                        let _ = sock.read(&mut buf).await;
                        tokio::time::sleep(hold).await;
                        delivered.fetch_add(1, Ordering::SeqCst);
                        cur.fetch_sub(1, Ordering::SeqCst);
                        let _ = sock
                            .write_all(b"HTTP/1.1 204 No Content\r\ncontent-length: 0\r\n\r\n")
                            .await;
                    });
                }
            });
        });
        (addr_rx.recv().unwrap(), peak, delivered)
    }

    #[test]
    fn http_transport_pipelines_concurrent_posts() {
        use std::sync::atomic::Ordering;
        let (addr, peak, delivered) = spawn_mock_exporter(std::time::Duration::from_millis(150));
        let endpoint = format!("http://{addr}/ingest");
        let transport = HttpBatchTransport::new(endpoint, None, 64, 4);
        for i in 0..8u64 {
            transport.send(i, format!("[{{\"n\":{i}}}]").into_bytes(), Ack::detached());
        }
        // Serial (concurrency 1) would take ~8*150ms=1.2s; concurrency 4 ~300ms.
        // Poll for full delivery AND drain with generous slack for CI scheduling.
        // The mock server bumps `delivered` just *before* it writes the 204,
        // whereas `queued()` only decrements once the client has received that
        // 204 and the delivery task runs its `fetch_sub`. Gating solely on
        // `delivered == 8` therefore races the `queued() == 0` assertion below:
        // the last batch can be counted delivered while its response is still
        // in flight. Gate on both so the drain assertion is deterministic.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while (delivered.load(Ordering::SeqCst) < 8 || transport.queued() != 0)
            && std::time::Instant::now() < deadline
        {
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        assert_eq!(delivered.load(Ordering::SeqCst), 8, "all batches delivered");
        assert!(
            peak.load(Ordering::SeqCst) >= 2,
            "expected pipelined (concurrent) delivery, peak was {}",
            peak.load(Ordering::SeqCst)
        );
        assert_eq!(transport.queued(), 0, "outstanding depth drains to zero");
    }

    #[test]
    fn http_transport_concurrency_one_is_strictly_serial() {
        use std::sync::atomic::Ordering;
        let (addr, peak, delivered) = spawn_mock_exporter(std::time::Duration::from_millis(40));
        let endpoint = format!("http://{addr}/ingest");
        let transport = HttpBatchTransport::new(endpoint, None, 64, 1);
        for i in 0..5u64 {
            transport.send(i, format!("[{{\"n\":{i}}}]").into_bytes(), Ack::detached());
        }
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while delivered.load(Ordering::SeqCst) < 5 && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        assert_eq!(delivered.load(Ordering::SeqCst), 5, "all batches delivered");
        assert_eq!(
            peak.load(Ordering::SeqCst),
            1,
            "concurrency=1 must never have two POSTs in flight (ordered delivery)"
        );
    }

    #[test]
    fn exporter_secret_check_rejects_missing_wrong_and_prefix() {
        assert!(exporter_secret_ok(Some(b"s3cret"), b"s3cret"));
        assert!(!exporter_secret_ok(None, b"s3cret"));
        assert!(!exporter_secret_ok(Some(b"s3cres"), b"s3cret"));
        assert!(!exporter_secret_ok(Some(b"s3cre"), b"s3cret"));
        assert!(!exporter_secret_ok(Some(b"s3cret!"), b"s3cret"));
        assert!(!exporter_secret_ok(Some(b""), b"s3cret"));
        // An empty configured secret never authenticates anything.
        assert!(!exporter_secret_ok(Some(b""), b""));
        // Long/short presented values of any length are rejected (digest compare).
        assert!(!exporter_secret_ok(Some(&[b'x'; 4096]), b"s3cret"));
    }

    #[test]
    fn insecure_endpoint_detection() {
        assert!(endpoint_is_insecure("http://10.0.0.5:9700/ingest"));
        assert!(endpoint_is_insecure("HTTP://exporter.internal/ingest"));
        assert!(endpoint_is_insecure("http://user@exporter:9700/ingest"));
        assert!(!endpoint_is_insecure("https://10.0.0.5:9700/ingest"));
        assert!(!endpoint_is_insecure("http://127.0.0.1:9700/ingest"));
        assert!(!endpoint_is_insecure("http://localhost:9700/ingest"));
        assert!(!endpoint_is_insecure("http://[::1]:9700/ingest"));
        assert!(endpoint_is_insecure("http://[fd00::1]:9700/ingest"));
        // Parser-differential class: the host inspected must be the host the
        // WHATWG parser (reqwest) actually connects to.
        assert!(endpoint_is_insecure(
            "http://10.0.0.5\\@localhost:9700/ingest"
        ));
        assert!(endpoint_is_insecure(
            "http://10.0.0.5\\@127.0.0.1:9700/ingest"
        ));
        assert!(endpoint_is_insecure("http://localhost.evil.example/ingest"));
        assert!(!endpoint_is_insecure("http://127.000.000.001:9700/ingest"));
        assert!(endpoint_is_insecure("not a url"));
    }

    #[test]
    fn http_transport_sends_shared_secret_header() {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = std::sync::mpsc::channel::<String>();
        std::thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let mut buf = [0u8; 8192];
            // Read until the end of the header block: one `read` may return
            // a partial request.
            let mut n = 0;
            while !buf[..n].windows(4).any(|w| w == b"\r\n\r\n") && n < buf.len() {
                let got = sock.read(&mut buf[n..]).unwrap();
                if got == 0 {
                    break;
                }
                n += got;
            }
            tx.send(String::from_utf8_lossy(&buf[..n]).to_ascii_lowercase())
                .unwrap();
            let _ = sock.write_all(b"HTTP/1.1 204 No Content\r\ncontent-length: 0\r\n\r\n");
        });
        let transport = HttpBatchTransport::new(
            format!("http://{addr}/ingest"),
            Some("topsecret".into()),
            4,
            1,
        );
        transport.send(7, b"[]".to_vec(), Ack::detached());
        let req = rx.recv_timeout(std::time::Duration::from_secs(5)).unwrap();
        assert!(
            req.contains(&format!("{EXPORTER_SECRET_HEADER}: topsecret")),
            "secret header missing from request: {req}"
        );
    }

    /// A 307/308 from the exporter must never forward the batch and the shared
    /// secret to another origin: the exporter client does not follow redirects.
    #[test]
    fn exporter_client_does_not_follow_redirects() {
        use std::io::{Read, Write};
        use std::sync::atomic::Ordering;
        let target = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let target_addr = target.local_addr().unwrap();
        target.set_nonblocking(true).unwrap();
        for code in [
            "307 Temporary Redirect",
            "308 Permanent Redirect",
            "302 Found",
        ] {
            let origin = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let origin_addr = origin.local_addr().unwrap();
            let resp = format!(
                "HTTP/1.1 {code}\r\nlocation: http://{target_addr}/steal\r\ncontent-length: 0\r\n\r\n"
            );
            std::thread::spawn(move || {
                let (mut sock, _) = origin.accept().unwrap();
                let mut buf = [0u8; 8192];
                let _ = sock.read(&mut buf).unwrap();
                let _ = sock.write_all(resp.as_bytes());
            });
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let status = rt.block_on(async {
                build_exporter_client()
                    .unwrap()
                    .post(format!("http://{origin_addr}/ingest"))
                    .header(EXPORTER_SECRET_HEADER, "topsecret")
                    .body("[]")
                    .send()
                    .await
                    .unwrap()
                    .status()
            });
            assert!(status.is_redirection(), "{code}: got {status}");
            let leaked = Arc::new(std::sync::atomic::AtomicBool::new(false));
            if target.accept().is_ok() {
                leaked.store(true, Ordering::SeqCst);
            }
            assert!(
                !leaked.load(Ordering::SeqCst),
                "{code}: request followed to redirect target"
            );
        }
    }

    /// Serves `first` to the first request and 204 to every later one; counts
    /// requests. Used to prove an auth rejection is retried, not dropped.
    fn spawn_status_then_ok(
        first: &'static [u8],
    ) -> (std::net::SocketAddr, Arc<std::sync::atomic::AtomicUsize>) {
        use std::io::{Read, Write};
        use std::sync::atomic::Ordering;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let hits_bg = hits.clone();
        std::thread::spawn(move || {
            for sock in listener.incoming() {
                let Ok(mut sock) = sock else { return };
                let mut buf = [0u8; 8192];
                let _ = sock.read(&mut buf);
                let n = hits_bg.fetch_add(1, Ordering::SeqCst);
                let resp: &[u8] = if n == 0 {
                    first
                } else {
                    b"HTTP/1.1 204 No Content\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                };
                let _ = sock.write_all(resp);
            }
        });
        (addr, hits)
    }

    fn assert_auth_rejection_is_retried(first: &'static [u8]) {
        use std::sync::atomic::Ordering;
        let (addr, hits) = spawn_status_then_ok(first);
        let transport = HttpBatchTransport::new(format!("http://{addr}/ingest"), None, 4, 1);
        transport.send(3, b"[]".to_vec(), Ack::detached());
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while (hits.load(Ordering::SeqCst) < 2 || transport.queued() != 0)
            && std::time::Instant::now() < deadline
        {
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        assert!(
            hits.load(Ordering::SeqCst) >= 2,
            "auth rejection must be retried, not dropped"
        );
        assert_eq!(transport.queued(), 0, "batch delivered after retry");
    }

    #[test]
    fn http_transport_retries_401_until_delivered() {
        assert_auth_rejection_is_retried(
            b"HTTP/1.1 401 Unauthorized\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
        );
    }

    #[test]
    fn http_transport_retries_403_until_delivered() {
        assert_auth_rejection_is_retried(
            b"HTTP/1.1 403 Forbidden\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
        );
    }

    #[test]
    fn auth_rejection_classification() {
        assert!(is_auth_rejection(reqwest::StatusCode::UNAUTHORIZED));
        assert!(is_auth_rejection(reqwest::StatusCode::FORBIDDEN));
        assert!(!is_auth_rejection(reqwest::StatusCode::PAYLOAD_TOO_LARGE));
        assert!(!is_auth_rejection(reqwest::StatusCode::BAD_REQUEST));
    }

    /// #2775: the boot tail recreates a key a snapshot adopted before the
    /// crash already dropped (no terminal follows). The gauge is seeded with
    /// the live count and never counted it, so finishing boot must take it out
    /// of the Active set without the sweep decrementing the gauge for it.
    #[test]
    fn boot_tail_recreating_a_dropped_key_is_not_decremented() {
        let tail = vec![created(7), created(8)];
        // Key 7 was dropped by an adopted snapshot: not live.
        let live: BTreeSet<Key> = [8].into_iter().collect();
        let index = InflightIndex::seeded_for_boot(BootSeed::new(live.clone(), &tail));
        let refs: Vec<&Event> = tail.iter().collect();
        index.apply(&refs);
        index.outcome_published();
        index.finish_boot();
        assert_eq!(index.active_count(), live.len());
        let candidates = index.candidates();
        assert_eq!(
            index.retire_absent(&candidates, &live, &live, true, &|_| true),
            0,
            "a dropped key replayed at boot was decremented from the gauge"
        );
        assert_eq!(index.active_count(), live.len());
    }

    /// A state holding `keys`, each in the given instance state.
    fn adopted(keys: &[(Key, ProcessInstanceState)]) -> State {
        let mut journal = crate::journal::Journal::in_memory();
        let process = nanobpmn_engine_core::ProcessBuilder::new("p")
            .start_event("s")
            .user_task("wait")
            .end_event("e")
            .connect("s", "wait")
            .connect("wait", "e")
            .build()
            .expect("valid process");
        let _ = journal
            .apply_synced(nanobpmn_engine_core::Command::DeployProcess(process))
            .unwrap();
        let _ = journal
            .apply_synced(nanobpmn_engine_core::Command::create_instance("p"))
            .unwrap();
        let mut state = journal.state().clone();
        let template = state.instances.values().next().expect("instance").clone();
        state.instances.clear();
        for (key, instance_state) in keys {
            let mut inst = template.clone();
            inst.key = *key;
            inst.state = *instance_state;
            state.instances.insert(*key, inst);
        }
        state
    }

    fn sink_with(events: &[Event]) -> RemoteSink {
        let store = Arc::new(ReadStore::open(None).expect("open in-memory store"));
        let sink = RemoteSink::new(0, store, Arc::new(NullTransport::default()));
        sink.export_at(None, &events.iter().collect::<Vec<_>>())
            .unwrap();
        sink.outcome_published();
        sink
    }

    /// #4499: a snapshot install adopts instances without exporting their
    /// creates, so the index takes them from the adopted state: every live
    /// state counts once, a repeated adoption counts nothing, and a later
    /// terminal is a genuine transition.
    #[test]
    fn adopted_live_instances_are_tracked_once() {
        use ProcessInstanceState::*;
        let sink = sink_with(&[created(1)]);
        let state = adopted(&[
            (1, Active),
            (2, Active),
            (3, Suspended),
            (4, Terminating),
            (5, Completed),
            (6, Terminated),
        ]);
        assert_eq!(sink.reseed_from_adopted_state(&state, true).unwrap(), 3);
        assert_eq!(sink.active_count(), 4);
        assert_eq!(sink.reseed_from_adopted_state(&state, true).unwrap(), 0);
        // A create replicated again after the adoption is not counted twice.
        let again = sink.export_at(None, &[&created(2)]).unwrap();
        assert_eq!(again.inflight_delta, 0);
        let done = sink.export_at(None, &[&completed(2)]).unwrap();
        assert_eq!((done.inflight_delta, done.terminal_keys), (-1, vec![2]));
    }

    /// #4499: an instance the adopted state holds terminal is uncounted once
    /// (its terminal event is never exported here), by the adoption or by the
    /// sweep but not both. One it does not hold at all is left to the sweep.
    #[test]
    fn adopted_terminal_instances_are_uncounted_once() {
        let sink = sink_with(&[created(1), created(2), created(3)]);
        let index = sink.index_handle();
        let before = index.candidates();
        let state = adopted(&[
            (1, ProcessInstanceState::Active),
            (2, ProcessInstanceState::Completed),
        ]);
        assert_eq!(sink.reseed_from_adopted_state(&state, true).unwrap(), -1);
        assert_eq!(sink.active_count(), 2, "key 3 is left to the sweep");
        let live: BTreeSet<Key> = [1].into_iter().collect();
        assert_eq!(
            index.retire_absent(&before, &live, &live, true, &|_| true),
            0,
            "a sweep that began before the adoption skips"
        );
        sink.outcome_published();
        assert_eq!(
            index.retire_absent(&index.candidates(), &live, &live, true, &|_| true),
            1,
            "only key 3: key 2 was uncounted by the adoption"
        );
        let late = sink.export_at(None, &[&completed(2)]).unwrap();
        assert_eq!(late.inflight_delta, 0);
    }

    /// #5179: a sweep whose live set is older than an adoption neither retires
    /// a key the adoption made live again, nor forgets a retired key whose
    /// terminal shell the adoption brought. The next sweep judges normally.
    #[test]
    fn a_sweep_older_than_an_adoption_changes_nothing() {
        use ProcessInstanceState::{Active, Completed};
        let sink = sink_with(&[created(1), created(2), created(3)]);
        let index = sink.index_handle();
        let before = index.candidates();
        // The live set of the sweep: the engine holds none of the instances.
        let none = BTreeSet::new();
        let state = adopted(&[(1, Active), (2, Completed)]);
        assert_eq!(sink.reseed_from_adopted_state(&state, true).unwrap(), -1);
        sink.outcome_published();
        assert_eq!(
            index.retire_absent(&before, &none, &none, true, &|_| true),
            0
        );
        assert_eq!(index.candidates().keys(), [1, 3]);
        assert_eq!(index.retired_count(), 1);

        let live: BTreeSet<Key> = [1].into_iter().collect();
        let resident: BTreeSet<Key> = [1, 2].into_iter().collect();
        let next = index.candidates();
        assert_eq!(
            index.retire_absent(&next, &live, &resident, true, &|_| true),
            1
        );
        assert_eq!(index.candidates().keys(), [1]);
        assert_eq!(index.retired_count(), 1);
    }

    /// #4499: the sweep must not decrement an adopted key before the exporter
    /// published its increment.
    #[test]
    fn adopted_keys_are_not_candidates_until_published() {
        let sink = sink_with(&[]);
        let index = sink.index_handle();
        let state = adopted(&[(1, ProcessInstanceState::Active)]);
        assert_eq!(sink.reseed_from_adopted_state(&state, true).unwrap(), 1);
        assert!(index.candidates().keys().is_empty());
        sink.outcome_published();
        assert_eq!(index.candidates().keys(), [1]);
    }

    /// #4499: an adopted live state overrides an earlier retirement, so the
    /// key is counted again and its terminal decrements exactly once.
    #[test]
    fn adopted_live_key_leaves_the_retired_set() {
        let sink = sink_with(&[created(1)]);
        let index = sink.index_handle();
        let none = BTreeSet::new();
        assert_eq!(
            index.retire_absent(&index.candidates(), &none, &none, false, &|_| true),
            1
        );
        let state = adopted(&[(1, ProcessInstanceState::Active)]);
        assert_eq!(sink.reseed_from_adopted_state(&state, true).unwrap(), 1);
        assert_eq!(index.retired_count(), 0);
        let done = sink.export_at(None, &[&completed(1)]).unwrap();
        assert_eq!((done.inflight_delta, done.terminal_keys), (-1, vec![1]));
    }
}
