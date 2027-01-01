//! Local-directory history archive for archive-then-prune retention (#1781).
//!
//! The read model evicts terminal process instances to bound its disk use. In
//! `archive` mode an eviction batch is deleted only after this archive has
//! **durably acknowledged** it: the records are appended as a gzip member to a
//! `.ndjson.gz` segment, the segment is `fsync`ed, then a manifest line
//! describing the batch is appended and `fsync`ed. Only then does
//! [`DirArchive::append`] return `Ok`, and only then does the read model commit
//! the delete (an `Err` rolls the eviction back — see
//! `nanobpmn_read_model::ArchiveHook`).
//!
//! Layout under the archive directory (one writer per read-model shard, so no
//! cross-thread locking is needed):
//!
//! * `history-p<partition>-<YYYYMMDD>-<seq>.ndjson.gz` — concatenated gzip
//!   members, one per batch, each holding one JSON record per line
//!   (`zcat file | jq` reads them). Segments rotate on a UTC day change and
//!   when they reach the size limit.
//! * `manifest-p<partition>.ndjson` — one line per acknowledged batch:
//!   `{"file","instances","minKey","maxKey","bytes","archivedAtMs"}`.
//!
//! A crash between the segment `fsync` and the delete commit leaves a batch in
//! the archive that is still in the read model; the next eviction archives it
//! again. Duplicates are therefore possible, loss is not. Consumers dedupe on
//! `instanceKey`.
//!
//! Every record carries a `format` version. [`read_segment`] streams a segment
//! back line by line and decodes each record through the read model's
//! versioned decoder, which keeps a reader for every format ever written;
//! corrupt or unknown-format records are reported in a [`ReadReport`] and
//! skipped, never silently dropped.

use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use flate2::Compression;
use flate2::write::GzEncoder;

use crate::durable_fs::sync_dir;

/// Default segment rotation size (compressed bytes).
pub const DEFAULT_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;

/// A per-shard archive writer over a local or mounted directory.
pub struct DirArchive {
    dir: PathBuf,
    partition: u64,
    max_segment_bytes: u64,
    /// `(day, seq)` of the segment currently being appended to.
    current: Option<(String, u32)>,
    /// A failed append whose rollback also failed left an uncertain tail in
    /// the manifest: repair it before any later append may be acknowledged.
    manifest_tainted: bool,
    /// A directory entry was created but its directory fsync has not yet
    /// succeeded. Kept across failed appends so a retry (which sees the file
    /// already present) still syncs the directory before acknowledging.
    dir_sync_pending: bool,
    /// Background sealer of closed segments into their indexed sidecar
    /// (#2677). Fed on rotation, on an abandoned (uncertain) segment, and on
    /// [`DirArchive::open`] with every earlier segment left unsealed (a
    /// previous writer's open segment at shutdown or crash). It runs off the
    /// append path, so sealing never delays or fails an acknowledgement.
    /// Declared before `_lock` so it is stopped and joined (finishing only
    /// the seal in progress, abandoning the backlog — see [`Sealer`]) while
    /// the writer lock is still held: fields drop in declaration order.
    sealer: Sealer,
    /// Records this writer acknowledged per segment, for the seal check.
    acked: std::collections::BTreeMap<PathBuf, u64>,
    /// Exclusive `flock` on `.lock-p<partition>`, held for the writer's
    /// lifetime so a second process cannot interleave appends to the same
    /// segments and manifest (released when the file is dropped/closed).
    _lock: File,
    io: IoHooks,
}

/// The two file operations an append can fail in, swappable so tests can
/// inject a failed write *and* a failed rollback.
#[derive(Clone, Copy)]
struct IoHooks {
    write: fn(&mut File, &[u8]) -> io::Result<()>,
    truncate: fn(&File, u64) -> io::Result<()>,
    sync_dir: fn(&Path) -> io::Result<()>,
}

impl Default for IoHooks {
    fn default() -> Self {
        Self {
            write: write_and_sync,
            truncate: truncate_and_sync,
            sync_dir,
        }
    }
}

impl DirArchive {
    /// Opens (creating it if needed) the archive directory for `partition`'s
    /// shard. Fails if the directory cannot be created, so a misconfigured
    /// target is caught at startup, not at the first eviction.
    pub fn open(dir: &Path, partition: u64, max_segment_bytes: u64) -> io::Result<Self> {
        create_dir_all_synced(dir)?;
        let lock = acquire_writer_lock(dir, partition)?;
        let manifest = dir.join(format!("manifest-p{partition}.ndjson"));
        repair_manifest_tail(&manifest)?;
        // Discovery of segments left unsealed by an earlier run streams off
        // the startup path, on the sealer thread (#3120): `open` never reads
        // the whole manifest, and discovery holds one manifest line plus one
        // segment group at a time, independent of the archive's size.
        let sealer = Sealer::spawn(Some(SealDiscovery::new(dir, &manifest)));
        Ok(Self {
            dir: dir.to_path_buf(),
            partition,
            max_segment_bytes: max_segment_bytes.max(1),
            current: None,
            manifest_tainted: false,
            dir_sync_pending: false,
            sealer,
            acked: std::collections::BTreeMap::new(),
            _lock: lock,
            io: IoHooks::default(),
        })
    }

    /// The archive directory.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    fn segment_path(&self, day: &str, seq: u32) -> PathBuf {
        self.dir.join(format!(
            "history-p{}-{day}-{seq:04}.ndjson.gz",
            self.partition
        ))
    }

    fn manifest_path(&self) -> PathBuf {
        self.dir
            .join(format!("manifest-p{}.ndjson", self.partition))
    }

    /// Picks the segment for a batch written at `now_ms`: the current one
    /// unless the UTC day changed or it reached the size limit. On the first
    /// call after [`DirArchive::open`] it never reuses an existing segment: a
    /// crash mid-append may have left a torn gzip member at its tail, and a
    /// gzip reader stops there, hiding every member appended after it. So a
    /// restarted writer starts a fresh segment after the highest existing
    /// sequence for the day.
    ///
    /// Fails closed: if the directory scan or a segment stat errors, the
    /// append fails instead of guessing a sequence, since a wrong guess can
    /// reopen a segment with a torn tail and hide every later member.
    fn segment_for(&mut self, now_ms: u64) -> io::Result<PathBuf> {
        let day = utc_day(now_ms);
        let (mut cur_day, mut seq) = match self.current.take() {
            Some(c) => c,
            None => (day.clone(), next_seq(self.last_seq(&day)?)?),
        };
        if cur_day != day {
            // Re-derive from disk on every day change: the clock may have
            // moved back to a day that already has segments, one of which can
            // carry a torn tail. Never reopen one; start after the highest.
            seq = next_seq(self.last_seq(&day)?)?;
            cur_day = day;
        }
        loop {
            let path = self.segment_path(&cur_day, seq);
            let full = match std::fs::metadata(&path) {
                Ok(m) => m.len() >= self.max_segment_bytes,
                Err(e) if e.kind() == io::ErrorKind::NotFound => false,
                Err(e) => return Err(e),
            };
            if !full {
                self.current = Some((cur_day, seq));
                return Ok(path);
            }
            seq = next_seq(Some(seq))?;
        }
    }

    /// Highest existing segment sequence for `day`. Any scan error is
    /// returned, never read as "no segments" (that would restart at 0).
    fn last_seq(&self, day: &str) -> io::Result<Option<u32>> {
        let prefix = format!("history-p{}-{day}-", self.partition);
        let mut max = None;
        for entry in std::fs::read_dir(&self.dir)? {
            let name = entry?.file_name();
            let Some(name) = name.to_str() else { continue };
            let parsed = name
                .strip_prefix(&prefix)
                .and_then(|r| r.strip_suffix(".ndjson.gz"))
                .and_then(|r| r.parse::<u32>().ok());
            if let Some(n) = parsed {
                max = max.max(Some(n));
            }
        }
        Ok(max)
    }

    /// Durably appends one eviction batch. `lines` are the archived records
    /// (one JSON object each, carrying `instanceKey`). Returns only after the
    /// segment and the manifest line are both `fsync`ed.
    pub fn append(&mut self, lines: &[String], now_ms: u64) -> io::Result<()> {
        if lines.is_empty() {
            return Ok(());
        }
        if self.manifest_tainted {
            // Fail closed until the torn manifest tail is repaired: a later
            // line appended behind it would not parse.
            repair_manifest_tail(&self.manifest_path())?;
            self.manifest_tainted = false;
        }
        let before = self.current.clone();
        let path = self.segment_for(now_ms)?;
        if let Some((day, seq)) = before {
            let old = self.segment_path(&day, seq);
            if old != path {
                let expected = self.acked.remove(&old);
                self.sealer.queue(old, expected);
            }
        }
        if !path.exists() {
            self.dir_sync_pending = true;
        }
        let mut gz = GzEncoder::new(Vec::new(), Compression::default());
        let (mut min_key, mut max_key) = (u64::MAX, 0u64);
        for line in lines {
            gz.write_all(line.as_bytes())?;
            gz.write_all(b"\n")?;
            if let Some(k) = instance_key_of(line) {
                min_key = min_key.min(k);
                max_key = max_key.max(k);
            }
        }
        let member = gz.finish()?;
        let mut file = OpenOptions::new().create(true).append(true).open(&path)?;
        let mut uncertain = false;
        let res = append_or_rollback(&mut file, &member, self.io, &mut uncertain);
        if uncertain {
            // The torn member could not be truncated away: never append behind
            // it (a gzip reader stops there). The next batch starts a fresh
            // segment after the highest existing sequence. The abandoned
            // segment is closed: queue it (its torn tail fails the seal's
            // read-back unless the rollback in fact left it clean).
            if let Some((day, seq)) = self.current.take() {
                let old = self.segment_path(&day, seq);
                let expected = self.acked.remove(&old);
                self.sealer.queue(old, expected.or(Some(0)));
            }
        }
        res?;
        self.sync_dir_if_pending()?;
        let file_name = path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        let entry = serde_json::json!({
            "file": file_name,
            "instances": lines.len(),
            "minKey": if min_key == u64::MAX { 0 } else { min_key },
            "maxKey": max_key,
            "bytes": member.len(),
            "archivedAtMs": now_ms,
        });
        let manifest = self.manifest_path();
        if !manifest.exists() {
            self.dir_sync_pending = true;
        }
        let mut mf = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&manifest)?;
        let mut uncertain = false;
        let res = append_or_rollback(
            &mut mf,
            format!("{entry}\n").as_bytes(),
            self.io,
            &mut uncertain,
        );
        if uncertain {
            self.manifest_tainted = true;
        }
        res?;
        // The manifest entry is durable now: count it before the fallible
        // directory sync, so a retry after a failed sync (which appends the
        // batch again, with a second manifest entry) is counted twice too.
        let n = self.acked.entry(path).or_insert(0);
        *n = n.saturating_add(u64::try_from(lines.len()).unwrap_or(u64::MAX));
        self.sync_dir_if_pending()?;
        Ok(())
    }

    /// Blocks until every segment queued for sealing so far has been sealed
    /// (or its seal failed). For tests; appends never wait for it, and
    /// shutdown does not either (dropping the writer abandons the backlog,
    /// resealed on the next open).
    pub fn flush_seals(&self) {
        self.sealer.flush();
    }

    /// Fsyncs the archive directory if any created entry is not yet durable.
    /// The flag clears only on success, so a failed sync is retried by the
    /// next append before it can be acknowledged.
    fn sync_dir_if_pending(&mut self) -> io::Result<()> {
        if self.dir_sync_pending {
            (self.io.sync_dir)(&self.dir)?;
            self.dir_sync_pending = false;
        }
        Ok(())
    }
}

/// Upper bound on the memory held by pending seal requests. A request costs
/// its segment path plus a fixed overhead (`seal_request_cost`). When
/// sealing falls behind rotations and the backlog reaches this cap,
/// [`Sealer::queue`] drops the new request instead of blocking: sealing is
/// best-effort (the gzip segment stays authoritative and readable) and an
/// unsealed segment is sealed on the next open, so the append/acknowledgement
/// path never waits on the sealer and the backlog can never grow without bound.
const SEAL_BACKLOG_MAX_BYTES: usize = 1 << 20;

/// The memory one pending request for `seg` is accounted at.
fn seal_request_cost(seg: &Path) -> usize {
    seg.as_os_str()
        .len()
        .saturating_add(std::mem::size_of::<(PathBuf, Option<u64>)>())
}

/// The sealer's shared queue. Requests are coalesced per segment: a later
/// request for a segment already pending supersedes it in place (its newer
/// `expected` count wins), so repeated rotations of one segment hold one slot.
#[derive(Default)]
struct SealQueue {
    pending: std::collections::VecDeque<(PathBuf, Option<u64>)>,
    /// Sum of `seal_request_cost` over `pending`.
    bytes: usize,
    /// A seal is running on the sealer thread.
    busy: bool,
    /// The owner is dropping: abandon the backlog.
    stop: bool,
    /// The sealer thread is gone: nothing will drain the queue.
    dead: bool,
    /// Startup discovery (`SealDiscovery`) still has segments to offer.
    discovering: bool,
}

struct SealShared {
    queue: std::sync::Mutex<SealQueue>,
    changed: std::sync::Condvar,
}

impl SealShared {
    fn lock(&self) -> std::sync::MutexGuard<'_, SealQueue> {
        self.queue.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn wait<'a>(
        &self,
        g: std::sync::MutexGuard<'a, SealQueue>,
    ) -> std::sync::MutexGuard<'a, SealQueue> {
        self.changed.wait(g).unwrap_or_else(|e| e.into_inner())
    }
}

/// Marks the queue dead when the sealer thread exits for any reason
/// (including a panicking seal), so a writer blocked on backpressure or a
/// flush wakes instead of waiting forever.
struct SealerExit(std::sync::Arc<SealShared>);

impl Drop for SealerExit {
    fn drop(&mut self) {
        let mut q = self.0.lock();
        q.dead = true;
        q.busy = false;
        q.discovering = false;
        q.pending.clear();
        q.bytes = 0;
        drop(q);
        self.0.changed.notify_all();
    }
}

/// A thread sealing closed segments one at a time, off the append path.
/// Best effort: a failed seal leaves the gzip segment, which stays
/// authoritative and readable. The backlog is bounded (coalesced per segment,
/// capped at `cap` bytes; excess requests are dropped, never blocking the
/// writer, and resealed on the next open). Dropping it
/// finishes the seal in progress, abandons the rest of the queue and joins:
/// an abandoned segment stays unsealed and `SealDiscovery` offers it again
/// on the next open, so shutdown (with the writer lock held) never waits on a
/// backlog.
struct Sealer {
    shared: std::sync::Arc<SealShared>,
    cap: usize,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl Sealer {
    fn spawn(discovery: Option<SealDiscovery>) -> Self {
        Self::spawn_with_discovery(
            |seg, expected| {
                if let Err(e) = crate::history_seal::seal_segment(seg, expected) {
                    tracing::warn!(segment = %seg.display(), error = %e, "history segment not sealed");
                }
            },
            SEAL_BACKLOG_MAX_BYTES,
            discovery,
        )
    }

    #[cfg(test)]
    fn spawn_with<F>(seal: F, cap: usize) -> Self
    where
        F: Fn(&Path, Option<u64>) + Send + 'static,
    {
        Self::spawn_with_discovery(seal, cap, None)
    }

    /// Spawns the sealer thread. Explicit requests (`queue`) take priority;
    /// whenever the queue is empty the thread pulls the next segment from
    /// `discovery`, so discovered work never occupies the capped queue and
    /// discovery never runs on the caller's thread.
    fn spawn_with_discovery<F>(seal: F, cap: usize, discovery: Option<SealDiscovery>) -> Self
    where
        F: Fn(&Path, Option<u64>) + Send + 'static,
    {
        let shared = std::sync::Arc::new(SealShared {
            queue: std::sync::Mutex::new(SealQueue {
                discovering: discovery.is_some(),
                ..SealQueue::default()
            }),
            changed: std::sync::Condvar::new(),
        });
        let mut discovery = discovery;
        let worker = std::sync::Arc::clone(&shared);
        let handle = std::thread::Builder::new()
            .name("history-sealer".into())
            .spawn(move || {
                let exit = SealerExit(worker);
                let shared = &exit.0;
                loop {
                    let mut q = shared.lock();
                    while !q.stop && q.pending.is_empty() && !q.discovering {
                        q = shared.wait(q);
                    }
                    if q.stop {
                        return;
                    }
                    let Some((seg, expected)) = q.pending.pop_front() else {
                        // Queue empty, discovery pending: take its next
                        // segment outside the lock (it reads the manifest).
                        q.busy = true;
                        drop(q);
                        // A bounded step: `Yield` returns here so the loop
                        // rechecks `stop` and queued rotations mid-scan.
                        let stopping = || shared.lock().stop;
                        let step = discovery
                            .as_mut()
                            .map_or(DiscoveryStep::Done, |d| d.step_until(&stopping));
                        match step {
                            DiscoveryStep::Seal(seg, expected) => {
                                // Shutdown may have begun during the step:
                                // never start a new seal after `stop`.
                                if !stopping() {
                                    seal(&seg, expected);
                                }
                            }
                            DiscoveryStep::Yield => {}
                            DiscoveryStep::Done => {
                                discovery = None;
                                shared.lock().discovering = false;
                            }
                        }
                        shared.lock().busy = false;
                        shared.changed.notify_all();
                        continue;
                    };
                    q.bytes = q.bytes.saturating_sub(seal_request_cost(&seg));
                    q.busy = true;
                    drop(q);
                    shared.changed.notify_all();
                    seal(&seg, expected);
                    shared.lock().busy = false;
                    shared.changed.notify_all();
                }
            });
        match handle {
            Ok(h) => Self {
                shared,
                cap,
                handle: Some(h),
            },
            Err(e) => {
                // No thread, no sealing: the gzip segments serve every read.
                tracing::warn!(error = %e, "history sealer not started");
                shared.lock().dead = true;
                Self {
                    shared,
                    cap,
                    handle: None,
                }
            }
        }
    }

    /// Queues `seg` for sealing. Coalesces with a pending request for the
    /// same segment. Never blocks: when the backlog is at its byte cap the
    /// request is dropped and the segment stays unsealed until the next open
    /// (a request larger than the cap is admitted into an empty queue, so one
    /// long path cannot starve sealing). Returns whether it was queued.
    fn queue(&self, seg: PathBuf, expected: Option<u64>) -> bool {
        let mut q = self.shared.lock();
        if let Some(slot) = q.pending.iter_mut().find(|(p, _)| *p == seg) {
            slot.1 = expected;
            return true;
        }
        let cost = seal_request_cost(&seg);
        if q.dead || q.stop || (!q.pending.is_empty() && q.bytes.saturating_add(cost) > self.cap) {
            return false;
        }
        q.bytes = q.bytes.saturating_add(cost);
        q.pending.push_back((seg, expected));
        drop(q);
        self.shared.changed.notify_all();
        true
    }

    /// Blocks until the backlog is drained and no seal is running.
    fn flush(&self) {
        let mut q = self.shared.lock();
        while !q.dead && !q.stop && (q.busy || q.discovering || !q.pending.is_empty()) {
            q = self.shared.wait(q);
        }
    }

    /// Signals shutdown and waits at most `timeout` for the thread to exit.
    /// Joins it when it exits in time; otherwise detaches it (a seal wedged
    /// forever) so the caller never hangs. Returns whether it exited.
    #[cfg(test)]
    fn shutdown_within(&mut self, timeout: std::time::Duration) -> bool {
        self.shared.lock().stop = true;
        self.shared.changed.notify_all();
        let Some(h) = self.handle.take() else {
            return true;
        };
        let deadline = std::time::Instant::now() + timeout;
        while !h.is_finished() {
            if std::time::Instant::now() >= deadline {
                return false;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        let _ = h.join();
        true
    }

    #[cfg(test)]
    fn backlog(&self) -> (usize, usize) {
        let q = self.shared.lock();
        (q.pending.len(), q.bytes)
    }
}

impl Drop for Sealer {
    fn drop(&mut self) {
        self.shared.lock().stop = true;
        self.shared.changed.notify_all();
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

/// Streams the segments `manifest` lists that still exist, each with its
/// acknowledged record count (summed over its manifest lines; `None` if any
/// line lacks a count), for the sealer to seal after an open (#3120).
///
/// Bounded and incremental: it holds one manifest line and one segment group,
/// never the whole manifest, so a long-lived archive costs no startup time
/// (it runs on the sealer thread) and no memory beyond the seal queue's
/// bound. Grouping relies on the writer's layout: every manifest line for a
/// segment is contiguous (a segment is only appended to while it is current,
/// and a closed segment is never reopened, see `segment_for`). Should a
/// segment's lines ever not be contiguous, each run is offered with its
/// partial count; the seal then refuses the count mismatch, which is safe
/// (the gzip segment stays authoritative).
///
/// Two passes: the first offers segments with no sidecar file, the second
/// those whose sidecar predates discovery (re-verified, normally
/// `AlreadySealed`), so segments that actually need sealing are not starved
/// behind already-sealed ones, and a sidecar the first pass just built is not
/// re-validated by the second. Which sidecars pass 0 built is explicit
/// provenance, not a timestamp: pass 0 records (sparsely, capped) the
/// ordinals of the groups it offered, and pass 1 skips exactly those (the manifest
/// prefix is fixed, so both passes see the same groups in the same order).
/// Every sidecar that already existed is re-validated, whatever its mtime
/// (a clock rollback or a sidecar written just before startup). Each
/// [`SealDiscovery::step`] examines at most `DISCOVERY_STEP_GROUPS` segment
/// groups before yielding, so a long run of skipped segments never holds the
/// sealer away from `stop` or queued rotations. Only
/// cheap existence checks here; `seal_segment` does the validation. Best
/// effort: an unreadable manifest offers nothing (the gzip segments stay
/// readable).
struct SealDiscovery {
    dir: PathBuf,
    manifest: PathBuf,
    /// 0: unsealed segments; 1: segments with a sidecar; 2: done.
    pass: u8,
    reader: Option<std::io::BufReader<std::io::Take<File>>>,
    /// The manifest's length when discovery was created (in `open`, before
    /// any append). Every pass reads only this prefix: lines appended later
    /// belong to this run's open segment, which discovery must never seal
    /// while it is still being appended to.
    limit: u64,
    /// The segment group being accumulated.
    group: Option<(PathBuf, Option<u64>)>,
    /// The current pass has read the manifest to its end.
    eof: bool,
    /// The partial line being read (a step can stop mid-line).
    buf: Vec<u8>,
    /// The partial line exceeded `MANIFEST_LINE_MAX` and is being skipped.
    too_long: bool,
    /// Ordinal of the next segment group in the current pass.
    group_idx: usize,
    /// Ordinals (ascending) of the segment groups pass 0 offered (they had
    /// no sidecar). Pass 1 skips these, since that seal already validated or
    /// built the sidecar; every other sidecar is re-validated. Sparse and
    /// capped at `DISCOVERY_OFFERED_MAX` entries, so its memory is bounded
    /// whatever the manifest's group count: past the cap, ordinals are not
    /// recorded and pass 1 merely re-validates those sidecars (fail safe).
    offered: Vec<u64>,
}

/// Most pass-0 offered ordinals [`SealDiscovery`] records (8 bytes each,
/// 256 KiB total), keeping discovery inside [`DISCOVERY_MEMORY_BUDGET`].
const DISCOVERY_OFFERED_MAX: usize = 32 << 10;

/// Single accounted memory budget for startup seal discovery (#3526).
const DISCOVERY_MEMORY_BUDGET: usize = 1 << 20;

/// Worst-case bytes [`SealDiscovery`] holds at once, summed from its
/// constants: the partial-line buffer (`buf`, at most `MANIFEST_LINE_MAX`,
/// parsed in place as `&str` with invalid UTF-8 rejected, so there is no
/// decoded or lossily expanded copy); the typed entry parsed from the line,
/// whose only owned field (`file`) is a substring of it; the path joined from
/// that `file` and the retained current-group path, each bounded by the line
/// plus the archive directory (`DISCOVERY_DIR_ALLOWANCE`); the manifest
/// `BufReader`'s internal buffer; and the offered-ordinal list.
const DISCOVERY_WORST_CASE_BYTES: usize = MANIFEST_LINE_MAX // buf
    + MANIFEST_LINE_MAX // parsed `file` (bounded by the line)
    + 2 * (MANIFEST_LINE_MAX + DISCOVERY_DIR_ALLOWANCE) // joined + group path
    + DISCOVERY_READER_BUF
    + DISCOVERY_OFFERED_MAX * std::mem::size_of::<u64>();

/// Allowance for the archive directory prefix of a joined segment path
/// (Linux `PATH_MAX`).
const DISCOVERY_DIR_ALLOWANCE: usize = 4 << 10;

/// Capacity of the manifest reader's buffer (`BufReader`'s default).
const DISCOVERY_READER_BUF: usize = 8 << 10;

const _: () = assert!(
    DISCOVERY_WORST_CASE_BYTES <= DISCOVERY_MEMORY_BUDGET,
    "startup seal discovery exceeds its memory budget"
);

/// Segment groups one [`SealDiscovery::step`] may examine before yielding.
const DISCOVERY_STEP_GROUPS: usize = 64;

/// Manifest bytes one [`SealDiscovery::step`] may read before yielding, so a
/// long single-segment run, a junk-only manifest or an oversized line is
/// also scanned in bounded, resumable steps.
const DISCOVERY_STEP_BYTES: usize = 256 << 10;

/// What [`SealDiscovery::next_group`] produced within its byte budget.
enum GroupRead {
    Group(PathBuf, Option<u64>),
    /// The byte budget ran out; call again to resume.
    Pending,
    /// The pass is finished.
    Eof,
}

/// What [`read_line_step`] produced within its byte budget.
#[derive(Debug, PartialEq, Eq)]
enum LineRead {
    /// A whole line was consumed (it sits in the buffer, or was skipped as too long).
    Line,
    /// The byte budget ran out mid-line; the partial line is kept.
    Pending,
    /// End of file (any partial final line is reported as `Line` first).
    Eof,
}

/// One bounded unit of discovery work.
#[derive(Debug, PartialEq, Eq)]
enum DiscoveryStep {
    /// Seal this segment (with its expected record count).
    Seal(PathBuf, Option<u64>),
    /// The step's budget ran out with nothing to offer yet; call again.
    Yield,
    /// Discovery is finished.
    Done,
}

impl SealDiscovery {
    fn new(dir: &Path, manifest: &Path) -> Self {
        Self {
            dir: dir.to_path_buf(),
            manifest: manifest.to_path_buf(),
            limit: std::fs::metadata(manifest).map_or(0, |m| m.len()),
            pass: 0,
            reader: None,
            group: None,
            eof: false,
            buf: Vec::new(),
            too_long: false,
            group_idx: 0,
            offered: Vec::new(),
        }
    }

    /// One bounded step: examines at most `DISCOVERY_STEP_GROUPS` groups.
    #[cfg(test)]
    fn step(&mut self) -> DiscoveryStep {
        self.step_until(&|| false)
    }

    /// [`Self::step`], but finishes (`Done`) without offering anything once
    /// `stopping()` reports shutdown has begun, so no new seal starts after
    /// the sealer is told to stop.
    fn step_until(&mut self, stopping: &dyn Fn() -> bool) -> DiscoveryStep {
        let mut budget = DISCOVERY_STEP_GROUPS;
        let mut bytes = DISCOVERY_STEP_BYTES;
        while self.pass < 2 {
            loop {
                if stopping() {
                    self.pass = 2;
                    return DiscoveryStep::Done;
                }
                match self.next_group(&mut bytes) {
                    GroupRead::Group(seg, n) => {
                        let idx = self.group_idx;
                        self.group_idx = idx.saturating_add(1);
                        if self.wanted(&seg, idx) && !stopping() {
                            if self.pass == 0 {
                                self.mark_offered(idx);
                            }
                            return DiscoveryStep::Seal(seg, n);
                        }
                        budget = budget.saturating_sub(1);
                        if budget == 0 {
                            return DiscoveryStep::Yield;
                        }
                    }
                    GroupRead::Pending => return DiscoveryStep::Yield,
                    GroupRead::Eof => break,
                }
            }
            self.pass = self.pass.saturating_add(1);
            self.group_idx = 0;
            self.reader = None;
            self.eof = false;
        }
        DiscoveryStep::Done
    }

    /// The next segment to seal, stepping over yields; `None` when done.
    #[cfg(test)]
    fn next_segment(&mut self) -> Option<(PathBuf, Option<u64>)> {
        loop {
            match self.step() {
                DiscoveryStep::Seal(seg, n) => return Some((seg, n)),
                DiscoveryStep::Yield => {}
                DiscoveryStep::Done => return None,
            }
        }
    }

    fn wanted(&self, seg: &Path, idx: usize) -> bool {
        if !seg.exists() {
            return false;
        }
        let has_sidecar = crate::history_seal::sidecar_path(seg).exists();
        match self.pass {
            0 => !has_sidecar,
            // Skip only a segment pass 0 offered (its seal validated or built
            // the sidecar); every pre-existing sidecar is re-validated.
            1 => has_sidecar && !self.was_offered(idx),
            _ => false,
        }
    }

    /// Pass 0 visits groups in ascending order, so pushing keeps `offered`
    /// sorted. Past the cap the ordinal is dropped (pass 1 re-validates).
    fn mark_offered(&mut self, idx: usize) {
        if self.offered.len() < DISCOVERY_OFFERED_MAX {
            self.offered.push(idx as u64);
        }
    }

    fn was_offered(&self, idx: usize) -> bool {
        self.offered.binary_search(&(idx as u64)).is_ok()
    }

    /// The next contiguous run of manifest lines for one segment, in the
    /// current pass, reading at most `bytes` more manifest bytes.
    fn next_group(&mut self, bytes: &mut usize) -> GroupRead {
        if self.eof {
            return self.take_group();
        }
        if self.reader.is_none() {
            match File::open(&self.manifest) {
                Ok(f) => {
                    use std::io::Read as _;
                    self.reader = Some(std::io::BufReader::with_capacity(
                        DISCOVERY_READER_BUF,
                        f.take(self.limit),
                    ));
                    self.buf.clear();
                    self.too_long = false;
                }
                Err(_) => {
                    self.eof = true;
                    return self.take_group();
                }
            }
        }
        loop {
            let read = match self.reader.as_mut() {
                Some(r) => read_line_step(r, &mut self.buf, &mut self.too_long, bytes),
                None => Ok(LineRead::Eof),
            };
            match read {
                Ok(LineRead::Line) => {}
                Ok(LineRead::Pending) => return GroupRead::Pending,
                Ok(LineRead::Eof) | Err(_) => {
                    self.reader = None;
                    self.eof = true;
                    return self.take_group();
                }
            }
            // Parse in place: no decoded copy, and invalid UTF-8 is skipped
            // rather than lossily expanded (up to 3x) past the budget.
            let entry = std::str::from_utf8(&self.buf)
                .ok()
                .and_then(|line| manifest_entry(&self.dir, line));
            self.buf.clear();
            let Some((seg, count)) = entry else {
                continue;
            };
            match self.group.as_mut() {
                Some((cur, total)) if *cur == seg => {
                    *total = match (*total, count) {
                        (Some(a), Some(b)) => Some(a.saturating_add(b)),
                        _ => None,
                    };
                }
                _ => {
                    if let Some((seg, n)) = self.group.replace((seg, count)) {
                        return GroupRead::Group(seg, n);
                    }
                }
            }
        }
    }

    fn take_group(&mut self) -> GroupRead {
        match self.group.take() {
            Some((seg, n)) => GroupRead::Group(seg, n),
            None => GroupRead::Eof,
        }
    }
}

/// Longest manifest line discovery reads (a real entry is a few hundred
/// bytes). A longer line is skipped without being buffered, so one corrupt
/// line cannot grow discovery's memory.
const MANIFEST_LINE_MAX: usize = 64 << 10;

/// Resumably reads one line into `buf`, consuming at most `budget` bytes
/// (decremented). `buf` and `too_long` carry a partial line across calls; a
/// line over `MANIFEST_LINE_MAX` is consumed but left empty. A final line
/// without a newline is returned as `Line` before `Eof`.
fn read_line_step(
    r: &mut impl std::io::BufRead,
    buf: &mut Vec<u8>,
    too_long: &mut bool,
    budget: &mut usize,
) -> io::Result<LineRead> {
    let mut started = !buf.is_empty() || *too_long;
    loop {
        if *budget == 0 {
            return Ok(LineRead::Pending);
        }
        let chunk = r.fill_buf()?;
        if chunk.is_empty() {
            if started {
                *too_long = false;
                return Ok(LineRead::Line);
            }
            return Ok(LineRead::Eof);
        }
        started = true;
        let avail = chunk.len().min(*budget);
        let (take, done) = match chunk
            .get(..avail)
            .and_then(|c| c.iter().position(|b| *b == b'\n'))
        {
            Some(i) => (i.saturating_add(1), true),
            None => (avail, false),
        };
        if !*too_long {
            if buf.len().saturating_add(take) > MANIFEST_LINE_MAX {
                *too_long = true;
                *buf = Vec::new();
            } else {
                buf.extend_from_slice(chunk.get(..take).unwrap_or_default());
            }
        }
        r.consume(take);
        *budget = budget.saturating_sub(take);
        if done {
            if *too_long {
                buf.clear();
            }
            *too_long = false;
            return Ok(LineRead::Line);
        }
    }
}

/// The only manifest fields discovery reads. Parsed straight into this typed
/// shape (other fields are skipped without being materialised), so a line
/// costs at most its own bytes plus the `file` string, never a full
/// `serde_json::Value` tree (#3526).
///
/// Deserialized by a hand-written map visitor, not the derive: the derive also
/// binds a JSON array positionally (`["a.gz",5]`) and rejects duplicate keys,
/// while the earlier `Value::get` reading accepted objects only and kept the
/// last value of a repeated key. This visitor matches that reading exactly.
struct ManifestEntryFields {
    file: String,
    instances: Option<LenientCount>,
}

impl<'de> serde::Deserialize<'de> for ManifestEntryFields {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> serde::de::Visitor<'de> for V {
            type Value = ManifestEntryFields;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a manifest entry object")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut a: A,
            ) -> Result<ManifestEntryFields, A::Error> {
                // Last occurrence of a key wins, as in `serde_json::Map`.
                // A non-string `file` is remembered as such so a later valid
                // one still wins and a later invalid one still rejects.
                let mut file: Option<LenientStr> = None;
                let mut instances = None;
                while let Some(key) = a.next_key::<std::borrow::Cow<'de, str>>()? {
                    match key.as_ref() {
                        "file" => file = Some(a.next_value::<LenientStr>()?),
                        "instances" => instances = Some(a.next_value::<LenientCount>()?),
                        _ => {
                            a.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                match file {
                    Some(LenientStr::Str(file)) => Ok(ManifestEntryFields { file, instances }),
                    _ => Err(serde::de::Error::custom("missing or non-string `file`")),
                }
            }
        }
        d.deserialize_map(V)
    }
}

/// `file` as discovery reads it: a string, or anything else (drained as it
/// streams), so a later duplicate key can still override it.
enum LenientStr {
    Str(String),
    Other,
}

impl<'de> serde::Deserialize<'de> for LenientStr {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> serde::de::Visitor<'de> for V {
            type Value = LenientStr;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("any JSON value")
            }
            fn visit_str<E>(self, s: &str) -> Result<LenientStr, E> {
                Ok(LenientStr::Str(s.to_owned()))
            }
            fn visit_string<E>(self, s: String) -> Result<LenientStr, E> {
                Ok(LenientStr::Str(s))
            }
            fn visit_u64<E>(self, _: u64) -> Result<LenientStr, E> {
                Ok(LenientStr::Other)
            }
            fn visit_i64<E>(self, _: i64) -> Result<LenientStr, E> {
                Ok(LenientStr::Other)
            }
            fn visit_f64<E>(self, _: f64) -> Result<LenientStr, E> {
                Ok(LenientStr::Other)
            }
            fn visit_bool<E>(self, _: bool) -> Result<LenientStr, E> {
                Ok(LenientStr::Other)
            }
            fn visit_unit<E>(self) -> Result<LenientStr, E> {
                Ok(LenientStr::Other)
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut a: A,
            ) -> Result<LenientStr, A::Error> {
                while a.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(LenientStr::Other)
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut a: A,
            ) -> Result<LenientStr, A::Error> {
                while a
                    .next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?
                    .is_some()
                {}
                Ok(LenientStr::Other)
            }
        }
        d.deserialize_any(V)
    }
}

/// `instances` as discovery reads it: a `u64`, or anything else (ignored,
/// so the count is unknown), matching the earlier `Value::as_u64` reading.
///
/// Deserialized by a streaming visitor, never `#[serde(untagged)]`: the
/// untagged derive buffers the whole value (a large array or object) before
/// trying a variant, which would break the discovery memory budget (#3526).
/// Non-`u64` shapes are drained with [`serde::de::IgnoredAny`] as they stream.
enum LenientCount {
    Count(u64),
    Other,
}

impl<'de> serde::Deserialize<'de> for LenientCount {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> serde::de::Visitor<'de> for V {
            type Value = LenientCount;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("any JSON value")
            }
            fn visit_u64<E>(self, n: u64) -> Result<LenientCount, E> {
                Ok(LenientCount::Count(n))
            }
            fn visit_i64<E>(self, _: i64) -> Result<LenientCount, E> {
                Ok(LenientCount::Other)
            }
            fn visit_f64<E>(self, _: f64) -> Result<LenientCount, E> {
                Ok(LenientCount::Other)
            }
            fn visit_bool<E>(self, _: bool) -> Result<LenientCount, E> {
                Ok(LenientCount::Other)
            }
            fn visit_str<E>(self, _: &str) -> Result<LenientCount, E> {
                Ok(LenientCount::Other)
            }
            fn visit_unit<E>(self) -> Result<LenientCount, E> {
                Ok(LenientCount::Other)
            }
            fn visit_none<E>(self) -> Result<LenientCount, E> {
                Ok(LenientCount::Other)
            }
            fn visit_some<D2: serde::Deserializer<'de>>(
                self,
                d: D2,
            ) -> Result<LenientCount, D2::Error> {
                d.deserialize_any(V)
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut a: A,
            ) -> Result<LenientCount, A::Error> {
                while a.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(LenientCount::Other)
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut a: A,
            ) -> Result<LenientCount, A::Error> {
                while a
                    .next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?
                    .is_some()
                {}
                Ok(LenientCount::Other)
            }
        }
        d.deserialize_any(V)
    }
}

/// One manifest line's segment path and record count, or `None` for a line
/// that does not parse or names no plain file in `dir`.
fn manifest_entry(dir: &Path, line: &str) -> Option<(PathBuf, Option<u64>)> {
    let e = serde_json::from_str::<ManifestEntryFields>(line.trim_end()).ok()?;
    if e.file.contains(['/', '\\']) || e.file.is_empty() {
        return None;
    }
    let n = match e.instances {
        Some(LenientCount::Count(n)) => Some(n),
        Some(LenientCount::Other) | None => None,
    };
    Some((dir.join(e.file), n))
}

/// Request header naming the shard on `POST /archive` (same as `/ingest`).
pub const PARTITION_HEADER: &str = "x-nano-partition";

/// Request header on `POST /archive`: the node's archive time for the batch
/// (unix ms, #2678). The node is the source of truth for it: its read paths
/// compare it with node-local times (the deletion-coverage start), so
/// nano-exporter stores it rather than stamping its own clock.
pub const ARCHIVED_AT_HEADER: &str = "x-nano-archived-at-ms";

/// Request header on `POST /archive` (#2678): the batch's archive
/// [`ArchiveGeneration`] (`<epoch>.<seq>`). nano-exporter orders a
/// partition's batches by it, never by a clock: it rejects (409) a batch whose
/// generation is not newer than the newest it holds, unless the request is an
/// exact retry of that newest batch (same generation and content). The 409
/// answer carries the exporter's watermark in this same header, so the node
/// moves its epoch past it before its next attempt.
pub const ARCHIVE_GENERATION_HEADER: &str = "x-nano-archive-generation";

/// Response header on `POST /archive/epoch` (#3621): the entry count of the
/// partition's manifest, measured under the same partition lock that
/// reserved the epoch, after the reservation fenced every earlier writer.
/// No append of an older epoch (nor one without a generation) can land after
/// it, so the count is a sound deletion-coverage boundary (#3046). An
/// exporter that does not send it leaves the node's coverage pending.
pub const ARCHIVE_MANIFEST_ENTRIES_HEADER: &str = "x-nano-archive-manifest-entries";

/// Proof of the current reservation (#3621). On `POST /archive/epoch` the
/// node sends it (any value) to declare it will prove the reservation; the
/// exporter then admits, in that epoch, only appends carrying this header
/// with the reserved epoch. A delayed request from a node that issues
/// epochs locally (an older node) never carries it, so it cannot land past
/// the reservation's boundary even when its local epoch equals the reserved
/// one.
pub const ARCHIVE_RESERVED_EPOCH_HEADER: &str = "x-nano-archive-reserved-epoch";

/// A durable, strictly increasing per-partition archive generation (#2678).
/// Ordered lexicographically by `(epoch, seq)`. The node takes a fresh one
/// before **every** archive request ([`GenerationSource::issue`]) and never
/// reuses one: `epoch` is bumped and `fsync`ed before a process sends
/// anything, and `seq` counts the requests within that epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ArchiveGeneration {
    pub epoch: u64,
    pub seq: u64,
}

impl std::fmt::Display for ArchiveGeneration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{}", self.epoch, self.seq)
    }
}

impl std::str::FromStr for ArchiveGeneration {
    type Err = ();

    /// Parses `<epoch>.<seq>` (two decimal `u64`s, nothing else).
    fn from_str(s: &str) -> Result<Self, ()> {
        let (e, q) = s.split_once('.').ok_or(())?;
        let digits = |t: &str| !t.is_empty() && t.bytes().all(|b| b.is_ascii_digit());
        if !digits(e) || !digits(q) {
            return Err(());
        }
        Ok(Self {
            epoch: e.parse().map_err(|_| ())?,
            seq: q.parse().map_err(|_| ())?,
        })
    }
}

/// Issues a partition's [`ArchiveGeneration`]s, backed by a durable epoch
/// file (#2678). Opening it durably advances the stored epoch, so a restarted
/// node never reissues a generation of an earlier run; [`Self::advance_past`]
/// durably moves the epoch past a generation the exporter reports (an older
/// owner of the partition, or a lost epoch file), so the next attempt is newer
/// than anything the exporter holds. Every epoch change is persisted (temp
/// file, `fsync`, rename, directory `fsync`) **before** a generation of it is
/// issued; a failed persist fails the attempt (nothing is sent).
#[derive(Debug)]
pub struct GenerationSource {
    path: PathBuf,
    epoch: u64,
    /// The last `seq` issued in `epoch` (0: none yet).
    seq: u64,
}

impl GenerationSource {
    /// Opens (or creates) the epoch file at `path` and durably bumps it.
    pub fn open(path: &Path) -> io::Result<Self> {
        let stored = match std::fs::read_to_string(path) {
            Ok(t) => t.trim().parse::<u64>().map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("{}: malformed archive epoch", path.display()),
                )
            })?,
            Err(e) if e.kind() == io::ErrorKind::NotFound => 0,
            Err(e) => return Err(e),
        };
        let mut src = Self {
            path: path.to_path_buf(),
            epoch: stored,
            seq: 0,
        };
        src.set_epoch(next_epoch(stored)?)?;
        Ok(src)
    }

    /// The next generation; never one issued before.
    pub fn issue(&mut self) -> io::Result<ArchiveGeneration> {
        match self.seq.checked_add(1) {
            Some(seq) => self.seq = seq,
            None => {
                self.set_epoch(next_epoch(self.epoch)?)?;
                self.seq = 1;
            }
        }
        Ok(ArchiveGeneration {
            epoch: self.epoch,
            seq: self.seq,
        })
    }

    /// The newest generation issued (`seq` 0 when none in this epoch yet):
    /// the floor an exporter-reserved epoch must be newer than (#3507).
    pub fn current(&self) -> ArchiveGeneration {
        ArchiveGeneration {
            epoch: self.epoch,
            seq: self.seq,
        }
    }

    /// Durably switches to an epoch the exporter reserved for this writer
    /// (#3507). It must be newer than the current one (the reservation was
    /// asked with [`Self::current`] as its floor); anything else fails closed.
    pub fn adopt(&mut self, reserved: u64) -> io::Result<()> {
        if reserved <= self.epoch {
            return Err(io::Error::other(format!(
                "nano-exporter reserved archive epoch {reserved}, not newer than {}",
                self.epoch
            )));
        }
        self.set_epoch(reserved)
    }

    /// Durably moves the epoch past `seen` (when it is not already), so every
    /// later [`Self::issue`] is newer than `seen`.
    pub fn advance_past(&mut self, seen: ArchiveGeneration) -> io::Result<()> {
        if seen.epoch >= self.epoch {
            self.set_epoch(next_epoch(seen.epoch)?)?;
        }
        Ok(())
    }

    fn set_epoch(&mut self, epoch: u64) -> io::Result<()> {
        persist_epoch(&self.path, epoch)?;
        self.epoch = epoch;
        self.seq = 0;
        Ok(())
    }
}

fn next_epoch(epoch: u64) -> io::Result<u64> {
    epoch
        .checked_add(1)
        .ok_or_else(|| io::Error::other("archive epoch exhausted"))
}

/// Writes `epoch` to `path` durably (temp file, `fsync`, rename, directory
/// `fsync` on unix).
fn persist_epoch(path: &Path, epoch: u64) -> io::Result<()> {
    use std::io::Write;
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(".tmp");
    let tmp = PathBuf::from(tmp);
    {
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(epoch.to_string().as_bytes())?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, path)?;
    crate::snapstream::sync_rename_dir(path)
}

/// An archive target that ships each eviction batch to `nano-exporter`'s
/// `POST /archive` endpoint (#2271) and is acknowledged only by a 2xx, which
/// the exporter returns once its downstream target has accepted the batch. Any
/// other outcome is an `Err`, so the read model rolls the eviction back and
/// retries it on a later pass: nothing is deleted that nano-exporter has not
/// acknowledged. Wrap it in a [`BoundedArchive`] (see [`BoundedArchive::exporter`]).
///
/// The body is the batch as NDJSON (one versioned archive record per line,
/// exactly the lines a [`DirArchive`] segment holds), so both targets carry
/// the same record format.
pub struct ExporterArchive {
    endpoint: String,
    secret: Option<String>,
    partition: u64,
    timeout: std::time::Duration,
    max_body: usize,
    generations: GenerationSource,
    fence: Fence,
    owner_check: Option<OwnerCheck>,
    boundary_sink: Option<BoundarySink>,
    /// When the boundary sink is still waiting for a count, the last time a
    /// reservation was attempted to obtain one (#3621): `None` once a count
    /// was reported (or no sink is set).
    boundary_retry: Option<BoundaryRetry>,
    client: reqwest::Client,
    rt: tokio::runtime::Runtime,
}

/// Receives the partition's manifest entry count from each successful epoch
/// reservation (#3621): the deletion-coverage boundary nano-exporter
/// measured under the partition lock that fenced every earlier writer.
/// Returns whether the boundary is settled (durably recorded, or no longer
/// needed); `false` (e.g. a transient database error) keeps the writer
/// retrying on [`BOUNDARY_RETRY_INTERVAL`].
pub type BoundarySink = Box<dyn FnMut(u64) -> bool + Send>;

/// How often a writer whose exporter reported no manifest entry count
/// re-reserves to obtain one (#3621), so an exporter upgraded under a
/// running node starts reporting the boundary without a node restart.
pub const BOUNDARY_RETRY_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);

/// A pending deletion-coverage boundary acquisition (#3621).
#[derive(Debug, Clone, Copy)]
struct BoundaryRetry {
    last_attempt: Option<std::time::Instant>,
    interval: std::time::Duration,
}

impl BoundaryRetry {
    fn due(&self, now: std::time::Instant) -> bool {
        self.last_attempt
            .is_none_or(|t| now.saturating_duration_since(t) >= self.interval)
    }
}

/// Re-confirms that this node still owns (leads) the archive's partition
/// (#3507). Consulted before every epoch reservation (the first one and
/// every retry) and again once the reservation returns, before any batch.
pub type OwnerCheck = Box<dyn FnMut() -> bool + Send>;

/// Whether an [`ExporterArchive`] holds an exporter-reserved writer epoch
/// (#3507).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fence {
    /// Reserve one before the next request.
    Unreserved,
    /// Generations are issued in the epoch the exporter reserved.
    Reserved,
    /// The exporter does not reserve epochs (an older one, or one without a
    /// readable archive): generations use the local epoch only.
    Unsupported,
    /// A 409 fenced this writer: a newer owner may hold the partition. No
    /// epoch is reserved and nothing is sent until the owner check
    /// re-confirms ownership (never a blind re-reservation, which would let a
    /// deposed owner out-fence the new one).
    Fenced,
}

/// Request path, under the archive endpoint, that reserves a writer epoch.
const EPOCH_PATH: &str = "epoch";

/// Most records one node eviction pass archives (the pruner's batch). Each
/// archive request carries at least one record, so one eviction never sends
/// more than this many requests, nor more than this many instance keys in
/// total.
pub const MAX_EVICTION_RECORDS: usize = 4_096;

/// Default byte budget for one archive POST: well under nano-exporter's
/// default `NANO_EXPORTER_MAX_BODY_BYTES` (64 MiB), so a batch of large
/// records is split instead of being rejected with 413 on every pass.
pub const DEFAULT_EXPORTER_ARCHIVE_MAX_BODY: usize = 8 * 1024 * 1024;

/// Splits `lines` into NDJSON bodies of at most `budget` bytes each,
/// preserving order. A single line larger than the budget goes alone.
fn ndjson_chunks(lines: &[String], budget: usize) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    for line in lines {
        let need = line.len().saturating_add(1);
        if !cur.is_empty() && cur.len().saturating_add(need) > budget {
            out.push(std::mem::take(&mut cur));
        }
        cur.push_str(line);
        cur.push('\n');
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

impl ExporterArchive {
    /// `endpoint` is the full archive URL (e.g. `https://exporter:9700/archive`);
    /// `secret` is the shared `x-nano-exporter-secret`. Each POST is bounded by
    /// `timeout` and carries a fresh generation from `generations`.
    pub fn new(
        endpoint: String,
        secret: Option<String>,
        partition: u64,
        timeout: std::time::Duration,
        generations: GenerationSource,
    ) -> io::Result<Self> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        // The client's connector needs a reactor in scope to build.
        let client = {
            let _guard = rt.enter();
            crate::remote_sink::build_exporter_client().map_err(io::Error::other)?
        };
        Ok(Self {
            endpoint,
            secret,
            partition,
            timeout,
            max_body: DEFAULT_EXPORTER_ARCHIVE_MAX_BODY,
            generations,
            fence: Fence::Unreserved,
            owner_check: None,
            boundary_sink: None,
            boundary_retry: None,
            client,
            rt,
        })
    }

    /// Overrides the per-POST byte budget (match nano-exporter's
    /// `NANO_EXPORTER_MAX_BODY_BYTES` if it was lowered).
    #[must_use]
    pub fn with_max_body(mut self, max_body: usize) -> Self {
        self.max_body = max_body.max(1);
        self
    }

    /// Sets the check that confirms partition ownership before and after
    /// every epoch reservation. Without one a fenced writer stays fenced
    /// (fail closed).
    #[must_use]
    pub fn with_owner_check(mut self, check: OwnerCheck) -> Self {
        self.owner_check = Some(check);
        self
    }

    /// Sets where each reservation's fenced manifest entry count goes
    /// (#3621). An exporter that reports none (an older one, or one without
    /// epochs) never calls it, so the node's deletion coverage stays pending.
    #[must_use]
    pub fn with_boundary_sink(mut self, sink: BoundarySink) -> Self {
        self.boundary_sink = Some(sink);
        self.boundary_retry = Some(BoundaryRetry {
            last_attempt: None,
            interval: BOUNDARY_RETRY_INTERVAL,
        });
        self
    }

    #[cfg(test)]
    fn with_boundary_retry_interval(mut self, interval: std::time::Duration) -> Self {
        if let Some(r) = self.boundary_retry.as_mut() {
            r.interval = interval;
        }
        self
    }

    /// Ships one eviction batch; `Ok` only once nano-exporter acknowledged
    /// every chunk of it. The batch is split under the per-POST byte budget;
    /// a failed chunk fails the whole batch, so the eviction rolls back and
    /// the already-acked chunks are re-sent later (duplicates, never a loss:
    /// archive ids are idempotent).
    ///
    /// `now_ms` is the node's archive time for the batch, sent as
    /// [`ARCHIVED_AT_HEADER`] on every chunk.
    pub fn append(&mut self, lines: &[String], now_ms: u64) -> io::Result<()> {
        for body in ndjson_chunks(lines, self.max_body) {
            self.post(body, now_ms)?;
        }
        Ok(())
    }

    /// Reserves a writer epoch at the exporter (#3507) when this writer holds
    /// none: `POST {endpoint}/epoch` with this partition and, as the floor,
    /// the newest local generation. The exporter answers the epoch (newer
    /// than every epoch it reserved or accepted, and than the floor) and
    /// from then on rejects every batch of an older epoch, so a request
    /// still in flight from an earlier owner of the partition can no longer
    /// land. A 404/405/501 is an exporter that does not reserve epochs: the
    /// local epoch is used, as before. Any other failure fails the attempt
    /// (nothing is sent unfenced).
    fn reserve(&mut self) -> io::Result<()> {
        match self.fence {
            Fence::Reserved | Fence::Unsupported => return self.retry_boundary(),
            Fence::Unreserved | Fence::Fenced => {}
        }
        self.reserve_now()
    }

    /// #3621: a writer that holds its fence (or runs against an exporter
    /// without epochs) but never obtained a manifest entry count re-reserves
    /// at most once per [`BOUNDARY_RETRY_INTERVAL`], independently of
    /// writer fencing, so an exporter upgraded under a running node starts
    /// reporting the boundary. A failed retry keeps the previous fence
    /// (writes go on as before) unless ownership was lost.
    fn retry_boundary(&mut self) -> io::Result<()> {
        let now = std::time::Instant::now();
        let Some(retry) = self.boundary_retry.as_mut() else {
            return Ok(());
        };
        if !retry.due(now) {
            return Ok(());
        }
        retry.last_attempt = Some(now);
        let previous = self.fence;
        // Ownership is re-checked by the reservation; without an owner
        // check only an unreserved writer may reserve.
        self.fence = Fence::Unreserved;
        match self.reserve_now() {
            Ok(()) => Ok(()),
            Err(e) if e.get_ref().is_some_and(|i| i.is::<ArchiveFenced>()) => {
                self.fence = Fence::Fenced;
                Err(e)
            }
            Err(e) => {
                tracing::warn!(
                    partition = self.partition,
                    "archive boundary re-reservation failed: {e}; \
                     history deletion coverage stays pending"
                );
                self.fence = previous;
                Ok(())
            }
        }
    }

    /// #3840: retries a pending deletion-coverage boundary without waiting
    /// for an archive append, so a node that goes idle after a failed sink
    /// call (or whose exporter is upgraded while it is idle) still settles
    /// its coverage. Driven by the [`BoundedArchive`] worker's idle tick and
    /// rate-limited like the append path to [`BOUNDARY_RETRY_INTERVAL`]. A
    /// fenced writer is left alone: only the append path, under the owner
    /// check, may re-reserve after a 409.
    ///
    /// Ownership is checked before anything else: a follower's idle tick
    /// (archive workers run on every replica) must neither reserve nor
    /// change the fence state, or a shard that later becomes leader while
    /// still idle would never retry its boundary.
    pub fn retry_pending_boundary(&mut self) {
        if self.fence == Fence::Fenced {
            return;
        }
        if self.owner_check.is_some() && !self.still_owned() {
            return;
        }
        if let Err(e) = self.retry_boundary() {
            tracing::warn!(
                partition = self.partition,
                "archive boundary retry fenced: {e}; history deletion coverage stays pending"
            );
        }
    }

    /// Whether the deletion-coverage boundary is still waiting for a
    /// recorded manifest entry count (#3621).
    pub fn boundary_pending(&self) -> bool {
        self.boundary_retry.is_some()
    }

    fn reserve_now(&mut self) -> io::Result<()> {
        // Every reservation (the first one, and every retry after a 409 or a
        // failed attempt) is gated on ownership: a restarted or first-use
        // follower must not out-fence the current leader. Without a check a
        // fenced writer stays fenced (fail closed); an unreserved one
        // reserves as before.
        if !self.still_owned() {
            return Err(io::Error::other(ArchiveFenced));
        }
        let mut url = reqwest::Url::parse(&self.endpoint)
            .map_err(|_| io::Error::other("invalid archive endpoint URL"))?;
        url.path_segments_mut()
            .map_err(|()| io::Error::other("archive endpoint URL cannot take a path"))?
            .pop_if_empty()
            .push(EPOCH_PATH);
        let mut req = self
            .client
            .post(url)
            .timeout(self.timeout)
            .header(PARTITION_HEADER, self.partition)
            .header(ARCHIVE_RESERVED_EPOCH_HEADER, "prove")
            .header(
                ARCHIVE_GENERATION_HEADER,
                self.generations.current().to_string(),
            );
        if let Some(secret) = &self.secret {
            req = req.header(crate::remote_sink::EXPORTER_SECRET_HEADER, secret.as_str());
        }
        let (status, entries, text) = self
            .rt
            .block_on(async move {
                let resp = req.send().await?;
                let status = resp.status();
                let entries = resp
                    .headers()
                    .get(ARCHIVE_MANIFEST_ENTRIES_HEADER)
                    .map(|v| v.to_str().ok().and_then(|v| v.parse::<u64>().ok()));
                let text = resp.text().await?;
                Ok::<_, reqwest::Error>((status, entries, text))
            })
            .map_err(|e| io::Error::other(e.without_url()))?;
        if status.is_success() {
            let epoch = text.trim().parse::<u64>().map_err(|_| {
                io::Error::other("nano-exporter answered a malformed archive epoch")
            })?;
            self.generations.adopt(epoch)?;
            self.fence = Fence::Reserved;
            self.confirm_after_reservation()?;
            // #3621: the count is reported only once ownership is
            // re-confirmed; a malformed one is ignored (coverage stays
            // pending, fail closed).
            match entries {
                Some(Some(n)) => {
                    let settled = self.boundary_sink.as_mut().is_none_or(|sink| sink(n));
                    if settled {
                        self.boundary_retry = None;
                    }
                }
                Some(None) => tracing::warn!(
                    partition = self.partition,
                    "nano-exporter answered a malformed manifest entry count; \
                     history deletion coverage stays pending"
                ),
                None => {}
            }
            Ok(())
        } else if matches!(
            status,
            reqwest::StatusCode::NOT_FOUND
                | reqwest::StatusCode::METHOD_NOT_ALLOWED
                | reqwest::StatusCode::NOT_IMPLEMENTED
        ) {
            self.fence = Fence::Unsupported;
            self.confirm_after_reservation()
        } else {
            Err(io::Error::other(format!(
                "nano-exporter archive epoch reservation returned {status}; batch not sent"
            )))
        }
    }

    /// Whether this writer may reserve an epoch: the owner check when one is
    /// set; otherwise only an unreserved writer (a fenced one stays fenced).
    fn still_owned(&mut self) -> bool {
        match self.owner_check.as_mut() {
            Some(check) => check(),
            None => self.fence == Fence::Unreserved,
        }
    }

    /// Re-confirms ownership once a reservation (or the compatibility
    /// fallback) returned: leadership may have moved while the request was
    /// in flight, and the epoch it got may be newer than the successor's.
    /// If ownership was lost the writer is fenced and sends nothing.
    fn confirm_after_reservation(&mut self) -> io::Result<()> {
        let owned = match self.owner_check.as_mut() {
            Some(check) => check(),
            None => true,
        };
        if owned {
            Ok(())
        } else {
            self.fence = Fence::Fenced;
            Err(io::Error::other(ArchiveFenced))
        }
    }

    fn post(&mut self, body: String, now_ms: u64) -> io::Result<()> {
        self.reserve()?;
        // A fresh generation per attempt, durable before it is sent.
        let generation = self.generations.issue()?;
        let mut req = self
            .client
            .post(&self.endpoint)
            .timeout(self.timeout)
            .header(PARTITION_HEADER, self.partition)
            .header(ARCHIVED_AT_HEADER, now_ms)
            .header(ARCHIVE_GENERATION_HEADER, generation.to_string())
            .header(reqwest::header::CONTENT_TYPE, "application/x-ndjson");
        if self.fence == Fence::Reserved {
            req = req.header(ARCHIVE_RESERVED_EPOCH_HEADER, generation.epoch);
        }
        if let Some(secret) = &self.secret {
            req = req.header(crate::remote_sink::EXPORTER_SECRET_HEADER, secret.as_str());
        }
        let resp = self
            .rt
            // Built inside the runtime: the request timeout arms a tokio timer.
            .block_on(async move { req.body(body).send().await })
            // Strip the URL: it may carry query credentials, and callers log this error.
            .map_err(|e| io::Error::other(e.without_url()))?;
        let status = resp.status();
        if status.is_success() {
            Ok(())
        } else if status == reqwest::StatusCode::CONFLICT {
            // The exporter holds a newer generation (an earlier owner of the
            // partition, or a lost epoch file): move past it before the retry.
            let seen = resp
                .headers()
                .get(ARCHIVE_GENERATION_HEADER)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.parse::<ArchiveGeneration>().ok());
            // Fenced or superseded: stop until ownership is re-confirmed;
            // only then reserve a new epoch. Fence first, so a failure to
            // persist the observed epoch below still leaves the writer fenced.
            self.fence = Fence::Fenced;
            if let Some(seen) = seen {
                self.generations.advance_past(seen)?;
            }
            Err(io::Error::other(ArchiveGenerationSuperseded))
        } else {
            Err(io::Error::other(format!(
                "nano-exporter archive POST returned {status}; batch not acknowledged"
            )))
        }
    }
}

/// Takes the exclusive, non-blocking writer lock for `partition` in `dir` and
/// records this process's pid in it. Fails fast (naming the holder's pid, if
/// it recorded one) when another process already archives this shard there.
/// Default bound on one archive append (#2304). A healthy local or mounted
/// target acknowledges a batch in well under a second; a hung mount never does.
pub const DEFAULT_APPEND_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// A boxed blocking append, run on the [`BoundedArchive`] worker thread.
type AppendFn = Box<dyn FnMut(&[String]) -> io::Result<()> + Send>;

/// Work run on the [`BoundedArchive`] worker thread when it has been idle
/// for its tick interval (#3840).
type TickFn = Box<dyn FnMut() + Send>;

/// nano-exporter definitely rejected a batch's [`ArchiveGeneration`] as not
/// newer than one it already holds (HTTP 409: a delayed request, or an older
/// owner of the partition). Nothing was written; the retry carries a fresh,
/// newer generation.
#[derive(Debug)]
pub struct ArchiveGenerationSuperseded;

impl std::fmt::Display for ArchiveGenerationSuperseded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(
            "nano-exporter rejected the batch's archive generation as superseded; batch not acknowledged",
        )
    }
}

impl std::error::Error for ArchiveGenerationSuperseded {}

/// A 409 fenced the [`ExporterArchive`] and this node has not re-confirmed
/// that it owns the partition: no epoch is reserved and nothing is sent.
#[derive(Debug)]
pub struct ArchiveFenced;

impl std::fmt::Display for ArchiveFenced {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(
            "history archive fenced by a newer partition owner; paused until this node re-confirms ownership",
        )
    }
}

impl std::error::Error for ArchiveFenced {}

/// Runs a blocking archive append on its own thread with a timeout and
/// backpressure (#2304).
///
/// The pruner thread that calls the archive hook also checkpoints the
/// read-model WAL. If the hook blocked (a hung NFS mount, a stuck disk), that
/// thread would stop and the WAL could no longer be reclaimed, so the disk
/// fills. Here the append runs on a worker thread; [`Self::append`] waits at
/// most `timeout` and returns [`io::ErrorKind::TimedOut`] instead, so the
/// caller rolls the eviction back (nothing unarchived is deleted) and keeps
/// checkpointing. While the timed-out append is still blocked, further calls
/// fail at once without queueing more work (backpressure: at most one append
/// is ever in flight). If the stalled append later completes, its batch was
/// already rolled back and is archived again on the next eviction: a
/// duplicate, never a loss (consumers dedupe on `instanceKey`).
pub struct BoundedArchive {
    requests: std::sync::mpsc::SyncSender<Vec<String>>,
    results: std::sync::mpsc::Receiver<io::Result<()>>,
    timeout: std::time::Duration,
    stalled: bool,
    /// The archive directory whose in-flight appends this archive registers
    /// (#2716), so the tombstone sweep can wait them out.
    tracked: Option<PathBuf>,
    /// Names the target, so what one target acknowledged is never taken for
    /// what another holds ([`Self::identity`]).
    identity: String,
}

/// Per archive directory: how many [`BoundedArchive`] appends are captured but
/// not yet finished by their worker (#2716). A captured append that outlived
/// its timeout can still acknowledge its batch later, so a record deleted in
/// the meantime may yet become manifest-listed: the tombstone sweep must not
/// reclaim tombstones for that directory while any such append is pending.
///
/// A directory may also be claimed by a running tombstone sweep (see
/// [`exclusive_sweep`]); registering a new capture or append is then refused
/// (never waited for: the pruner thread must keep checkpointing even when a
/// sweep is stuck on a stalled archive mount), so a capture can never start
/// mid-sweep.
#[derive(Default)]
struct InFlight {
    counts: std::collections::BTreeMap<PathBuf, usize>,
    sweeping: std::collections::BTreeSet<PathBuf>,
}

static IN_FLIGHT: std::sync::Mutex<InFlight> = std::sync::Mutex::new(InFlight {
    counts: std::collections::BTreeMap::new(),
    sweeping: std::collections::BTreeSet::new(),
});
static IN_FLIGHT_CHANGED: std::sync::Condvar = std::sync::Condvar::new();

fn in_flight_lock() -> std::sync::MutexGuard<'static, InFlight> {
    IN_FLIGHT.lock().unwrap_or_else(|e| e.into_inner())
}

/// The registry key for `dir`: canonical when resolvable, so the pruner and
/// the sweeper agree however each spelled the path.
pub(crate) fn in_flight_key(dir: &Path) -> PathBuf {
    std::fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf())
}

/// Registers one capture/append against `key`, or refuses (`false`) without
/// waiting while a tombstone sweep holds the directory (#2716): admission is
/// nonblocking so a sweep stuck in archive filesystem calls can never stall
/// the pruner thread's WAL checkpoint.
pub(crate) fn in_flight_try_register(key: &Path) -> bool {
    let mut st = in_flight_lock();
    if st.sweeping.contains(key) {
        return false;
    }
    let n = st.counts.entry(key.to_path_buf()).or_insert(0);
    *n = n.saturating_add(1);
    true
}

pub(crate) fn in_flight_release(key: &Path) {
    let mut st = in_flight_lock();
    if let Some(n) = st.counts.get_mut(key) {
        *n = n.saturating_sub(1);
        if *n == 0 {
            st.counts.remove(key);
        }
    }
    drop(st);
    IN_FLIGHT_CHANGED.notify_all();
}

fn sweep_in_progress() -> io::Error {
    io::Error::new(
        io::ErrorKind::WouldBlock,
        "history archive directory is held by a tombstone sweep",
    )
}

/// Runs `sweep` with `dir` claimed exclusively against archive captures and
/// appends (#2716): `None` (and `sweep` not run) when any is in flight;
/// otherwise no new one can register until `sweep` returns, so the zero check,
/// the retained-range read and the tombstone reclamation are one atomic step
/// with respect to captures. Concurrent sweeps of one directory serialize.
pub fn exclusive_sweep<R>(dir: &Path, sweep: impl FnOnce() -> R) -> Option<R> {
    let key = in_flight_key(dir);
    {
        let mut st = in_flight_lock();
        while st.sweeping.contains(&key) {
            st = IN_FLIGHT_CHANGED
                .wait(st)
                .unwrap_or_else(|e| e.into_inner());
        }
        if st.counts.get(&key).copied().unwrap_or(0) > 0 {
            return None;
        }
        st.sweeping.insert(key.clone());
    }
    struct Release(PathBuf);
    impl Drop for Release {
        fn drop(&mut self) {
            in_flight_lock().sweeping.remove(&self.0);
            IN_FLIGHT_CHANGED.notify_all();
        }
    }
    let _release = Release(key);
    Some(sweep())
}

/// How many archive appends to the directory `dir` are captured but not yet
/// finished (#2716), including ones whose caller already gave up on timeout.
pub fn in_flight_appends(dir: &Path) -> usize {
    let key = in_flight_key(dir);
    in_flight_lock().counts.get(&key).copied().unwrap_or(0)
}

/// RAII registration of a prune pass's capture window as in flight against
/// an archive directory (#2716): records captured for an append are not yet
/// handed to the worker, so the sweep must not reclaim tombstones until the
/// pass ends. Dropping it releases the registration; the append itself
/// registers separately for its hand-off and worker lifetime.
#[must_use = "the capture is only registered while the guard is held"]
pub struct CaptureGuard {
    key: PathBuf,
}

impl Drop for CaptureGuard {
    fn drop(&mut self) {
        in_flight_release(&self.key);
    }
}

impl BoundedArchive {
    /// Names the target this archive writes to. Stable for one target across
    /// restarts, different for another; holds no secret, as it is stored.
    #[must_use]
    pub fn named(mut self, identity: String) -> Self {
        self.identity = identity;
        self
    }

    /// The name given by [`Self::named`] (empty when none was).
    pub fn identity(&self) -> &str {
        &self.identity
    }

    /// Registers a capture window (see [`CaptureGuard`]) for a tracked
    /// archive; `Ok(None)` for untracked targets. Take it **before** capturing
    /// records and hold it until the pass's appends have returned. Never
    /// blocks: while a tombstone sweep holds the directory it returns
    /// [`io::ErrorKind::WouldBlock`], and the caller must skip the prune pass
    /// (never capture unregistered) but keep checkpointing.
    pub fn begin_capture(&self) -> io::Result<Option<CaptureGuard>> {
        match &self.tracked {
            None => Ok(None),
            Some(key) if in_flight_try_register(key) => Ok(Some(CaptureGuard { key: key.clone() })),
            Some(_) => Err(sweep_in_progress()),
        }
    }

    /// Wraps a [`DirArchive`]; each batch is stamped with `now_ms()` when the
    /// worker appends it.
    pub fn new(
        mut archive: DirArchive,
        timeout: std::time::Duration,
        now_ms: fn() -> u64,
    ) -> io::Result<Self> {
        let dir = archive.dir().to_path_buf();
        Self::spawn_tracked(
            Box::new(move |lines: &[String]| archive.append(lines, now_ms())),
            timeout,
            Some(&dir),
        )
    }

    /// Wraps an [`ExporterArchive`] (nano-exporter as the archive target,
    /// #2271); each batch is stamped with `now_ms()` (sent to the exporter as
    /// data) and each request with a fresh [`ArchiveGeneration`], which alone
    /// orders the partition's batches at the exporter.
    ///
    /// While idle, the worker retries a pending deletion-coverage boundary
    /// every [`BOUNDARY_RETRY_INTERVAL`] (#3840), so coverage settles even
    /// when no further eviction batch arrives.
    pub fn exporter(
        archive: ExporterArchive,
        timeout: std::time::Duration,
        now_ms: fn() -> u64,
    ) -> io::Result<Self> {
        Self::exporter_ticking(archive, timeout, now_ms, BOUNDARY_RETRY_INTERVAL)
    }

    fn exporter_ticking(
        archive: ExporterArchive,
        timeout: std::time::Duration,
        now_ms: fn() -> u64,
        tick_every: std::time::Duration,
    ) -> io::Result<Self> {
        let shared = std::sync::Arc::new(std::sync::Mutex::new(archive));
        let ticked = std::sync::Arc::clone(&shared);
        // Both closures run on the one worker thread, so the lock is never
        // contended; it only lets them share the archive.
        Self::spawn_inner(
            Box::new(move |lines: &[String]| {
                shared
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .append(lines, now_ms())
            }),
            timeout,
            None,
            Some((
                Box::new(move || {
                    let mut a = ticked.lock().unwrap_or_else(|e| e.into_inner());
                    if a.boundary_pending() {
                        a.retry_pending_boundary();
                    }
                }),
                tick_every,
            )),
        )
    }

    /// Wraps an [`crate::history_archive_s3::S3Archive`] (S3-compatible object
    /// storage as the archive target, #2270); each batch is stamped with
    /// `now_ms()` (its object keys carry it).
    pub fn s3(
        mut archive: crate::history_archive_s3::S3Archive,
        timeout: std::time::Duration,
        now_ms: fn() -> u64,
    ) -> io::Result<Self> {
        Self::spawn(
            Box::new(move |lines: &[String]| archive.append(lines, now_ms())),
            timeout,
        )
    }

    /// Wraps any append function (the seam the tests use to simulate a hang).
    pub fn spawn(append: AppendFn, timeout: std::time::Duration) -> io::Result<Self> {
        Self::spawn_tracked(append, timeout, None)
    }

    /// Like [`Self::spawn`], registering every append as in flight against
    /// the archive directory `dir` (see [`in_flight_appends`]) from capture
    /// until its worker finishes, timeout or not (#2716).
    pub fn spawn_tracked(
        append: AppendFn,
        timeout: std::time::Duration,
        dir: Option<&Path>,
    ) -> io::Result<Self> {
        Self::spawn_inner(append, timeout, dir, None)
    }

    fn spawn_inner(
        mut append: AppendFn,
        timeout: std::time::Duration,
        dir: Option<&Path>,
        tick: Option<(TickFn, std::time::Duration)>,
    ) -> io::Result<Self> {
        let tracked = dir.map(in_flight_key);
        let worker_tracked = tracked.clone();
        let (requests, worker_requests) = std::sync::mpsc::sync_channel::<Vec<String>>(1);
        let (worker_results, results) = std::sync::mpsc::sync_channel(1);
        std::thread::Builder::new()
            .name("nanobpmn-archive".into())
            .spawn(move || {
                let mut tick = tick;
                // Ends when the BoundedArchive (the sender) is dropped.
                loop {
                    let lines = match tick.as_mut() {
                        None => match worker_requests.recv() {
                            Ok(lines) => lines,
                            Err(_) => break,
                        },
                        Some((idle, every)) => match worker_requests.recv_timeout(*every) {
                            Ok(lines) => lines,
                            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                                idle();
                                continue;
                            }
                            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
                        },
                    };
                    let result = append(&lines);
                    // Finished (acknowledged or not): no longer in flight.
                    if let Some(key) = &worker_tracked {
                        in_flight_release(key);
                    }
                    if worker_results.send(result).is_err() {
                        break;
                    }
                }
            })?;
        Ok(Self {
            requests,
            results,
            timeout,
            stalled: false,
            tracked,
            identity: String::new(),
        })
    }

    /// Whether an append has outlived its timeout and is still blocked. Polls
    /// the outstanding result, so the flag clears as soon as the blocked append
    /// returns, even if no further append is ever attempted.
    pub fn stalled(&mut self) -> io::Result<bool> {
        if self.stalled {
            match self.results.try_recv() {
                // The stalled append finished; its batch was rolled back already,
                // so its result is moot. The target is responsive again.
                Ok(_) => self.stalled = false,
                Err(std::sync::mpsc::TryRecvError::Empty) => {}
                Err(std::sync::mpsc::TryRecvError::Disconnected) => return Err(worker_gone()),
            }
        }
        Ok(self.stalled)
    }

    /// Appends `lines`, waiting at most the configured timeout. `Ok` means the
    /// target durably acknowledged the batch.
    pub fn append(&mut self, lines: &[String]) -> io::Result<()> {
        if self.stalled()? {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "history archive still blocked on an earlier append",
            ));
        }
        // Registered before the hand-off so the sweep can never observe the
        // batch neither in flight nor manifest-listed (#2716).
        if let Some(key) = &self.tracked
            && !in_flight_try_register(key)
        {
            return Err(sweep_in_progress());
        }
        if self.requests.send(lines.to_vec()).is_err() {
            if let Some(key) = &self.tracked {
                in_flight_release(key);
            }
            return Err(worker_gone());
        }
        match self.results.recv_timeout(self.timeout) {
            Ok(result) => result,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                self.stalled = true;
                Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!(
                        "history archive append did not complete within {:?}",
                        self.timeout
                    ),
                ))
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => Err(worker_gone()),
        }
    }
}

fn worker_gone() -> io::Error {
    io::Error::other("history archive worker thread exited")
}

fn acquire_writer_lock(dir: &Path, partition: u64) -> io::Result<File> {
    let path = dir.join(format!(".lock-p{partition}"));
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)?;
    match file.try_lock() {
        Ok(()) => {}
        Err(std::fs::TryLockError::WouldBlock) => {
            let mut holder = String::new();
            let _ = io::Read::read_to_string(&mut file, &mut holder);
            let holder = holder.trim();
            let holder = if holder.is_empty() { "unknown" } else { holder };
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                format!(
                    "history archive {} is already in use for partition {partition} by \
                     another process (pid {holder}, lock {}); two writers would corrupt \
                     its segments — give each node its own archive directory",
                    dir.display(),
                    path.display()
                ),
            ));
        }
        Err(std::fs::TryLockError::Error(e)) => return Err(e),
    }
    file.set_len(0)?;
    file.write_all(std::process::id().to_string().as_bytes())?;
    file.sync_all()?;
    Ok(file)
}

/// Truncates a torn final line (a crash mid-append leaves no trailing `\n`)
/// so the next manifest entry starts on its own line and every line parses.
fn repair_manifest_tail(path: &Path) -> io::Result<()> {
    use std::io::{Read, Seek, SeekFrom};
    // The manifest never rotates, so never load it whole: scan backward from
    // EOF in bounded chunks for the last newline (#1781).
    const CHUNK: u64 = 8 * 1024;
    let mut file = match OpenOptions::new().read(true).write(true).open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    let len = file.metadata()?.len();
    let mut end = len;
    let mut buf = vec![0u8; CHUNK as usize];
    let keep = loop {
        if end == 0 {
            break 0;
        }
        let start = end.saturating_sub(CHUNK);
        let n = (end - start) as usize;
        let chunk = buf
            .get_mut(..n)
            .ok_or_else(|| io::Error::other("chunk bound"))?;
        file.seek(SeekFrom::Start(start))?;
        file.read_exact(chunk)?;
        if let Some(i) = chunk.iter().rposition(|&b| b == b'\n') {
            break start + i as u64 + 1;
        }
        end = start;
    };
    if keep == len {
        return Ok(());
    }
    file.set_len(keep)?;
    file.sync_all()
}

/// The sequence after `last` (0 when there is none). Errors instead of
/// wrapping or saturating, either of which would reuse an existing segment.
fn next_seq(last: Option<u32>) -> io::Result<u32> {
    match last {
        None => Ok(0),
        Some(s) => s
            .checked_add(1)
            .ok_or_else(|| io::Error::other("archive segment sequence exhausted for the day")),
    }
}

/// `create_dir_all` that also fsyncs the parent of every directory it
/// created, so a power loss cannot drop the new directory entries (and with
/// them the acknowledged archive files beneath) after eviction committed.
pub fn create_dir_all_synced(dir: &Path) -> io::Result<()> {
    let mut missing = Vec::new();
    let mut cur = Some(dir);
    while let Some(d) = cur {
        if d.as_os_str().is_empty() || d.exists() {
            break;
        }
        missing.push(d.to_path_buf());
        cur = d.parent();
    }
    std::fs::create_dir_all(dir)?;
    for d in missing.iter().rev() {
        match d.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => sync_dir(parent)?,
            _ => sync_dir(Path::new("."))?,
        }
    }
    if !missing.is_empty() {
        sync_dir(dir)?;
    }
    Ok(())
}

fn truncate_and_sync(file: &File, len: u64) -> io::Result<()> {
    file.set_len(len)?;
    file.sync_all()
}

fn write_and_sync(file: &mut File, bytes: &[u8]) -> io::Result<()> {
    file.write_all(bytes)?;
    file.sync_all()
}

/// Appends `bytes` via `write`, and on any error truncates the file back to
/// its prior length (best effort) so a partial write (ENOSPC, EIO, a dropped
/// mount) never leaves a torn gzip member or manifest line in front of every
/// later, successful append. Callers retry the same batch, so the archive
/// stays decodable end to end. If the rollback itself fails, `uncertain` is
/// set: the file may carry a torn tail the caller must route around.
fn append_or_rollback(
    file: &mut File,
    bytes: &[u8],
    io_hooks: IoHooks,
    uncertain: &mut bool,
) -> io::Result<()> {
    let prev_len = file.metadata()?.len();
    match (io_hooks.write)(file, bytes) {
        Ok(()) => Ok(()),
        Err(e) => {
            if (io_hooks.truncate)(file, prev_len).is_err() {
                *uncertain = true;
            }
            Err(e)
        }
    }
}

fn instance_key_of(line: &str) -> Option<u64> {
    let v: serde_json::Value = serde_json::from_str(line).ok()?;
    v.get("instanceKey")?.as_u64()
}

/// Upper bound on one archived record line the reader will buffer. A longer
/// line is reported as corrupt and skipped without being held in memory.
pub const MAX_RECORD_BYTES: usize = 64 * 1024 * 1024;

/// How many corrupt-record samples a [`ReadReport`] keeps (the count is exact).
const CORRUPT_SAMPLES: usize = 16;

/// One archived record that could not be read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CorruptRecord {
    /// 1-based line number within the segment.
    pub line: u64,
    /// Why it was skipped.
    pub reason: String,
}

/// What a segment read produced besides the records themselves. Corrupt
/// records are skipped and reported here, never silently dropped.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReadReport {
    /// Records decoded and delivered.
    pub records: u64,
    /// Records skipped as corrupt (exact count).
    pub corrupt: u64,
    /// The first few corrupt records, for the operator.
    pub corrupt_samples: Vec<CorruptRecord>,
    /// The segment ended in a torn gzip member (a crash mid-append); reading
    /// stopped there.
    pub torn_tail: Option<String>,
    /// The caller's `tick` stopped the read before the segment ended.
    pub stopped_by_tick: bool,
}

impl ReadReport {
    fn skip(&mut self, line: u64, reason: String) {
        self.corrupt += 1;
        if self.corrupt_samples.len() < CORRUPT_SAMPLES {
            self.corrupt_samples.push(CorruptRecord { line, reason });
        }
    }
}

/// Streams the records of one archive segment to `on_record`, one line at a
/// time (memory is bounded by `max_record_bytes`, not by the segment size).
/// Every record format ever written is decoded through
/// [`nanobpmn_read_model::decode_archive_record`]; a record that does not
/// decode (garbage, a format from a newer build, an over-long line) is
/// reported in the returned [`ReadReport`] and skipped. A torn gzip tail ends
/// the read and is reported too. Only failing to open the file is an `Err`.
pub fn read_segment(
    path: &Path,
    max_record_bytes: usize,
    mut on_record: impl FnMut(nanobpmn_read_model::ArchivedInstance),
) -> io::Result<ReadReport> {
    read_segment_until(
        path,
        max_record_bytes,
        |_: Tick| std::ops::ControlFlow::Continue(()),
        |_ordinal, rec| {
            on_record(rec);
            std::ops::ControlFlow::Continue(())
        },
    )
}

/// A progress point reported to [`read_segment_until`]'s `tick`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tick {
    /// About to read (and possibly block on) the next decompressed chunk;
    /// `lines` lines have been started so far.
    BeforeRead { lines: u64 },
    /// A further line exists (its first byte has been read); `lines` lines
    /// were started before it.
    LineStart { lines: u64 },
}

/// The record text of a segment line body (the line minus its `\n`, which is
/// what the record-size cap measures): trailing `\r`s are not part of the
/// record. Shared by the gzip reader and the sealed sidecar (#2677) so the two
/// cannot disagree on which bytes a record is.
pub(crate) fn record_text(body: &str) -> &str {
    body.trim_end_matches(['\n', '\r'])
}

/// [`read_segment`] with early exit: reading stops as soon as `on_record`
/// returns [`std::ops::ControlFlow::Break`] (a point lookup that found its
/// key, or a cold read whose time budget ran out, #1783).
///
/// `tick` is consulted with [`Tick::BeforeRead`] before every decompressed
/// chunk, and with [`Tick::LineStart`] once the first byte of a new line is
/// known to exist — for every line, including blank, corrupt, unknown-format
/// and over-long ones, whose decompression `on_record` never sees. Both carry
/// the number of lines started so far; returning `Break` stops the read there.
/// A line budget belongs on `LineStart`: at EOF no `LineStart` fires, so a
/// segment holding exactly the budget is read in full, not reported cut. This is what bounds the work
/// (wall time, lines scanned) of a read over malformed input (#1783), not only
/// over records that decode. Stopping by `tick` sets
/// [`ReadReport::stopped_by_tick`].
///
/// `on_record` also gets the record's 0-based physical ordinal: its position
/// among the segment's non-blank lines, counting the corrupt and over-long
/// ones skipped before it. That is the position the writer appended it at, so
/// it stays the right index into the manifest's per-batch counts after a
/// skipped record (#2734).
pub fn read_segment_until(
    path: &Path,
    max_record_bytes: usize,
    mut tick: impl FnMut(Tick) -> std::ops::ControlFlow<()>,
    mut on_record: impl FnMut(u64, nanobpmn_read_model::ArchivedInstance) -> std::ops::ControlFlow<()>,
) -> io::Result<ReadReport> {
    use std::io::BufRead;
    let file = File::open(path)?;
    let mut reader =
        io::BufReader::new(flate2::read::MultiGzDecoder::new(io::BufReader::new(file)));
    let mut report = ReadReport::default();
    let mut buf = Vec::new();
    let mut line_no = 0u64;
    'lines: loop {
        buf.clear();
        let mut overflow = false;
        let mut started = false;
        // Read one line, keeping at most `max_record_bytes` of it.
        let ended = loop {
            if tick(Tick::BeforeRead { lines: line_no }).is_break() {
                report.stopped_by_tick = true;
                break 'lines;
            }
            let chunk = match reader.fill_buf() {
                Ok(c) => c,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => {
                    report.torn_tail = Some(e.to_string());
                    break None;
                }
            };
            if chunk.is_empty() {
                break Some(true);
            }
            if !started {
                started = true;
                if tick(Tick::LineStart { lines: line_no }).is_break() {
                    report.stopped_by_tick = true;
                    break 'lines;
                }
            }
            let (take, done) = match chunk.iter().position(|&b| b == b'\n') {
                Some(i) => (i + 1, true),
                None => (chunk.len(), false),
            };
            if !overflow {
                let room = max_record_bytes.saturating_sub(buf.len());
                if take.saturating_sub(usize::from(done)) > room {
                    overflow = true;
                    buf.clear();
                } else {
                    buf.extend_from_slice(&chunk[..take]);
                }
            }
            reader.consume(take);
            if done {
                break Some(false);
            }
        };
        let Some(eof) = ended else { break };
        if eof && buf.is_empty() && !overflow {
            break;
        }
        line_no += 1;
        if overflow {
            report.skip(line_no, format!("record exceeds {max_record_bytes} bytes"));
        } else {
            let text = String::from_utf8_lossy(&buf);
            let text = record_text(&text);
            if !text.is_empty() {
                match nanobpmn_read_model::decode_archive_record(text) {
                    Ok(rec) => {
                        let ordinal = report.records.saturating_add(report.corrupt);
                        report.records += 1;
                        if on_record(ordinal, rec).is_break() {
                            break;
                        }
                    }
                    Err(e) => report.skip(line_no, e.to_string()),
                }
            }
        }
        if eof {
            break;
        }
    }
    Ok(report)
}

/// `YYYYMMDD` (UTC) for a Unix-epoch milliseconds timestamp (civil-from-days,
/// proleptic Gregorian).
pub fn utc_day(now_ms: u64) -> String {
    let days = (now_ms / 86_400_000) as i64;
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y:04}{m:02}{d:02}")
}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use super::*;

    fn tmp(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!(
            "nano-hist-archive-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    fn gunzip_all(path: &Path) -> String {
        let bytes = std::fs::read(path).unwrap();
        let mut out = String::new();
        flate2::read::MultiGzDecoder::new(&bytes[..])
            .read_to_string(&mut out)
            .unwrap();
        out
    }

    fn only_segment(dir: &Path) -> PathBuf {
        let mut segs: Vec<PathBuf> = std::fs::read_dir(dir)
            .unwrap()
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| p.to_string_lossy().ends_with(".ndjson.gz"))
            .collect();
        assert_eq!(segs.len(), 1, "{segs:?}");
        segs.remove(0)
    }

    /// A format-1 record as the first archive-writing build emitted it. Frozen.
    const FORMAT_1: &str =
        r#"{"format":1,"instanceKey":7,"tables":{"process_instances":[{"key":7,"state":2}]}}"#;

    #[test]
    fn reader_decodes_every_format_and_reports_and_skips_corrupt_records() {
        let dir = tmp("read");
        let mut a = DirArchive::open(&dir, 0, DEFAULT_SEGMENT_BYTES).unwrap();
        let t = 1_795_262_400_000;
        a.append(&[FORMAT_1.to_string(), "{garbage".to_string()], t)
            .unwrap();
        a.append(
            &[
                r#"{"format":999,"instanceKey":8,"tables":{}}"#.to_string(),
                "x".repeat(200),
                FORMAT_1.replace(":7,", ":9,"),
            ],
            t,
        )
        .unwrap();
        let mut keys = Vec::new();
        let report = read_segment(&only_segment(&dir), 128, |r| keys.push(r.instance_key)).unwrap();
        assert_eq!(
            keys,
            vec![7, 9],
            "good records on both sides of corrupt ones survive"
        );
        assert_eq!(report.records, 2);
        assert_eq!(report.corrupt, 3);
        let lines: Vec<u64> = report.corrupt_samples.iter().map(|c| c.line).collect();
        assert_eq!(lines, vec![2, 3, 4]);
        assert!(report.corrupt_samples[1].reason.contains("999"));
        assert!(report.corrupt_samples[2].reason.contains("exceeds 128"));
        assert!(report.torn_tail.is_none());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn reader_reports_a_torn_tail_instead_of_failing() {
        let dir = tmp("read-torn");
        let mut a = DirArchive::open(&dir, 0, DEFAULT_SEGMENT_BYTES).unwrap();
        a.append(&[FORMAT_1.to_string()], 1_795_262_400_000)
            .unwrap();
        let seg = only_segment(&dir);
        let mut f = OpenOptions::new().append(true).open(&seg).unwrap();
        // The start of a gzip member, cut off by a crash.
        f.write_all(&[0x1f, 0x8b, 0x08, 0x00, 0x00]).unwrap();
        drop(f);
        let mut n = 0;
        let report = read_segment(&seg, MAX_RECORD_BYTES, |_| n += 1).unwrap();
        assert_eq!(n, 1);
        assert!(report.torn_tail.is_some());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn segment_sequence_never_wraps_or_saturates() {
        assert_eq!(next_seq(None).unwrap(), 0);
        assert_eq!(next_seq(Some(4)).unwrap(), 5);
        assert!(next_seq(Some(u32::MAX)).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn unreadable_archive_dir_fails_the_append_instead_of_reusing_sequence_zero() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tmp("scan-error");
        let mut a = DirArchive::open(&dir, 1, 1 << 20).unwrap();
        a.append(&["{\"instanceKey\":1}".to_string()], 0).unwrap();
        // A fresh writer must scan the dir; make that scan fail.
        a.current = None;
        let perms = std::fs::metadata(&dir).unwrap().permissions();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o300)).unwrap();
        // Root (e.g. CI containers) bypasses the mode bits; then the scan
        // cannot be made to fail this way, so there is nothing to test.
        if std::fs::read_dir(&dir).is_ok() {
            std::fs::set_permissions(&dir, perms).unwrap();
            std::fs::remove_dir_all(&dir).ok();
            return;
        }
        let r = a.append(&["{\"instanceKey\":2}".to_string()], 0);
        std::fs::set_permissions(&dir, perms).unwrap();
        assert!(
            r.is_err(),
            "scan error must fail the append, not restart at seq 0"
        );
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn bounded_archive_times_out_a_blocked_append_and_applies_backpressure() {
        // #2304: a hung archive target must not block the caller (the pruner
        // thread that also reclaims the WAL). The append times out, later calls
        // fail fast without queueing while it is still blocked, and the archive
        // recovers once the blocked append returns.
        // Timeout is generous so a healthy append never times out under
        // scheduler delay; worker entry is synchronized explicitly.
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::{Arc, Mutex};
        const TIMEOUT: std::time::Duration = std::time::Duration::from_millis(500);
        let gate = Arc::new(Mutex::new(()));
        let calls = Arc::new(AtomicUsize::new(0));
        let (entered_tx, entered) = std::sync::mpsc::channel::<()>();
        let held = gate.lock().unwrap();
        let (g, c) = (gate.clone(), calls.clone());
        let mut archive = BoundedArchive::spawn(
            Box::new(move |_: &[String]| {
                c.fetch_add(1, Ordering::SeqCst);
                let _ = entered_tx.send(());
                drop(g.lock().unwrap());
                Ok(())
            }),
            TIMEOUT,
        )
        .unwrap();
        let line = vec!["{}".to_string()];
        let err = archive.append(&line).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        assert!(archive.stalled().unwrap());
        // The worker is blocked inside the first append.
        entered
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("worker never entered the append");
        let start = std::time::Instant::now();
        let err = archive.append(&line).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        assert!(start.elapsed() < TIMEOUT, "stalled append must fail fast");
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "no work queued while stalled"
        );
        drop(held);
        // Poll for recovery without submitting more work.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while archive.stalled().unwrap() {
            assert!(std::time::Instant::now() < deadline, "never recovered");
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        archive.append(&line).unwrap();
        assert!(!archive.stalled().unwrap());
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn bounded_archive_stall_clears_without_a_further_append() {
        // #2304: once the blocked append returns, `stalled()` must report false
        // even if the store fell below the high mark and no append follows.
        use std::sync::{Arc, Mutex};
        let gate = Arc::new(Mutex::new(()));
        let held = gate.lock().unwrap();
        let g = gate.clone();
        let mut archive = BoundedArchive::spawn(
            Box::new(move |_: &[String]| {
                drop(g.lock().unwrap());
                Ok(())
            }),
            std::time::Duration::from_millis(50),
        )
        .unwrap();
        assert!(archive.append(&["{}".to_string()]).is_err());
        assert!(archive.stalled().unwrap());
        drop(held);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while archive.stalled().unwrap() {
            assert!(std::time::Instant::now() < deadline, "stall never cleared");
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }

    #[test]
    fn bounded_archive_passes_through_results() {
        let mut archive = BoundedArchive::spawn(
            Box::new(|lines: &[String]| {
                if lines.is_empty() {
                    Err(io::Error::other("empty"))
                } else {
                    Ok(())
                }
            }),
            DEFAULT_APPEND_TIMEOUT,
        )
        .unwrap();
        assert!(archive.append(&["x".to_string()]).is_ok());
        assert_eq!(archive.append(&[]).unwrap_err().to_string(), "empty");
        assert!(!archive.stalled().unwrap());
    }

    #[test]
    fn utc_day_matches_known_dates() {
        assert_eq!(utc_day(0), "19700101");
        // 2026-11-21T12:00:00Z
        assert_eq!(utc_day(1_795_262_400_000), "20261121");
        // 2024-02-29 (leap day) 00:00:01Z
        assert_eq!(utc_day(1_709_164_801_000), "20240229");
    }

    #[test]
    fn append_writes_gzip_members_and_a_manifest() {
        let dir = tmp("append");
        let mut a = DirArchive::open(&dir, 3, DEFAULT_SEGMENT_BYTES).unwrap();
        let t = 1_795_262_400_000;
        a.append(
            &[
                r#"{"instanceKey":5,"tables":{}}"#.to_string(),
                r#"{"instanceKey":9,"tables":{}}"#.to_string(),
            ],
            t,
        )
        .unwrap();
        a.append(&[r#"{"instanceKey":12,"tables":{}}"#.to_string()], t + 1)
            .unwrap();
        let seg = dir.join("history-p3-20261121-0000.ndjson.gz");
        let text = gunzip_all(&seg);
        let keys: Vec<u64> = text.lines().map(|l| instance_key_of(l).unwrap()).collect();
        assert_eq!(keys, vec![5, 9, 12]);
        let manifest = std::fs::read_to_string(dir.join("manifest-p3.ndjson")).unwrap();
        let entries: Vec<serde_json::Value> = manifest
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0]["instances"], 2);
        assert_eq!(entries[0]["minKey"], 5);
        assert_eq!(entries[0]["maxKey"], 9);
        assert_eq!(entries[1]["file"], "history-p3-20261121-0000.ndjson.gz");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn rotates_on_size_and_day_and_resumes_sequence() {
        let dir = tmp("rotate");
        let t = 1_795_262_400_000;
        let line = vec![r#"{"instanceKey":1}"#.to_string()];
        {
            let mut a = DirArchive::open(&dir, 0, 1).unwrap();
            a.append(&line, t).unwrap();
            a.append(&line, t).unwrap();
            // Next UTC day starts at sequence 0 (no segments for it yet).
            a.append(&line, t + 86_400_000).unwrap();
        }
        assert!(dir.join("history-p0-20261121-0000.ndjson.gz").exists());
        assert!(dir.join("history-p0-20261121-0001.ndjson.gz").exists());
        assert!(dir.join("history-p0-20261122-0000.ndjson.gz").exists());
        // A restarted writer starts a fresh segment after the last of the day.
        let mut b = DirArchive::open(&dir, 0, 1).unwrap();
        b.append(&line, t).unwrap();
        assert!(dir.join("history-p0-20261121-0002.ndjson.gz").exists());
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn append_fails_when_the_target_is_gone() {
        let dir = tmp("gone");
        let mut a = DirArchive::open(&dir, 0, DEFAULT_SEGMENT_BYTES).unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
        assert!(a.append(&[r#"{"instanceKey":1}"#.to_string()], 0).is_err());
    }

    #[test]
    fn partial_write_is_rolled_back_so_later_members_stay_decodable() {
        let dir = tmp("partial");
        let mut a = DirArchive::open(&dir, 0, DEFAULT_SEGMENT_BYTES).unwrap();
        let t = 1_795_262_400_000;
        a.append(&[r#"{"instanceKey":1}"#.to_string()], t).unwrap();
        let seg = dir.join("history-p0-20261121-0000.ndjson.gz");
        let manifest = dir.join("manifest-p0.ndjson");
        // A torn write into the segment and into the manifest: half the
        // bytes land, then the device errors.
        for path in [&seg, &manifest] {
            let mut f = OpenOptions::new().append(true).open(path).unwrap();
            let before = f.metadata().unwrap().len();
            let mut uncertain = false;
            let hooks = IoHooks {
                write: torn_write,
                ..IoHooks::default()
            };
            let err = append_or_rollback(&mut f, b"0123456789", hooks, &mut uncertain);
            assert!(err.is_err());
            assert!(!uncertain);
            assert_eq!(f.metadata().unwrap().len(), before);
        }
        // The retry succeeds and the whole segment and manifest still decode.
        a.append(&[r#"{"instanceKey":2}"#.to_string()], t).unwrap();
        let keys: Vec<u64> = gunzip_all(&seg)
            .lines()
            .map(|l| instance_key_of(l).unwrap())
            .collect();
        assert_eq!(keys, vec![1, 2]);
        for l in std::fs::read_to_string(&manifest).unwrap().lines() {
            serde_json::from_str::<serde_json::Value>(l).unwrap();
        }
        std::fs::remove_dir_all(&dir).ok();
    }

    fn torn_write(f: &mut File, b: &[u8]) -> io::Result<()> {
        f.write_all(&b[..b.len() / 2])?;
        Err(io::Error::other("ENOSPC"))
    }

    fn failing_truncate(_: &File, _: u64) -> io::Result<()> {
        Err(io::Error::other("EIO"))
    }

    fn assert_all_decodable(dir: &Path) -> Vec<u64> {
        let mut keys = Vec::new();
        let mut names: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        names.sort();
        for p in names {
            let name = p.file_name().unwrap().to_string_lossy().into_owned();
            if name.starts_with("manifest") {
                for l in std::fs::read_to_string(&p).unwrap().lines() {
                    serde_json::from_str::<serde_json::Value>(l).unwrap();
                }
            }
        }
        let manifest = std::fs::read_to_string(dir.join("manifest-p0.ndjson")).unwrap();
        for l in manifest.lines() {
            let v: serde_json::Value = serde_json::from_str(l).unwrap();
            let seg = dir.join(v["file"].as_str().unwrap());
            // A torn tail left by a failed rollback may follow the
            // acknowledged members; everything before it must decode.
            let bytes = std::fs::read(&seg).unwrap();
            let mut out = Vec::new();
            let _ = flate2::read::MultiGzDecoder::new(&bytes[..]).read_to_end(&mut out);
            for line in String::from_utf8(out).unwrap().lines() {
                // Only the torn tail's half-decoded fragment may not parse.
                if let Some(k) = instance_key_of(line) {
                    keys.push(k);
                }
            }
        }
        keys.sort();
        keys.dedup();
        keys
    }

    #[test]
    fn failed_segment_rollback_rotates_to_a_fresh_segment() {
        let dir = tmp("seg-rollback");
        let t = 1_795_262_400_000;
        let mut a = DirArchive::open(&dir, 0, DEFAULT_SEGMENT_BYTES).unwrap();
        a.append(&[r#"{"instanceKey":1}"#.to_string()], t).unwrap();
        a.io = IoHooks {
            write: torn_write,
            truncate: failing_truncate,
            ..IoHooks::default()
        };
        assert!(a.append(&[r#"{"instanceKey":2}"#.to_string()], t).is_err());
        a.io = IoHooks::default();
        a.append(&[r#"{"instanceKey":2}"#.to_string()], t).unwrap();
        assert!(dir.join("history-p0-20261121-0001.ndjson.gz").exists());
        assert_eq!(assert_all_decodable(&dir), vec![1, 2]);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn failed_manifest_rollback_is_repaired_before_the_next_ack() {
        let dir = tmp("mf-rollback");
        let t = 1_795_262_400_000;
        let mut a = DirArchive::open(&dir, 0, DEFAULT_SEGMENT_BYTES).unwrap();
        a.append(&[r#"{"instanceKey":1}"#.to_string()], t).unwrap();
        // The segment write succeeds, the manifest write tears and its
        // rollback fails.
        fn seg_ok_manifest_torn(f: &mut File, b: &[u8]) -> io::Result<()> {
            if b.first() == Some(&b'{') {
                torn_write(f, b)
            } else {
                write_and_sync(f, b)
            }
        }
        a.io = IoHooks {
            write: seg_ok_manifest_torn,
            truncate: failing_truncate,
            ..IoHooks::default()
        };
        assert!(a.append(&[r#"{"instanceKey":2}"#.to_string()], t).is_err());
        assert!(a.manifest_tainted);
        a.io = IoHooks::default();
        a.append(&[r#"{"instanceKey":2}"#.to_string()], t).unwrap();
        assert!(!a.manifest_tainted);
        assert_eq!(assert_all_decodable(&dir), vec![1, 2]);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn revisiting_a_day_after_clock_rollback_never_reopens_a_torn_segment() {
        let dir = tmp("clock-back");
        let t = 1_795_262_400_000;
        let mut a = DirArchive::open(&dir, 0, DEFAULT_SEGMENT_BYTES).unwrap();
        a.append(&[r#"{"instanceKey":1}"#.to_string()], t).unwrap();
        // Day 0's segment gets a torn tail, then the writer moves to day 1.
        let seg0 = dir.join("history-p0-20261121-0000.ndjson.gz");
        let mut f = OpenOptions::new().append(true).open(&seg0).unwrap();
        f.write_all(&[0x1f, 0x8b, 0x08, 0x00]).unwrap();
        drop(f);
        a.append(&[r#"{"instanceKey":2}"#.to_string()], t + 86_400_000)
            .unwrap();
        // The clock steps back to day 0: the batch must go to a fresh segment.
        a.append(&[r#"{"instanceKey":3}"#.to_string()], t).unwrap();
        let seg1 = dir.join("history-p0-20261121-0001.ndjson.gz");
        assert_eq!(gunzip_all(&seg1).trim(), r#"{"instanceKey":3}"#);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn failed_dir_sync_is_retried_before_the_next_ack() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static SYNCS: AtomicUsize = AtomicUsize::new(0);
        fn failing_sync(_: &Path) -> io::Result<()> {
            Err(io::Error::other("injected dir fsync failure"))
        }
        fn counting_sync(d: &Path) -> io::Result<()> {
            SYNCS.fetch_add(1, Ordering::SeqCst);
            sync_dir(d)
        }
        let dir = tmp("dir-sync");
        let t = 1_795_262_400_000;
        let mut a = DirArchive::open(&dir, 0, DEFAULT_SEGMENT_BYTES).unwrap();
        a.io = IoHooks {
            sync_dir: failing_sync,
            ..IoHooks::default()
        };
        assert!(a.append(&[r#"{"instanceKey":1}"#.to_string()], t).is_err());
        assert!(a.dir_sync_pending);
        // The retry sees the segment already present, yet must still sync.
        a.io = IoHooks {
            sync_dir: counting_sync,
            ..IoHooks::default()
        };
        a.append(&[r#"{"instanceKey":1}"#.to_string()], t).unwrap();
        assert!(SYNCS.load(Ordering::SeqCst) >= 1);
        assert!(!a.dir_sync_pending);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn a_failed_sync_after_the_manifest_write_still_counts_the_records() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static CALLS: AtomicUsize = AtomicUsize::new(0);
        // Succeeds for the segment's dir sync, fails the one after the
        // manifest is created.
        fn second_fails(d: &Path) -> io::Result<()> {
            if CALLS.fetch_add(1, Ordering::SeqCst) == 1 {
                return Err(io::Error::other("injected dir fsync failure"));
            }
            sync_dir(d)
        }
        let dir = tmp("dir-sync-after-manifest");
        let t = 1_795_262_400_000;
        let mut a = DirArchive::open(&dir, 0, DEFAULT_SEGMENT_BYTES).unwrap();
        a.io = IoHooks {
            sync_dir: second_fails,
            ..IoHooks::default()
        };
        let rec = [r#"{"instanceKey":1}"#.to_string()];
        assert!(a.append(&rec, t).is_err());
        assert_eq!(CALLS.load(Ordering::SeqCst), 2, "manifest sync must fail");
        a.append(&rec, t).unwrap();
        let seg = dir.join("history-p0-20261121-0000.ndjson.gz");
        assert_eq!(gunzip_all(&seg).lines().count(), 2);
        // Both durable acknowledgements are counted, so sealing verifies.
        assert_eq!(a.acked.get(&seg).copied(), Some(2));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn open_creates_nested_archive_directories() {
        let root = tmp("nested");
        let dir = root.join("a").join("b").join("c");
        DirArchive::open(&dir, 0, DEFAULT_SEGMENT_BYTES).unwrap();
        assert!(dir.is_dir());
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn a_second_writer_on_the_same_shard_fails_fast_naming_the_holder() {
        let dir = tmp("lock");
        let held = DirArchive::open(&dir, 0, DEFAULT_SEGMENT_BYTES).unwrap();
        // flock is per open file description, so a second open in this
        // process conflicts exactly as a second process would.
        let err = DirArchive::open(&dir, 0, DEFAULT_SEGMENT_BYTES)
            .err()
            .expect("second writer must be refused");
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);
        let msg = err.to_string();
        assert!(
            msg.contains(&format!("pid {}", std::process::id())),
            "{msg}"
        );
        // Another partition's shard is independent.
        DirArchive::open(&dir, 1, DEFAULT_SEGMENT_BYTES).unwrap();
        drop(held);
        DirArchive::open(&dir, 0, DEFAULT_SEGMENT_BYTES).unwrap();
        std::fs::remove_dir_all(&dir).ok();
    }

    // The cross-process lock test lives in its own test binary
    // (`tests/archive_lock_process.rs`): a child spawned from this binary
    // would inherit every other test's `.lock-p*` flock fd until it execs,
    // making any concurrent drop-then-reopen test fail spuriously.

    #[test]
    fn manifest_tail_repair_scans_backward_across_chunks() {
        // #1781: the repair seeks from EOF in bounded chunks; cover a clean
        // tail, a torn tail longer than one chunk, and no newline at all.
        let dir = tmp("tailscan");
        let p = dir.join("m.ndjson");
        let line = format!("{}\n", "x".repeat(100));
        let body = line.repeat(300); // > 8 KiB
        let cases: [(String, u64); 4] = [
            (body.clone(), body.len() as u64),
            (format!("{body}{}", "t".repeat(20_000)), body.len() as u64),
            ("t".repeat(20_000), 0),
            (String::new(), 0),
        ];
        for (content, want) in cases {
            std::fs::write(&p, &content).unwrap();
            repair_manifest_tail(&p).unwrap();
            assert_eq!(std::fs::metadata(&p).unwrap().len(), want);
        }
        repair_manifest_tail(&dir.join("absent")).unwrap();
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn restart_after_a_torn_tail_keeps_new_batches_readable() {
        let dir = tmp("torn");
        let t = 1_795_262_400_000;
        {
            let mut a = DirArchive::open(&dir, 0, DEFAULT_SEGMENT_BYTES).unwrap();
            a.append(&[r#"{"instanceKey":1}"#.to_string()], t).unwrap();
        }
        // Simulate a crash mid-append: a torn gzip member and manifest line.
        let seg0 = dir.join("history-p0-20261121-0000.ndjson.gz");
        let manifest = dir.join("manifest-p0.ndjson");
        let mut f = OpenOptions::new().append(true).open(&seg0).unwrap();
        f.write_all(&[0x1f, 0x8b, 0x08, 0x00]).unwrap();
        let mut m = OpenOptions::new().append(true).open(&manifest).unwrap();
        m.write_all(br#"{"file":"hist"#).unwrap();
        drop((f, m));

        let mut b = DirArchive::open(&dir, 0, DEFAULT_SEGMENT_BYTES).unwrap();
        b.append(&[r#"{"instanceKey":2}"#.to_string()], t).unwrap();
        // The new batch went to a fresh, fully decodable segment.
        let seg1 = dir.join("history-p0-20261121-0001.ndjson.gz");
        let keys: Vec<u64> = gunzip_all(&seg1)
            .lines()
            .map(|l| instance_key_of(l).unwrap())
            .collect();
        assert_eq!(keys, vec![2]);
        // The torn manifest line was dropped; every line parses.
        let lines: Vec<serde_json::Value> = std::fs::read_to_string(&manifest)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[1]["file"], "history-p0-20261121-0001.ndjson.gz");
        std::fs::remove_dir_all(&dir).ok();
    }

    /// One-shot HTTP server answering `status_line`; returns the raw request.
    fn one_shot_http(
        status_line: &'static str,
    ) -> (std::net::SocketAddr, std::sync::mpsc::Receiver<String>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            // An exporter that does not reserve epochs (#3507): only the
            // batch request is reported.
            let (all_tx, all_rx) = std::sync::mpsc::channel();
            scripted(
                &listener,
                &[("HTTP/1.1 404 Not Found", ""), (status_line, "")],
                &all_tx,
            );
            drop(all_tx);
            for req in all_rx.iter().skip(1) {
                let _ = tx.send(req);
            }
        });
        (addr, rx)
    }

    /// Read one whole HTTP/1.1 request: the head up to `\r\n\r\n`, then
    /// `content-length` body bytes (or a chunked body up to its last chunk).
    /// Framed, never timer-based (#4296): answering after a read timeout
    /// while request bytes are still in flight makes the kernel RST the
    /// connection, and the client sees `ConnectionReset`. The long timeout
    /// only stops a broken client from hanging the test forever.
    fn read_http_request(sock: &mut std::net::TcpStream) -> Vec<u8> {
        use std::io::Read;
        let _ = sock.set_read_timeout(Some(std::time::Duration::from_secs(60)));
        let mut req = Vec::new();
        let mut buf = [0u8; 4096];
        loop {
            if let Some(head_end) = req.windows(4).position(|w| w == b"\r\n\r\n") {
                let body_start = head_end + 4;
                let head = String::from_utf8_lossy(&req[..head_end]).to_ascii_lowercase();
                let mut content_length = None;
                let mut chunked = false;
                for line in head.split("\r\n") {
                    if let Some(v) = line.strip_prefix("content-length:") {
                        content_length = v.trim().parse::<usize>().ok();
                    }
                    if line.starts_with("transfer-encoding:") && line.contains("chunked") {
                        chunked = true;
                    }
                }
                let body = &req[body_start..];
                let done = if chunked {
                    chunked_body_complete(body)
                } else {
                    body.len() >= content_length.unwrap_or(0)
                };
                if done {
                    return req;
                }
            }
            match sock.read(&mut buf) {
                Ok(0) | Err(_) => return req,
                Ok(n) => req.extend_from_slice(&buf[..n]),
            }
        }
    }

    /// Whether `body` holds a whole chunked body: every chunk's declared
    /// payload, then the zero-size last chunk and its (possibly empty)
    /// trailers. Walks the framing, so bytes that merely look like a
    /// terminator inside an incomplete chunk payload never end the read.
    fn chunked_body_complete(body: &[u8]) -> bool {
        let mut pos = 0;
        loop {
            let Some(rest) = body.get(pos..) else {
                return false;
            };
            let Some(eol) = rest.windows(2).position(|w| w == b"\r\n") else {
                return false;
            };
            let line = String::from_utf8_lossy(&rest[..eol]);
            let hex = line.split(';').next().unwrap_or("").trim();
            let Ok(size) = usize::from_str_radix(hex, 16) else {
                // Malformed framing: stop reading; the test fails on content.
                return true;
            };
            pos += eol + 2;
            if size == 0 {
                // Trailers end at an empty line.
                let tail = body.get(pos..).unwrap_or_default();
                return tail.starts_with(b"\r\n") || tail.windows(4).any(|w| w == b"\r\n\r\n");
            }
            pos += size + 2;
            if body.len() < pos {
                return false;
            }
        }
    }

    /// #4296: a chunk payload that arrives in pieces is read whole, even
    /// when a piece ends in bytes that look like the last chunk.
    #[test]
    fn chunked_body_complete_follows_chunk_framing() {
        assert!(!chunked_body_complete(b"10\r\n\r\n"));
        assert!(!chunked_body_complete(b"10\r\n0\r\n\r\n"));
        assert!(!chunked_body_complete(b"5\r\nhello\r\n"));
        assert!(!chunked_body_complete(b"5\r\nhello\r\n0\r\n"));
        assert!(chunked_body_complete(b"5\r\nhello\r\n0\r\n\r\n"));
        assert!(chunked_body_complete(b"3;x=y\r\nabc\r\n0\r\nT: v\r\n\r\n"));
        assert!(!chunked_body_complete(b"3\r\nabc\r\n0\r\nT: v\r\n"));
        assert!(chunked_body_complete(
            b"10\r\n0\r\n\r\n0123456789a\r\n0\r\n\r\n"
        ));
    }

    /// #4296: a fragmented chunked request is read up to its last chunk.
    #[test]
    fn read_http_request_waits_for_fragmented_chunks() {
        use std::io::Write as _;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let client = std::thread::spawn(move || {
            let mut c = std::net::TcpStream::connect(addr).unwrap();
            c.write_all(b"POST /x HTTP/1.1\r\ntransfer-encoding: chunked\r\n\r\n10\r\n\r\n")
                .unwrap();
            std::thread::sleep(std::time::Duration::from_millis(300));
            c.write_all(b"0123456789ab\r\n\r\n0\r\n\r\n").unwrap();
            c
        });
        let (mut sock, _) = listener.accept().unwrap();
        let req = read_http_request(&mut sock);
        assert!(String::from_utf8_lossy(&req).ends_with("0123456789ab\r\n\r\n0\r\n\r\n"));
        drop(client.join().unwrap());
    }

    /// #4296: a request whose body arrives long after its head (a starved
    /// client) is read whole, not cut off by a timer.
    #[test]
    fn read_http_request_waits_for_a_late_body() {
        use std::io::Write as _;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let client = std::thread::spawn(move || {
            let mut c = std::net::TcpStream::connect(addr).unwrap();
            c.write_all(b"POST /x HTTP/1.1\r\ncontent-length: 5\r\n\r\n")
                .unwrap();
            std::thread::sleep(std::time::Duration::from_millis(600));
            c.write_all(b"hello").unwrap();
            c
        });
        let (mut sock, _) = listener.accept().unwrap();
        let req = read_http_request(&mut sock);
        assert!(String::from_utf8_lossy(&req).ends_with("\r\n\r\nhello"));
        drop(client.join().unwrap());
    }

    /// Serves one connection per `(status_line, body)`, in order; an epoch
    /// reservation that is not scripted first (`404` scripted for it) is
    /// skipped. Sends each raw request on `tx`.
    fn scripted(
        listener: &std::net::TcpListener,
        script: &[(&str, &str)],
        tx: &std::sync::mpsc::Sender<String>,
    ) {
        for (status_line, body) in script {
            let Ok((mut sock, _)) = listener.accept() else {
                return;
            };
            let req = read_http_request(&mut sock);
            // Record the request BEFORE answering it (#3974): the client's
            // test reads `rx.try_iter()` as soon as its last response
            // arrives, so a send after the write races that read and can
            // miss the final request.
            let _ = tx.send(String::from_utf8_lossy(&req).into_owned());
            let _ = sock.write_all(
                format!(
                    "{status_line}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            );
        }
    }

    /// #3507: the writer reserves an epoch at the exporter (floor: its newest
    /// local generation) before its first request, issues its generations in
    /// it, and reserves again after a 409 (it may have been fenced).
    #[test]
    fn exporter_archive_issues_generations_in_an_exporter_reserved_epoch() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            scripted(
                &listener,
                &[
                    ("HTTP/1.1 200 OK", "7"),
                    ("HTTP/1.1 204 No Content", ""),
                    (
                        "HTTP/1.1 409 Conflict\r\nx-nano-archive-generation: 9.0",
                        "",
                    ),
                    ("HTTP/1.1 200 OK", "11"),
                    ("HTTP/1.1 204 No Content", ""),
                    ("HTTP/1.1 200 OK", "3"),
                ],
                &tx,
            );
        });
        let mut a = ExporterArchive::new(
            format!("http://{addr}/archive"),
            None,
            4,
            std::time::Duration::from_secs(5),
            gens("reserve"),
        )
        .unwrap()
        .with_owner_check(Box::new(|| true));
        let line = [r#"{"instanceKey":1}"#.to_string()];
        a.append(&line, 0).unwrap();
        let reserve = rx.recv().unwrap().to_ascii_lowercase();
        assert!(reserve.starts_with("post /archive/epoch"), "{reserve}");
        assert!(reserve.contains("x-nano-partition: 4"), "{reserve}");
        assert!(
            reserve.contains("x-nano-archive-generation: 1.0"),
            "{reserve}"
        );
        let post = rx.recv().unwrap().to_ascii_lowercase();
        assert!(post.contains("x-nano-archive-generation: 7.1"), "{post}");
        assert!(a.append(&line, 0).is_err());
        assert!(
            rx.recv()
                .unwrap()
                .to_ascii_lowercase()
                .contains("generation: 7.2")
        );
        a.append(&line, 0).unwrap();
        let again = rx.recv().unwrap().to_ascii_lowercase();
        assert!(again.starts_with("post /archive/epoch"), "{again}");
        // The 409 moved the local epoch past 9.0, the floor of the reservation.
        assert!(again.contains("x-nano-archive-generation: 10.0"), "{again}");
        assert!(
            rx.recv()
                .unwrap()
                .to_ascii_lowercase()
                .contains("generation: 11.1")
        );
        // A reservation not newer than the local epoch fails closed.
        a.fence = Fence::Unreserved;
        assert!(a.append(&line, 0).is_err());
        assert_eq!(a.generations.current().epoch, 11);
    }

    /// #3621: each reservation hands the exporter's fenced manifest entry
    /// count to the boundary sink; a malformed or missing count is not
    /// reported (deletion coverage stays pending).
    #[test]
    fn a_reservation_reports_the_fenced_manifest_entry_count() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, _rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            scripted(
                &listener,
                &[
                    (
                        "HTTP/1.1 200 OK\r\nx-nano-archive-manifest-entries: 42",
                        "7",
                    ),
                    (
                        "HTTP/1.1 409 Conflict\r\nx-nano-archive-generation: 9.0",
                        "",
                    ),
                    (
                        "HTTP/1.1 200 OK\r\nx-nano-archive-manifest-entries: bad",
                        "11",
                    ),
                    (
                        "HTTP/1.1 409 Conflict\r\nx-nano-archive-generation: 12.0",
                        "",
                    ),
                    ("HTTP/1.1 200 OK", "14"),
                    ("HTTP/1.1 204 No Content", ""),
                ],
                &tx,
            );
        });
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = std::sync::Arc::clone(&seen);
        let mut a = ExporterArchive::new(
            format!("http://{addr}/archive"),
            None,
            4,
            std::time::Duration::from_secs(5),
            gens("boundary"),
        )
        .unwrap()
        .with_owner_check(Box::new(|| true))
        .with_boundary_sink(Box::new(move |n| {
            sink.lock().unwrap().push(n);
            true
        }));
        let line = [r#"{"instanceKey":1}"#.to_string()];
        assert!(a.append(&line, 0).is_err());
        assert!(a.append(&line, 0).is_err());
        a.append(&line, 0).unwrap();
        assert_eq!(*seen.lock().unwrap(), vec![42]);
    }

    /// #3621: an exporter upgraded under a running node (first no count,
    /// then epochs without a count, then a count) is retried for the
    /// boundary independently of writer fencing, and once a count arrives
    /// no further re-reservation happens.
    #[test]
    fn an_exporter_upgrade_without_a_node_restart_obtains_the_boundary() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            scripted(
                &listener,
                &[
                    ("HTTP/1.1 501 Not Implemented", ""),
                    ("HTTP/1.1 204 No Content", ""),
                    ("HTTP/1.1 200 OK", "7"),
                    ("HTTP/1.1 204 No Content", ""),
                    ("HTTP/1.1 200 OK\r\nx-nano-archive-manifest-entries: 5", "9"),
                    ("HTTP/1.1 204 No Content", ""),
                    ("HTTP/1.1 204 No Content", ""),
                ],
                &tx,
            );
        });
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = std::sync::Arc::clone(&seen);
        let mut a = ExporterArchive::new(
            format!("http://{addr}/archive"),
            None,
            4,
            std::time::Duration::from_secs(5),
            gens("upgrade"),
        )
        .unwrap()
        .with_owner_check(Box::new(|| true))
        .with_boundary_sink(Box::new(move |n| {
            sink.lock().unwrap().push(n);
            true
        }))
        .with_boundary_retry_interval(std::time::Duration::ZERO);
        let line = [r#"{"instanceKey":1}"#.to_string()];
        for _ in 0..4 {
            a.append(&line, 0).unwrap();
        }
        assert_eq!(*seen.lock().unwrap(), vec![5]);
        assert_eq!(a.fence, Fence::Reserved);
        let paths: Vec<String> = rx.try_iter().collect();
        assert_eq!(paths.len(), 7, "{paths:?}");
    }

    /// #3621: a sink that fails to record the boundary (a transient
    /// database error) keeps the writer retrying until a later count is
    /// recorded; once one is, no further re-reservation happens.
    #[test]
    fn a_failed_boundary_recording_is_retried() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            scripted(
                &listener,
                &[
                    ("HTTP/1.1 200 OK\r\nx-nano-archive-manifest-entries: 3", "7"),
                    ("HTTP/1.1 204 No Content", ""),
                    ("HTTP/1.1 200 OK\r\nx-nano-archive-manifest-entries: 4", "8"),
                    ("HTTP/1.1 204 No Content", ""),
                    ("HTTP/1.1 204 No Content", ""),
                ],
                &tx,
            );
        });
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = std::sync::Arc::clone(&seen);
        let mut a = ExporterArchive::new(
            format!("http://{addr}/archive"),
            None,
            4,
            std::time::Duration::from_secs(5),
            gens("retry-record"),
        )
        .unwrap()
        .with_owner_check(Box::new(|| true))
        .with_boundary_sink(Box::new(move |n| {
            let mut seen = sink.lock().unwrap();
            seen.push(n);
            seen.len() > 1
        }))
        .with_boundary_retry_interval(std::time::Duration::ZERO);
        let line = [r#"{"instanceKey":1}"#.to_string()];
        for _ in 0..3 {
            a.append(&line, 0).unwrap();
        }
        assert_eq!(*seen.lock().unwrap(), vec![3, 4]);
        let paths: Vec<String> = rx.try_iter().collect();
        assert_eq!(paths.len(), 5, "{paths:?}");
    }

    /// #3840: an idle tick on a non-owner (a follower) neither reserves nor
    /// fences, so the shard retries its boundary once it becomes leader.
    #[test]
    fn an_idle_follower_tick_does_not_fence_the_writer() {
        let owned = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let check = std::sync::Arc::clone(&owned);
        let mut a = ExporterArchive::new(
            "http://127.0.0.1:9/archive".to_string(),
            None,
            4,
            std::time::Duration::from_secs(1),
            gens("idle-follower"),
        )
        .unwrap()
        .with_owner_check(Box::new(move || {
            check.load(std::sync::atomic::Ordering::SeqCst)
        }))
        .with_boundary_sink(Box::new(|_| true))
        .with_boundary_retry_interval(std::time::Duration::ZERO);
        a.retry_pending_boundary();
        assert!(
            a.fence != Fence::Fenced,
            "a follower tick fenced the writer"
        );
        assert!(a.boundary_pending());
    }

    /// #3840: a sink that fails once and is followed by no further appends
    /// still settles the boundary: the idle worker retries it.
    #[test]
    fn a_failed_boundary_settles_without_further_appends() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            scripted(
                &listener,
                &[
                    ("HTTP/1.1 200 OK\r\nx-nano-archive-manifest-entries: 3", "7"),
                    ("HTTP/1.1 204 No Content", ""),
                    ("HTTP/1.1 200 OK\r\nx-nano-archive-manifest-entries: 4", "8"),
                ],
                &tx,
            );
            // Keep accepting and counting, so a re-reservation after the
            // boundary settled is observed rather than refused.
            while let Ok((mut sock, _)) = listener.accept() {
                // Count before answering, as `scripted` does (#3974).
                let _ = tx.send(String::new());
                let _ = sock.write_all(
                    b"HTTP/1.1 204 No Content\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                );
            }
        });
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = std::sync::Arc::clone(&seen);
        let a = ExporterArchive::new(
            format!("http://{addr}/archive"),
            None,
            4,
            std::time::Duration::from_secs(5),
            gens("idle-retry"),
        )
        .unwrap()
        .with_owner_check(Box::new(|| true))
        .with_boundary_sink(Box::new(move |n| {
            let mut seen = sink.lock().unwrap();
            seen.push(n);
            seen.len() > 1
        }))
        // A 1 s retry interval (not zero) makes the request order independent
        // of whether the first idle tick or the append reserves first: either
        // way the second reservation waits for the interval, after the post.
        .with_boundary_retry_interval(std::time::Duration::from_secs(1));
        let mut b = BoundedArchive::exporter_ticking(
            a,
            std::time::Duration::from_secs(5),
            || 0,
            std::time::Duration::from_millis(10),
        )
        .unwrap();
        b.append(&[r#"{"instanceKey":1}"#.to_string()]).unwrap();
        // No further append: the idle tick re-reserves and records 4.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while seen.lock().unwrap().len() < 2 {
            assert!(
                std::time::Instant::now() < deadline,
                "boundary never settled"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert_eq!(*seen.lock().unwrap(), vec![3, 4]);
        // Settled: no further re-reservation, even past a retry interval.
        std::thread::sleep(std::time::Duration::from_millis(1500));
        assert_eq!(rx.try_iter().count(), 3);
    }

    /// #3507: an old owner fenced by a 409 that has since lost leadership
    /// reserves no new epoch and writes nothing; once ownership is
    /// re-confirmed it reserves again.
    #[test]
    fn a_fenced_writer_that_lost_ownership_reserves_no_epoch_and_writes_nothing() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            scripted(
                &listener,
                &[
                    ("HTTP/1.1 200 OK", "7"),
                    (
                        "HTTP/1.1 409 Conflict\r\nx-nano-archive-generation: 9.0",
                        "",
                    ),
                    ("HTTP/1.1 200 OK", "11"),
                    ("HTTP/1.1 204 No Content", ""),
                ],
                &tx,
            );
        });
        let leader = std::sync::Arc::new(AtomicBool::new(true));
        let checks = std::sync::Arc::new(AtomicUsize::new(0));
        let (l, c) = (leader.clone(), checks.clone());
        let mut a = ExporterArchive::new(
            format!("http://{addr}/archive"),
            None,
            2,
            std::time::Duration::from_secs(5),
            gens("fenced-owner"),
        )
        .unwrap()
        .with_owner_check(Box::new(move || {
            c.fetch_add(1, Ordering::SeqCst);
            l.load(Ordering::SeqCst)
        }));
        let line = [r#"{"instanceKey":1}"#.to_string()];
        // The new owner reserved and wrote: the old owner's batch gets 409.
        let err = a.append(&line, 0).unwrap_err();
        assert!(
            err.get_ref()
                .is_some_and(|e| e.is::<ArchiveGenerationSuperseded>()),
            "{err}"
        );
        assert!(
            rx.recv()
                .unwrap()
                .to_ascii_lowercase()
                .starts_with("post /archive/epoch")
        );
        assert!(
            rx.recv()
                .unwrap()
                .to_ascii_lowercase()
                .starts_with("post /archive ")
        );
        assert_eq!(a.fence, Fence::Fenced);
        // The first reservation checked ownership before and after.
        assert_eq!(checks.swap(0, Ordering::SeqCst), 2);
        // It loses leadership: every retry is refused locally.
        leader.store(false, Ordering::SeqCst);
        for _ in 0..3 {
            let err = a.append(&line, 0).unwrap_err();
            assert!(
                err.get_ref().is_some_and(|e| e.is::<ArchiveFenced>()),
                "{err}"
            );
        }
        assert_eq!(checks.load(Ordering::SeqCst), 3);
        assert!(
            rx.recv_timeout(std::time::Duration::from_millis(500))
                .is_err(),
            "a deposed owner must neither reserve an epoch nor write"
        );
        assert_eq!(a.fence, Fence::Fenced);
        // Ownership re-confirmed: it reserves a newer epoch, then writes.
        leader.store(true, Ordering::SeqCst);
        a.append(&line, 0).unwrap();
        let again = rx.recv().unwrap().to_ascii_lowercase();
        assert!(again.starts_with("post /archive/epoch"), "{again}");
        assert!(rx.recv().unwrap().contains("generation: 11.1"));
    }

    /// #3507: a fenced writer whose re-reservation fails (after ownership
    /// was confirmed) stays fenced, so a later retry after losing
    /// leadership re-runs the owner check and reserves nothing. Covers every
    /// failure path out of the reservation: a non-success status and a
    /// malformed epoch body.
    #[test]
    fn a_fenced_writer_whose_reservation_fails_stays_fenced() {
        for failure in [
            ("HTTP/1.1 503 Service Unavailable", ""),
            ("HTTP/1.1 200 OK", "not-an-epoch"),
        ] {
            use std::sync::atomic::{AtomicBool, Ordering};
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let (tx, rx) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                scripted(
                    &listener,
                    &[
                        ("HTTP/1.1 200 OK", "7"),
                        (
                            "HTTP/1.1 409 Conflict\r\nx-nano-archive-generation: 9.0",
                            "",
                        ),
                        failure,
                    ],
                    &tx,
                );
            });
            let leader = std::sync::Arc::new(AtomicBool::new(true));
            let l = leader.clone();
            let mut a = ExporterArchive::new(
                format!("http://{addr}/archive"),
                None,
                2,
                std::time::Duration::from_secs(5),
                gens("fenced-reserve-fail"),
            )
            .unwrap()
            .with_owner_check(Box::new(move || l.load(Ordering::SeqCst)));
            let line = [r#"{"instanceKey":1}"#.to_string()];
            assert!(a.append(&line, 0).is_err());
            assert_eq!(a.fence, Fence::Fenced);
            // Ownership confirmed, but the reservation itself fails.
            assert!(a.append(&line, 0).is_err());
            assert_eq!(a.fence, Fence::Fenced, "{failure:?}");
            for _ in 0..3 {
                assert!(rx.recv().is_ok());
            }
            // Leadership lost: the retry is refused locally, nothing sent.
            leader.store(false, Ordering::SeqCst);
            let err = a.append(&line, 0).unwrap_err();
            assert!(
                err.get_ref().is_some_and(|e| e.is::<ArchiveFenced>()),
                "{err}"
            );
            assert!(
                rx.recv_timeout(std::time::Duration::from_millis(300))
                    .is_err(),
                "a deposed owner must not reserve after a failed reservation"
            );
        }
    }

    /// #3507: a 409 whose observed epoch cannot be persisted (here: the
    /// epoch is exhausted) still fences the writer, so a retry after losing
    /// leadership is refused locally and sends nothing.
    #[test]
    fn a_conflict_whose_epoch_persist_fails_still_fences() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let conflict = format!(
            "HTTP/1.1 409 Conflict\r\nx-nano-archive-generation: {}.0",
            u64::MAX
        );
        std::thread::spawn(move || {
            scripted(
                &listener,
                &[("HTTP/1.1 200 OK", "7"), (conflict.as_str(), "")],
                &tx,
            );
        });
        let leader = std::sync::Arc::new(AtomicBool::new(true));
        let l = leader.clone();
        let mut a = ExporterArchive::new(
            format!("http://{addr}/archive"),
            None,
            0,
            std::time::Duration::from_secs(5),
            gens("conflict-persist-fail"),
        )
        .unwrap()
        .with_owner_check(Box::new(move || l.load(Ordering::SeqCst)));
        let line = [r#"{"instanceKey":1}"#.to_string()];
        let err = a.append(&line, 0).unwrap_err();
        assert!(err.to_string().contains("exhausted"), "{err}");
        assert_eq!(a.fence, Fence::Fenced);
        for _ in 0..2 {
            assert!(rx.recv().is_ok());
        }
        leader.store(false, Ordering::SeqCst);
        let err = a.append(&line, 0).unwrap_err();
        assert!(
            err.get_ref().is_some_and(|e| e.is::<ArchiveFenced>()),
            "{err}"
        );
        assert!(
            rx.recv_timeout(std::time::Duration::from_millis(300))
                .is_err(),
            "a deposed owner must not write after a failed epoch persist"
        );
    }

    /// #3507: without an owner check a fenced writer stays fenced.
    #[test]
    fn a_fenced_writer_without_an_owner_check_stays_fenced() {
        let (addr, _rx) = one_shot_http("HTTP/1.1 409 Conflict\r\nx-nano-archive-generation: 9.0");
        let mut a = ExporterArchive::new(
            format!("http://{addr}/archive"),
            None,
            0,
            std::time::Duration::from_secs(5),
            gens("fenced-no-check"),
        )
        .unwrap();
        let line = [r#"{"instanceKey":1}"#.to_string()];
        assert!(a.append(&line, 0).is_err());
        let err = a.append(&line, 0).unwrap_err();
        assert!(
            err.get_ref().is_some_and(|e| e.is::<ArchiveFenced>()),
            "{err}"
        );
    }

    /// #3507: an unexpected reservation failure sends nothing.
    #[test]
    fn a_failed_epoch_reservation_sends_no_batch() {
        let (addr, rx) = {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let (tx, rx) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                scripted(&listener, &[("HTTP/1.1 503 Service Unavailable", "")], &tx);
            });
            (addr, rx)
        };
        let mut a = ExporterArchive::new(
            format!("http://{addr}/archive"),
            None,
            0,
            std::time::Duration::from_secs(5),
            gens("reserve-fail"),
        )
        .unwrap();
        assert!(a.append(&[r#"{"instanceKey":1}"#.to_string()], 0).is_err());
        assert!(
            rx.recv()
                .unwrap()
                .to_ascii_lowercase()
                .starts_with("post /archive/epoch")
        );
        assert_eq!(a.fence, Fence::Unreserved);
    }

    /// #3507: an unreserved writer that is not the owner (a restarted or
    /// first-use follower) reserves no epoch and sends nothing.
    #[test]
    fn an_unreserved_writer_that_is_not_the_owner_reserves_nothing() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            scripted(&listener, &[("HTTP/1.1 200 OK", "7")], &tx);
        });
        let mut a = ExporterArchive::new(
            format!("http://{addr}/archive"),
            None,
            1,
            std::time::Duration::from_secs(5),
            gens("unreserved-follower"),
        )
        .unwrap()
        .with_owner_check(Box::new(|| false));
        let err = a
            .append(&[r#"{"instanceKey":1}"#.to_string()], 0)
            .unwrap_err();
        assert!(
            err.get_ref().is_some_and(|e| e.is::<ArchiveFenced>()),
            "{err}"
        );
        assert_eq!(a.fence, Fence::Unreserved);
        assert!(
            rx.recv_timeout(std::time::Duration::from_millis(300))
                .is_err(),
            "a non-owner must not reserve an epoch"
        );
    }

    /// #3507: leadership lost while the reservation is in flight: the writer
    /// is fenced and sends no batch, for a reserved epoch and for the
    /// compatibility fallback alike.
    #[test]
    fn ownership_lost_during_reservation_sends_no_batch() {
        for (answer, tag) in [
            (("HTTP/1.1 200 OK", "7"), "lost-mid-reserve"),
            (("HTTP/1.1 404 Not Found", ""), "lost-mid-fallback"),
        ] {
            use std::sync::atomic::{AtomicUsize, Ordering};
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let (tx, rx) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                scripted(&listener, &[answer, ("HTTP/1.1 204 No Content", "")], &tx);
            });
            let calls = std::sync::Arc::new(AtomicUsize::new(0));
            let c = calls.clone();
            let mut a = ExporterArchive::new(
                format!("http://{addr}/archive"),
                None,
                1,
                std::time::Duration::from_secs(5),
                gens(tag),
            )
            .unwrap()
            // Owner before the reservation, deposed once it returns.
            .with_owner_check(Box::new(move || c.fetch_add(1, Ordering::SeqCst) == 0));
            let err = a
                .append(&[r#"{"instanceKey":1}"#.to_string()], 0)
                .unwrap_err();
            assert!(
                err.get_ref().is_some_and(|e| e.is::<ArchiveFenced>()),
                "{tag}: {err}"
            );
            assert_eq!(a.fence, Fence::Fenced, "{tag}");
            assert!(
                rx.recv()
                    .unwrap()
                    .to_ascii_lowercase()
                    .starts_with("post /archive/epoch")
            );
            assert!(
                rx.recv_timeout(std::time::Duration::from_millis(300))
                    .is_err(),
                "{tag}: no batch after ownership was lost"
            );
        }
    }

    fn gens(tag: &str) -> GenerationSource {
        GenerationSource::open(&tmp(tag).join("epoch")).unwrap()
    }

    /// #2678: generations strictly increase within a run, across a reopen
    /// (the epoch is durable and bumped before use), and past one the
    /// exporter reports; a malformed epoch file fails closed.
    #[test]
    fn generation_source_never_reissues_a_generation() {
        let path = tmp("gen").join("epoch");
        let mut g = GenerationSource::open(&path).unwrap();
        let a = g.issue().unwrap();
        let b = g.issue().unwrap();
        assert!(b > a);
        drop(g);
        let mut g = GenerationSource::open(&path).unwrap();
        let c = g.issue().unwrap();
        assert!(c > b && c.epoch > b.epoch, "{c} after {b}");
        let seen = ArchiveGeneration { epoch: 40, seq: 7 };
        g.advance_past(seen).unwrap();
        let d = g.issue().unwrap();
        assert!(d > seen, "{d}");
        // An older report never moves the epoch back.
        g.advance_past(a).unwrap();
        assert!(g.issue().unwrap() > d);
        drop(g);
        assert!(GenerationSource::open(&path).unwrap().issue().unwrap() > d);
        std::fs::write(&path, "garbage").unwrap();
        assert!(GenerationSource::open(&path).is_err());
    }

    #[test]
    fn archive_generation_round_trips_and_rejects_malformed() {
        let g = ArchiveGeneration { epoch: 3, seq: 9 };
        assert_eq!(g.to_string().parse::<ArchiveGeneration>(), Ok(g));
        for bad in ["", "3", "3.", ".9", "3.9.1", "-3.9", "+3.9", "3. 9", "a.b"] {
            assert!(bad.parse::<ArchiveGeneration>().is_err(), "{bad:?}");
        }
        assert!(ArchiveGeneration { epoch: 2, seq: 99 } < ArchiveGeneration { epoch: 3, seq: 1 });
    }

    /// #2678: a 409 is not an ack, and the node moves past the exporter's
    /// reported watermark, so its next attempt is newer than it.
    #[test]
    fn exporter_archive_conflict_advances_past_the_reported_generation() {
        let (addr, rx) = one_shot_http("HTTP/1.1 409 Conflict\r\nx-nano-archive-generation: 50.4");
        let mut a = ExporterArchive::new(
            format!("http://{addr}/archive"),
            None,
            0,
            std::time::Duration::from_secs(5),
            gens("conflict"),
        )
        .unwrap();
        let err = a
            .append(&[r#"{"instanceKey":1}"#.to_string()], 0)
            .unwrap_err();
        assert!(
            err.get_ref()
                .is_some_and(|e| e.is::<ArchiveGenerationSuperseded>()),
            "{err}"
        );
        let req = rx.recv().unwrap().to_ascii_lowercase();
        assert!(req.contains("x-nano-archive-generation: 1.1"), "{req}");
        assert!(a.generations.issue().unwrap() > ArchiveGeneration { epoch: 50, seq: 4 });
    }

    #[test]
    fn exporter_archive_acks_on_2xx_with_ndjson_body_and_secret() {
        let (addr, rx) = one_shot_http("HTTP/1.1 204 No Content");
        let mut a = ExporterArchive::new(
            format!("http://{addr}/archive"),
            Some("s3cret".into()),
            7,
            std::time::Duration::from_secs(5),
            gens("x1"),
        )
        .unwrap();
        a.append(
            &[
                r#"{"instanceKey":1}"#.to_string(),
                r#"{"instanceKey":2}"#.to_string(),
            ],
            1_795_262_400_123,
        )
        .unwrap();
        let req = rx.recv().unwrap();
        let lower = req.to_ascii_lowercase();
        assert!(lower.starts_with("post /archive"), "{req}");
        assert!(lower.contains("x-nano-partition: 7"), "{req}");
        // The node's archive time travels with the batch (#2678).
        assert!(
            lower.contains("x-nano-archived-at-ms: 1795262400123"),
            "{req}"
        );
        assert!(lower.contains("x-nano-exporter-secret: s3cret"), "{req}");
        // Each request carries a fresh generation (#2678).
        assert!(lower.contains("x-nano-archive-generation: 1.1"), "{req}");
        assert!(
            req.ends_with("{\"instanceKey\":1}\n{\"instanceKey\":2}\n"),
            "{req}"
        );
    }

    #[test]
    fn exporter_archive_non_2xx_is_not_an_ack() {
        let (addr, _rx) = one_shot_http("HTTP/1.1 503 Service Unavailable");
        let mut a = ExporterArchive::new(
            format!("http://{addr}/archive"),
            None,
            0,
            std::time::Duration::from_secs(5),
            gens("x2"),
        )
        .unwrap();
        assert!(a.append(&[r#"{"instanceKey":1}"#.to_string()], 0).is_err());
    }

    #[test]
    fn exporter_archive_unreachable_is_not_an_ack() {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let mut a = ExporterArchive::new(
            format!("http://127.0.0.1:{port}/archive"),
            None,
            0,
            std::time::Duration::from_secs(5),
            gens("x3"),
        )
        .unwrap();
        assert!(a.append(&[r#"{"instanceKey":1}"#.to_string()], 0).is_err());
    }

    #[test]
    fn ndjson_chunks_split_under_budget_preserving_order() {
        let lines: Vec<String> = (0..5).map(|i| format!("{{\"k\":{i}}}")).collect();
        // each line is 7 bytes + newline = 8
        let chunks = ndjson_chunks(&lines, 16);
        assert_eq!(chunks.len(), 3);
        assert!(chunks.iter().all(|c| c.len() <= 16));
        assert_eq!(
            chunks.concat(),
            lines.iter().map(|l| format!("{l}\n")).collect::<String>()
        );
        // oversized single line goes alone; empty input yields no POST
        assert_eq!(ndjson_chunks(&lines[..2], 1).len(), 2);
        assert!(ndjson_chunks(&[], 16).is_empty());
    }

    #[test]
    fn exporter_archive_splits_a_batch_over_max_body_into_acked_posts() {
        let (a1, r1) = one_shot_http("HTTP/1.1 204 No Content");
        let lines = vec![
            r#"{"instanceKey":1}"#.to_string(),
            r#"{"instanceKey":2}"#.to_string(),
        ];
        // First POST goes to a server that acks; with a budget fitting one
        // line, the second POST needs another ack and the server is gone, so
        // the batch as a whole is NOT acknowledged.
        let mut a = ExporterArchive::new(
            format!("http://{a1}/archive"),
            None,
            0,
            std::time::Duration::from_secs(5),
            gens("x4"),
        )
        .unwrap()
        .with_max_body(20);
        assert!(a.append(&lines, 0).is_err());
        let req = r1.recv().unwrap();
        assert!(req.ends_with("{\"instanceKey\":1}\n"), "{req}");
    }

    /// How long a sealer test waits for any handshake or teardown before it
    /// fails loudly instead of hanging the test binary.
    const SEAL_TEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

    /// A seal stub that announces each call on `entered` and then blocks
    /// until its [`SealGate`] opens, recording what it sealed. State is per
    /// test (no statics), so tests cannot leak a closed gate into each other.
    type SealLog = Vec<(PathBuf, Option<u64>)>;

    #[derive(Clone)]
    struct SealGate {
        open: std::sync::Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
        sealed: std::sync::Arc<std::sync::Mutex<SealLog>>,
    }

    impl SealGate {
        fn new() -> Self {
            Self {
                open: std::sync::Arc::new((
                    std::sync::Mutex::new(false),
                    std::sync::Condvar::new(),
                )),
                sealed: std::sync::Arc::default(),
            }
        }

        /// The seal function plus the receiver of its "entered" handshake.
        fn seal_fn(
            &self,
        ) -> (
            impl Fn(&Path, Option<u64>) + Send + 'static,
            std::sync::mpsc::Receiver<PathBuf>,
        ) {
            let (tx, rx) = std::sync::mpsc::channel();
            let gate = self.clone();
            let tx = std::sync::Mutex::new(tx);
            let f = move |seg: &Path, expected: Option<u64>| {
                let _ = tx
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .send(seg.to_path_buf());
                let (m, cv) = &*gate.open;
                let mut open = m.lock().unwrap_or_else(|e| e.into_inner());
                while !*open {
                    open = cv.wait(open).unwrap_or_else(|e| e.into_inner());
                }
                drop(open);
                gate.sealed
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .push((seg.to_path_buf(), expected));
            };
            (f, rx)
        }

        fn release(&self) {
            let (m, cv) = &*self.open;
            *m.lock().unwrap_or_else(|e| e.into_inner()) = true;
            cv.notify_all();
        }

        fn sealed(&self) -> Vec<(PathBuf, Option<u64>)> {
            self.sealed
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
        }
    }

    /// Drops `sealer` on a helper thread and fails loudly if teardown does
    /// not finish within [`SEAL_TEST_TIMEOUT`].
    fn drop_within(sealer: Sealer, what: &str) {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            drop(sealer);
            let _ = tx.send(());
        });
        rx.recv_timeout(SEAL_TEST_TIMEOUT)
            .unwrap_or_else(|_| panic!("{what}: sealer teardown hung"));
    }

    #[test]
    fn dropping_sealer_abandons_queued_backlog() {
        let gate = SealGate::new();
        let (seal, entered) = gate.seal_fn();
        let release = gate.clone();
        let mut sealer = SealerGuard::new(
            Sealer::spawn_with(seal, SEAL_BACKLOG_MAX_BYTES),
            move || release.release(),
        );
        let shared = std::sync::Arc::clone(&sealer.shared);
        assert!(sealer.queue(PathBuf::from("seg-head"), None));
        // Barrier: the worker is inside the first seal.
        entered
            .recv_timeout(SEAL_TEST_TIMEOUT)
            .expect("worker never entered the first seal");
        for i in 0..200 {
            assert!(sealer.queue(PathBuf::from(format!("seg-{i}")), None));
        }
        // Exercise the production `Sealer::drop`, bounded by a timeout below.
        let raw = sealer.take();
        let (tx, done) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            drop(raw);
            let _ = tx.send(());
        });
        // Barrier: drop has requested the stop (it notifies after setting it).
        let mut q = shared.lock();
        let deadline = std::time::Instant::now() + SEAL_TEST_TIMEOUT;
        while !q.stop {
            let left = deadline
                .checked_duration_since(std::time::Instant::now())
                .expect("drop never requested a stop");
            q = shared
                .changed
                .wait_timeout(q, left)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
        drop(q);
        gate.release();
        done.recv_timeout(SEAL_TEST_TIMEOUT)
            .expect("drop did not join after the seal in progress");
        // Only the seal in progress ran; the queued backlog was abandoned.
        assert_eq!(gate.sealed(), vec![(PathBuf::from("seg-head"), None)]);
    }

    /// Owns a test [`Sealer`] whose seal may stall, so teardown cannot hang
    /// after a failed assertion (#3259): on drop — including an unwinding
    /// panic — it runs `release` to unblock the stalled seal, signals shutdown
    /// and joins with a bounded timeout (detaching a thread that never exits).
    /// [`SealerGuard::take`] hands the sealer to a test that exercises the
    /// production drop/flush itself (bounded by its own timeout); the guard
    /// still runs `release` when it drops.
    struct SealerGuard {
        sealer: Option<Sealer>,
        release: Box<dyn Fn() + Send>,
    }

    const SEALER_TEARDOWN: std::time::Duration = std::time::Duration::from_secs(2);

    impl SealerGuard {
        fn new(sealer: Sealer, release: impl Fn() + Send + 'static) -> Self {
            Self {
                sealer: Some(sealer),
                release: Box::new(release),
            }
        }

        fn take(&mut self) -> Sealer {
            self.sealer.take().expect("sealer already taken")
        }
    }

    impl std::ops::Deref for SealerGuard {
        type Target = Sealer;
        fn deref(&self) -> &Sealer {
            self.sealer.as_ref().expect("sealer already taken")
        }
    }

    impl Drop for SealerGuard {
        fn drop(&mut self) {
            (self.release)();
            let Some(sealer) = self.sealer.as_mut() else {
                return;
            };
            let exited = sealer.shutdown_within(SEALER_TEARDOWN);
            if !exited && !std::thread::panicking() {
                panic!("sealer thread did not exit within {SEALER_TEARDOWN:?}");
            }
        }
    }

    static NEVER: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

    /// A seal that never returns (nothing ever releases it).
    fn wedged_seal(_: &Path, _: Option<u64>) {
        while !NEVER.load(std::sync::atomic::Ordering::SeqCst) {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }

    /// A failed assertion while the seal is wedged fails the test promptly:
    /// the guard's bounded teardown neither hangs on the join nor masks the
    /// original panic (#3259).
    #[test]
    fn failed_assertion_with_wedged_sealer_fails_fast() {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let res = std::panic::catch_unwind(|| {
                let sealer = SealerGuard::new(
                    Sealer::spawn_with(wedged_seal, SEAL_BACKLOG_MAX_BYTES),
                    || {},
                );
                assert!(sealer.queue(PathBuf::from("seg-wedged"), None));
                while sealer.backlog().0 != 0 {
                    std::thread::yield_now();
                }
                panic!("deliberate assertion failure");
            });
            let msg = res.err().and_then(|p| {
                p.downcast_ref::<&str>()
                    .map(|s| s.to_string())
                    .or_else(|| p.downcast_ref::<String>().cloned())
            });
            let _ = tx.send(msg);
        });
        let msg = rx
            .recv_timeout(SEALER_TEARDOWN * 5)
            .expect("teardown hung after a failed assertion");
        assert_eq!(
            msg.as_deref(),
            Some("deliberate assertion failure"),
            "the original deliberate assertion failure must propagate"
        );
    }

    /// Sealing stalls while rotations continue: queueing never blocks the
    /// rotating writer, the backlog stays within its byte cap (excess requests
    /// are dropped, left for the next open), repeated rotations of one segment
    /// coalesce, and everything admitted seals once the stall clears.
    #[test]
    fn seal_backlog_stays_bounded_while_sealing_is_stalled() {
        let gate = SealGate::new();
        let (seal, entered) = gate.seal_fn();
        let cost = seal_request_cost(Path::new("seg-0000"));
        let cap = cost * 4;
        let release = gate.clone();
        let mut sealer = SealerGuard::new(Sealer::spawn_with(seal, cap), move || release.release());
        assert!(sealer.queue(PathBuf::from("seg-head"), None));
        // Barrier: the worker took seg-head and is stalled in the seal.
        assert_eq!(
            entered
                .recv_timeout(SEAL_TEST_TIMEOUT)
                .expect("worker never entered the seal"),
            PathBuf::from("seg-head")
        );
        assert_eq!(sealer.backlog(), (0, 0));
        for n in 0..50 {
            assert!(sealer.queue(PathBuf::from("seg-dupe"), Some(n)));
        }
        assert_eq!(sealer.backlog().0, 1, "same-segment requests coalesce");
        // The writer stays responsive: 1000 rotations complete while the
        // sealer is stalled (queue() never waits on the worker, so this
        // loop holds no lock the stalled seal needs).
        let mut admitted = 0;
        for i in 0..1000 {
            if sealer.queue(PathBuf::from(format!("seg-{i:04}")), Some(1)) {
                admitted += 1;
            }
        }
        let (len, bytes) = sealer.backlog();
        assert!(bytes <= cap, "backlog {bytes} B over cap {cap} B");
        assert!(len <= 4, "backlog of {len} requests");
        assert_eq!(admitted, len - 1, "only what fit was admitted");
        gate.release();
        let (tx, flushed) = std::sync::mpsc::channel();
        // Exercise the production `Sealer::flush` on a helper thread, bounded
        // by a timeout, and hand the sealer back.
        let sealer = sealer.take();
        std::thread::spawn(move || {
            sealer.flush();
            let _ = tx.send(sealer);
        });
        let sealer = flushed
            .recv_timeout(SEAL_TEST_TIMEOUT)
            .expect("backlog never drained after the stall cleared");
        assert_eq!(sealer.backlog(), (0, 0));
        let sealed = gate.sealed();
        assert_eq!(
            sealed.len(),
            2 + admitted,
            "head + coalesced dupe + admitted"
        );
        assert!(sealed.contains(&(PathBuf::from("seg-dupe"), Some(49))));
        drop_within(sealer, "stalled backlog");
    }

    /// The shard lock fd must be close-on-exec, so a spawned child (a hook,
    /// a test probe) never inherits the writer lock past its exec and keeps
    /// the shard locked after the writer is gone.
    #[cfg(target_os = "linux")]
    #[test]
    fn shard_lock_fd_is_close_on_exec() {
        use std::os::fd::AsRawFd;
        let dir = tmp("cloexec");
        let a = DirArchive::open(&dir, 0, DEFAULT_SEGMENT_BYTES).unwrap();
        let fd = a._lock.as_raw_fd();
        let info = std::fs::read_to_string(format!("/proc/self/fdinfo/{fd}")).unwrap();
        let flags = info
            .lines()
            .find_map(|l| l.strip_prefix("flags:"))
            .map(|v| u64::from_str_radix(v.trim(), 8).unwrap())
            .expect("fdinfo has flags");
        const O_CLOEXEC: u64 = 0o2_000_000;
        assert_ne!(flags & O_CLOEXEC, 0, "lock fd lacks O_CLOEXEC: {info}");
        drop(a);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn discovery_offers_unsealed_segments_before_already_sealed_ones() {
        let tmp = tmp("seal-order");
        let dir = tmp.as_path();
        let manifest = dir.join("manifest-p0.ndjson");
        let mut lines = String::new();
        for i in 0..6 {
            let seg = dir.join(format!("seg-{i:04}"));
            std::fs::write(&seg, b"x").unwrap();
            // The three oldest are already sealed.
            if i < 3 {
                let side = crate::history_seal::sidecar_path(&seg);
                std::fs::write(&side, b"x").unwrap();
                File::options()
                    .write(true)
                    .open(&side)
                    .unwrap()
                    .set_modified(
                        std::time::SystemTime::now() - std::time::Duration::from_secs(3600),
                    )
                    .unwrap();
            }
            lines.push_str(&format!("{{\"file\":\"seg-{i:04}\",\"instances\":1}}\n"));
        }
        std::fs::write(&manifest, lines).unwrap();
        let mut d = SealDiscovery::new(dir, &manifest);
        let order: Vec<String> = std::iter::from_fn(|| d.next_segment())
            .map(|(p, _)| p.file_name().unwrap().to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            order,
            [
                "seg-0003", "seg-0004", "seg-0005", "seg-0000", "seg-0001", "seg-0002"
            ]
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A sidecar written before a wall-clock rollback carries an mtime after
    /// discovery started; it must still be re-validated (and so repaired).
    #[test]
    fn discovery_revalidates_sidecars_dated_after_a_clock_rollback() {
        let tmp = tmp("seal-rollback");
        let dir = tmp.as_path();
        let manifest = write_manifest(dir, &[("seg-a", Some(1)), ("seg-b", Some(1))]);
        let now = std::time::SystemTime::now();
        // seg-a: sealed under a clock that was a day ahead (since rolled back).
        // seg-b: sealed long ago.
        for (n, t) in [
            ("seg-a", now + std::time::Duration::from_secs(86_400)),
            ("seg-b", now - std::time::Duration::from_secs(86_400)),
        ] {
            let side = crate::history_seal::sidecar_path(&dir.join(n));
            std::fs::write(&side, b"x").unwrap();
            File::options()
                .write(true)
                .open(&side)
                .unwrap()
                .set_modified(t)
                .unwrap();
        }
        let mut d = SealDiscovery::new(dir, &manifest);
        let (_, offers) = drain_discovery(&mut d);
        let names: Vec<_> = offers
            .iter()
            .map(|(p, _)| p.file_name().unwrap().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names, ["seg-a", "seg-b"]);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A sidecar that already existed when discovery began is re-validated
    /// whatever its mtime: one written just now (inside any timestamp
    /// window) or dated "now" after a clock rollback while pass 0 runs.
    /// Only a sidecar for a segment pass 0 itself offered is skipped.
    #[test]
    fn discovery_revalidates_pre_existing_sidecars_dated_now() {
        let tmp = tmp("seal-recent");
        let dir = tmp.as_path();
        let manifest = write_manifest(dir, &[("seg-a", Some(1)), ("seg-b", Some(1))]);
        // seg-a: sealed a moment ago (mtime is "now").
        std::fs::write(crate::history_seal::sidecar_path(&dir.join("seg-a")), b"x").unwrap();
        let mut d = SealDiscovery::new(dir, &manifest);
        let mut offers = Vec::new();
        loop {
            match d.step() {
                DiscoveryStep::Yield => {}
                DiscoveryStep::Done => break,
                DiscoveryStep::Seal(seg, _) => {
                    // Seal what pass 0 offers, stamping the sidecar "now".
                    let side = crate::history_seal::sidecar_path(&seg);
                    if !side.exists() {
                        std::fs::write(&side, b"x").unwrap();
                    }
                    offers.push(seg.file_name().unwrap().to_string_lossy().into_owned());
                }
            }
        }
        assert_eq!(offers, ["seg-b", "seg-a"]);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Pass-0 provenance memory is bounded by `DISCOVERY_OFFERED_MAX`, not by
    /// the manifest's group count: a sparse offer at a huge ordinal costs one
    /// entry, and past the cap ordinals are dropped (fail safe: pass 1 then
    /// re-validates them) rather than growing the set.
    #[test]
    fn discovery_offered_provenance_is_sparse_and_capped() {
        let tmp = tmp("seal-offered-cap");
        let dir = tmp.as_path();
        let manifest = write_manifest(dir, &[("seg-a", Some(1))]);
        let mut d = SealDiscovery::new(dir, &manifest);
        d.mark_offered(8_388_608);
        assert_eq!(d.offered.len(), 1);
        assert!(d.offered.capacity() * 8 < 1 << 10);
        assert!(d.was_offered(8_388_608));
        assert!(!d.was_offered(8_388_607));
        for i in 8_388_609..8_388_609 + 2 * DISCOVERY_OFFERED_MAX {
            d.mark_offered(i);
        }
        assert_eq!(d.offered.len(), DISCOVERY_OFFERED_MAX);
        assert!(d.offered.capacity() * 8 <= 1 << 20);
        assert!(d.was_offered(8_388_608 + DISCOVERY_OFFERED_MAX - 1));
        assert!(!d.was_offered(8_388_608 + DISCOVERY_OFFERED_MAX));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Once shutdown begins, discovery offers no further segment, even one
    /// it reached in the same step.
    #[test]
    fn discovery_offers_nothing_once_shutdown_begins() {
        let tmp = tmp("seal-stop");
        let dir = tmp.as_path();
        let manifest = write_manifest(dir, &[("seg-a", Some(1)), ("seg-b", Some(1))]);
        let mut d = SealDiscovery::new(dir, &manifest);
        assert_eq!(d.step_until(&|| true), DiscoveryStep::Done);
        assert_eq!(d.step(), DiscoveryStep::Done);
        // Stop flips mid-step, after the group was read: still no offer.
        let mut d = SealDiscovery::new(dir, &manifest);
        let calls = std::cell::Cell::new(0);
        let stopping = || {
            calls.set(calls.get() + 1);
            calls.get() > 1
        };
        assert_eq!(d.step_until(&stopping), DiscoveryStep::Done);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Writes a manifest whose lines are `(file, instances)`, creating each
    /// named segment file.
    fn write_manifest(dir: &Path, entries: &[(&str, Option<u64>)]) -> PathBuf {
        let manifest = dir.join("manifest-p0.ndjson");
        let mut lines = String::new();
        for (file, n) in entries {
            std::fs::write(dir.join(file), b"x").unwrap();
            match n {
                Some(n) => lines.push_str(&format!("{{\"file\":\"{file}\",\"instances\":{n}}}\n")),
                None => lines.push_str(&format!("{{\"file\":\"{file}\"}}\n")),
            }
        }
        std::fs::write(&manifest, lines).unwrap();
        manifest
    }

    /// A manifest line that is not valid UTF-8 is skipped, never lossily
    /// decoded: lossy decoding can triple a capped line past the discovery
    /// memory budget, and would offer a segment named by the U+FFFD rewrite.
    #[test]
    fn discovery_skips_invalid_utf8_lines() {
        let tmp = tmp("seal-utf8");
        let dir = tmp.as_path();
        let manifest = write_manifest(dir, &[("seg-a", Some(1)), ("seg-b", Some(1))]);
        std::fs::write(dir.join("seg-\u{FFFD}"), b"x").unwrap();
        let mut bytes = std::fs::read(&manifest).unwrap();
        let split = bytes.iter().position(|b| *b == b'\n').unwrap() + 1;
        let bad: &[u8] = b"{\"file\":\"seg-\xff\",\"instances\":1}\n";
        bytes.splice(split..split, bad.iter().copied());
        std::fs::write(&manifest, bytes).unwrap();
        let mut d = SealDiscovery::new(dir, &manifest);
        let (_, offers) = drain_discovery(&mut d);
        let names: Vec<_> = offers
            .iter()
            .map(|(p, _)| p.file_name().unwrap().to_string_lossy().into_owned())
            .collect();
        assert_eq!(names, ["seg-a", "seg-b"]);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Discovery sums a segment's contiguous manifest lines, propagates a
    /// missing count as `None`, and skips junk, an over-long line and
    /// segments that no longer exist.
    #[test]
    fn discovery_groups_contiguous_lines_and_skips_junk() {
        let tmp = tmp("discovery-groups");
        let dir = tmp.as_path();
        let manifest = write_manifest(
            dir,
            &[
                ("a", Some(2)),
                ("a", Some(3)),
                ("b", Some(1)),
                ("b", None),
                ("c", Some(4)),
            ],
        );
        std::fs::remove_file(dir.join("c")).unwrap();
        let mut extra = std::fs::OpenOptions::new()
            .append(true)
            .open(&manifest)
            .unwrap();
        extra.write_all(b"not json\n").unwrap();
        extra.write_all(&vec![b'{'; MANIFEST_LINE_MAX * 2]).unwrap();
        extra
            .write_all(b"\n{\"file\":\"../evil\",\"instances\":1}\n")
            .unwrap();
        extra
            .write_all(b"{\"file\":\"a2\",\"instances\":7}")
            .unwrap(); // no trailing newline
        std::fs::write(dir.join("a2"), b"x").unwrap();
        drop(extra);
        let mut d = SealDiscovery::new(dir, &manifest);
        let got: Vec<_> = std::iter::from_fn(|| d.next_segment()).collect();
        assert_eq!(
            got,
            [
                (dir.join("a"), Some(5)),
                (dir.join("b"), None),
                (dir.join("a2"), Some(7)),
            ]
        );
        assert_eq!(d.next_segment(), None, "discovery stays done");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Discovery reads only the manifest as it was when created: lines
    /// appended afterwards (this run's open segment) are never offered, in
    /// either pass, so a still-growing segment is never sealed.
    #[test]
    fn discovery_ignores_lines_appended_after_creation() {
        let tmp = tmp("discovery-bounded");
        let dir = tmp.as_path();
        let manifest = write_manifest(dir, &[("old", Some(1))]);
        let mut d = SealDiscovery::new(dir, &manifest);
        std::fs::write(dir.join("cur"), b"x").unwrap();
        let mut extra = std::fs::OpenOptions::new()
            .append(true)
            .open(&manifest)
            .unwrap();
        extra
            .write_all(b"{\"file\":\"cur\",\"instances\":1}\n")
            .unwrap();
        drop(extra);
        let got: Vec<_> = std::iter::from_fn(|| d.next_segment()).collect();
        assert_eq!(got, [(dir.join("old"), Some(1))]);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A long run of already-sealed segments is scanned in bounded steps
    /// that yield back to the sealer loop (so it can see `stop` and queued
    /// rotations), rather than in one unbounded call.
    #[test]
    fn discovery_yields_during_a_long_skipped_prefix() {
        let tmp = tmp("discovery-yield");
        let dir = tmp.as_path();
        let names: Vec<String> = (0..(DISCOVERY_STEP_GROUPS * 3))
            .map(|i| format!("s{i:04}"))
            .collect();
        let entries: Vec<(&str, Option<u64>)> =
            names.iter().map(|n| (n.as_str(), Some(1))).collect();
        let manifest = write_manifest(dir, &entries);
        let mut d = SealDiscovery::new(dir, &manifest);
        // Segments deleted after creation are skipped by both passes, so
        // nothing is offered.
        for n in &names {
            std::fs::remove_file(dir.join(n)).unwrap();
        }
        let mut yields = 0;
        loop {
            match d.step() {
                DiscoveryStep::Yield => yields += 1,
                DiscoveryStep::Done => break,
                DiscoveryStep::Seal(seg, _) => panic!("unexpected offer {seg:?}"),
            }
        }
        // Two passes over 3 * budget groups, each bounded.
        assert!(yields >= 5, "only {yields} yields");
        let _ = std::fs::remove_dir_all(dir);
    }

    /// #3526: a non-`u64` `instances` of any shape (including a large nested
    /// array or object, drained as it streams) reads as an unknown count.
    #[test]
    fn lenient_count_streams_every_non_count_shape() {
        let big = format!("[{}0]", "[1,{\"a\":[2]}],".repeat(4096));
        for v in [
            "null",
            "-1",
            "1.5",
            "true",
            "\"7\"",
            "{\"x\":[1,2]}",
            big.as_str(),
        ] {
            let line = format!("{{\"file\":\"a.gz\",\"instances\":{v}}}");
            let got = manifest_entry(Path::new("/d"), &line);
            assert_eq!(got, Some((PathBuf::from("/d/a.gz"), None)), "{v:.40}");
        }
        let got = manifest_entry(Path::new("/d"), r#"{"file":"a.gz","instances":9}"#);
        assert_eq!(got, Some((PathBuf::from("/d/a.gz"), Some(9))));
    }

    /// Drains `d`, returning (yields, offers).
    /// #3526: the typed manifest parse reads exactly what the old
    /// `serde_json::Value` reading did, for every shape of `file`/`instances`.
    #[test]
    fn manifest_entry_typed_parse_matches_value_reading() {
        fn by_value(dir: &Path, line: &str) -> Option<(PathBuf, Option<u64>)> {
            let v = serde_json::from_str::<serde_json::Value>(line.trim_end()).ok()?;
            let file = v.get("file").and_then(|f| f.as_str())?;
            if file.contains(['/', '\\']) || file.is_empty() {
                return None;
            }
            Some((
                dir.join(file),
                v.get("instances").and_then(serde_json::Value::as_u64),
            ))
        }
        let dir = Path::new("/d");
        let lines = [
            r#"{"file":"a.gz","instances":3}"#,
            r#"{"file":"a.gz","instances":3,"extra":{"deep":[1,2,{"x":null}]}}\n"#,
            r#"{"file":"a.gz"}"#,
            r#"{"file":"a.gz","instances":null}"#,
            r#"{"file":"a.gz","instances":-1}"#,
            r#"{"file":"a.gz","instances":1.5}"#,
            r#"{"file":"a.gz","instances":"7"}"#,
            r#"{"file":"a.gz","instances":[1]}"#,
            r#"{"file":"a\u0067.gz","instances":18446744073709551615}"#,
            r#"{"file":"","instances":1}"#,
            r#"{"file":"x/y.gz","instances":1}"#,
            r#"{"file":"x\\y.gz","instances":1}"#,
            r#"{"file":3,"instances":1}"#,
            r#"{"instances":1}"#,
            r#"[1,2]"#,
            r#"["a.gz",3]"#,
            r#"["a.gz"]"#,
            r#"["a.gz",[1]]"#,
            r#"{"file":"a.gz","file":"b.gz"}"#,
            r#"{"file":"a.gz","file":3}"#,
            r#"{"file":3,"file":"b.gz"}"#,
            r#"{"file":"a.gz","instances":3,"instances":"x"}"#,
            r#"{"file":"a.gz","instances":"x","instances":4}"#,
            r#"not json"#,
            "",
        ];
        for line in lines {
            assert_eq!(
                manifest_entry(dir, line),
                by_value(dir, line),
                "line {line:?}"
            );
        }
    }

    fn drain_discovery(d: &mut SealDiscovery) -> (usize, Vec<(PathBuf, Option<u64>)>) {
        let (mut yields, mut offers) = (0, Vec::new());
        loop {
            match d.step() {
                DiscoveryStep::Yield => yields += 1,
                DiscoveryStep::Done => return (yields, offers),
                DiscoveryStep::Seal(seg, n) => offers.push((seg, n)),
            }
        }
    }

    /// Byte budget, not just group budget: a manifest with no group boundary
    /// within a step (junk-only, one long single-segment run, an oversized
    /// line) still yields, and resumes to the same result.
    #[test]
    fn discovery_yields_within_a_group_junk_or_oversized_line() {
        let tmp = tmp("discovery-bytes");
        let dir = tmp.as_path();
        let manifest = dir.join("manifest.ndjson");
        std::fs::write(dir.join("one"), b"x").unwrap();
        let entry = b"{\"file\":\"one\",\"instances\":1}\n";
        let mut body = Vec::new();
        // Junk-only prefix.
        while body.len() < DISCOVERY_STEP_BYTES * 2 {
            body.extend_from_slice(b"not json at all\n");
        }
        // An oversized line spanning several steps.
        body.extend(std::iter::repeat_n(b'a', DISCOVERY_STEP_BYTES * 2));
        body.push(b'\n');
        // One long single-segment run.
        let mut n = 0u64;
        while body.len() < DISCOVERY_STEP_BYTES * 7 {
            body.extend_from_slice(entry);
            n += 1;
        }
        std::fs::write(&manifest, &body).unwrap();
        let mut d = SealDiscovery::new(dir, &manifest);
        let (yields, offers) = drain_discovery(&mut d);
        assert!(yields >= 6, "only {yields} yields");
        assert_eq!(offers, [(dir.join("one"), Some(n))]);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn read_line_step_resumes_across_budgets() {
        let data = b"abc\ndefgh\nlast";
        let mut r = std::io::BufReader::with_capacity(2, &data[..]);
        let (mut buf, mut long) = (Vec::new(), false);
        let mut lines = Vec::new();
        loop {
            let mut budget = 3;
            match read_line_step(&mut r, &mut buf, &mut long, &mut budget).unwrap() {
                LineRead::Line => lines.push(String::from_utf8(std::mem::take(&mut buf)).unwrap()),
                LineRead::Pending => {}
                LineRead::Eof => break,
            }
        }
        assert_eq!(lines, ["abc\n", "defgh\n", "last"]);
    }

    #[test]
    fn discovery_of_a_missing_manifest_offers_nothing() {
        let tmp = tmp("discovery-missing");
        let mut d = SealDiscovery::new(tmp.as_path(), &tmp.as_path().join("nope.ndjson"));
        assert_eq!(d.next_segment(), None);
        let _ = std::fs::remove_dir_all(tmp.as_path());
    }

    static DISCOVERED: std::sync::Mutex<Vec<(PathBuf, Option<u64>)>> =
        std::sync::Mutex::new(Vec::new());

    fn record_discovered(seg: &Path, expected: Option<u64>) {
        // Like a successful seal: the segment now has a sidecar.
        std::fs::write(crate::history_seal::sidecar_path(seg), b"x").unwrap();
        DISCOVERED
            .lock()
            .unwrap()
            .push((seg.to_path_buf(), expected));
    }

    /// The sealer drains startup discovery on its own thread, without it
    /// ever entering the capped queue, and `flush` waits for it: far more
    /// segments than the queue's cap admits are all sealed (#3120).
    #[test]
    fn sealer_drains_discovery_beyond_the_queue_cap() {
        let tmp = tmp("discovery-drain");
        let dir = tmp.as_path();
        let names: Vec<String> = (0..300).map(|i| format!("seg-{i:04}")).collect();
        let entries: Vec<(&str, Option<u64>)> =
            names.iter().map(|n| (n.as_str(), Some(1))).collect();
        let manifest = write_manifest(dir, &entries);
        let cap = seal_request_cost(&dir.join("seg-0000"));
        let sealer = Sealer::spawn_with_discovery(
            record_discovered,
            cap,
            Some(SealDiscovery::new(dir, &manifest)),
        );
        sealer.flush();
        assert_eq!(sealer.backlog(), (0, 0));
        let got = DISCOVERED.lock().unwrap().clone();
        // Each segment is offered exactly once: the sidecars pass 0 created
        // are not re-offered (and re-validated) by pass 1.
        let want: Vec<_> = names.iter().map(|n| (dir.join(n), Some(1))).collect();
        assert_eq!(got, want);
        drop(sealer);
        let _ = std::fs::remove_dir_all(dir);
    }
}
