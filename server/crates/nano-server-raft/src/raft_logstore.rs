//! A crash-durable Raft log store (openraft v2 [`RaftLogStorage`]) — milestone B
//! of stage 3.
//!
//! Milestone A used an in-memory log ([`MemLogStore`](crate::raft::MemLogStore)),
//! so a client-acked command was only as durable as the applied engine state. By
//! the Raft model, the **log is the source of truth**: once an entry is fsynced
//! here and committed, a restart replays the durable log back into a fresh
//! (volatile) state machine to reconstruct engine state. That makes this store
//! the real durability boundary — the engine [`Journal`](crate::journal::Journal)
//! used by the state machine can stay in-memory, because nothing acked is lost as
//! long as it is in *this* log.
//!
//! # On-disk layout (one directory per partition replica)
//!
//! - `seg-<start>.ndjson` — the log entries, one serialized [`Entry`] per line, in
//!   index order, split into segments that roll at a byte threshold. Appended to
//!   (with `fsync`) on [`append`](RaftLogStorage::append). On
//!   [`purge`](RaftLogStorage::purge) whole sealed segments whose every entry is
//!   below the purge point are **unlinked** — never rewritten — so compaction is
//!   `O(1)` file deletes off the raft core's critical path rather than a full-log
//!   rewrite. [`truncate`](RaftLogStorage::truncate) (rare, log-conflict only)
//!   rewrites at most the single straddled segment.
//! - `vote.json` — the persisted [`Vote`]. Rewritten atomically (temp + rename +
//!   dir-fsync) on every [`save_vote`](RaftLogStorage::save_vote), because Raft
//!   correctness requires a vote to be on disk before it is acted on.
//! - `state.json` — the `last_purged` and `committed` markers, rewritten
//!   atomically when either changes, and the evidence of an unfinished log copy
//!   ([`CopyEvidence`]). The `last_purged` marker is the durable
//!   record of a purge; physical segment deletion is best-effort and reconciled on
//!   restart (entries at or below `last_purged` are filtered out on replay), so a
//!   crash mid-purge never resurrects purged entries.
//!
//! # Durability vs. concurrency
//!
//! Writes `fsync` synchronously inside the async method (the same idiom as
//! openraft's own file/rocks example stores). openraft batches a replication
//! round's entries into a single `append`, so this is one `fsync` per round.
//! A future optimization could offload the `fsync` to a dedicated writer thread
//! (mirroring [`Journal`]'s group-commit writer) to decouple it from the raft
//! core task.

// Additive until leader routing mounts it; see `raft.rs` for the rationale.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::ops::RangeBounds;
use std::path::{Path, PathBuf};
#[cfg(test)]
use std::sync::atomic::AtomicU64;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::task::Poll;
use std::time::Duration;

use openraft::OptionalSend;
use openraft::storage::{IOFlushed, LogState, RaftLogReader, RaftLogStorage};
use serde::{Deserialize, Serialize};

use crate::log_io_watch::LogIoWatch;
use crate::oraft::{Entry, EntryPayload, LogId, StorageError, StoredMembership, Vote, err_source};
use crate::raft::replayed_vote::CopyEvidence;
use crate::raft::{RaftConfig, sync_dir};

/// Durability mode for the Raft log store, mirroring the engine journal
/// ([`crate::journal`]) so a node honours one `NANOBPMN_DURABILITY` setting for
/// both its applied-state journal and its replicated Raft log.
///
/// - `Sync` (default): every `append` is `fsync`ed before its openraft flush
///   callback fires, and the committed/purge markers are `fsync`ed on write. The
///   strongest contract, at the cost of a media barrier (an `F_FULLFSYNC` on
///   macOS) on every replication round.
/// - `Async`: an `append` is acknowledged once it reaches the OS page cache, and
///   `fsync` is amortised onto a background cadence (every [`AsyncFlush::interval`]
///   or [`AsyncFlush::max_bytes`]). The committed marker — an *optional* openraft
///   optimisation, re-derived from the log on restart — is likewise deferred.
///   A **process** crash loses nothing (the appended bytes survive in the page
///   cache and replay on restart); only an **OS crash / power loss** can lose the
///   unfsynced tail, bounded by the flush interval. The leader's election vote is
///   still `fsync`ed synchronously in both modes, because Raft safety requires a
///   vote to be on disk before it is acted on.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum DurabilityMode {
    Sync,
    Async,
}

/// Async-durability flush policy: `fsync` fires when either the bytes appended
/// since the last fsync reach `max_bytes`, or `interval` elapses (whichever is
/// first). Reuses the journal's `NANOBPMN_ASYNC_FLUSH_MS` / `_BYTES` knobs.
#[derive(Clone, Copy)]
struct AsyncFlush {
    interval: Duration,
    max_bytes: usize,
}

/// Durability mode from `NANOBPMN_DURABILITY` (`sync` | `async`). Defaults to
/// `sync` so the strong fsync-before-ack contract is unchanged unless async is
/// explicitly opted into (same default and variable as the journal).
fn durability_mode_from_env() -> DurabilityMode {
    match std::env::var("NANOBPMN_DURABILITY") {
        Ok(v) if v.trim().eq_ignore_ascii_case("async") => DurabilityMode::Async,
        _ => DurabilityMode::Sync,
    }
}

/// Process-wide "recovery fsync relief" flag. When a node becomes a failover
/// incumbent (leads partitions it does not statically own, because a peer is
/// down) or a returning owner catching its partitions back up, the surviving
/// node carries roughly double its steady Raft load on a single shared disk.
/// Under `sync` durability that doubles the per-replication-round `fsync` rate
/// and can saturate the disk, inflating `fsync` latency an order of magnitude
/// and making commits — and therefore completions and the completion-paced
/// admission servo — bursty and oscillatory.
///
/// While this flag is set, `sync`-mode stores coalesce the *log-append* and
/// *committed-marker* `fsync` onto the same bounded background cadence the
/// `async` mode already uses (at most [`AsyncFlush::interval`] / `max_bytes`
/// unfsynced) — group-committing many rounds into one media barrier. The
/// election **vote is still fsynced synchronously** (see [`save_vote`]), so the
/// Raft safety invariant is untouched; only the *optional* committed marker and
/// the page-cache-resident log tail are deferred, exactly as `async` mode. The
/// unfsynced window is bounded to the flush interval (~10 ms) and only widens
/// during the recovery window on the node already carrying the extra load, so
/// the marginal durability exposure is small and self-limiting.
///
/// The relief is a milder, measurable first step toward a full async-during-
/// recovery mode: it reuses the shipped `async` code path rather than adding a
/// new one, and reverts to strict per-round `fsync` the moment recovery clears.
static RECOVERY_FSYNC_RELIEF: AtomicBool = AtomicBool::new(false);

/// Enables/disables the recovery fsync-relief window (driven by the server's
/// recovery supervisor from the live per-partition leadership picture).
pub fn set_recovery_fsync_relief(on: bool) {
    RECOVERY_FSYNC_RELIEF.store(on, Ordering::Relaxed);
    crate::metrics::set_raft_fsync_relief(on);
}

/// Whether the recovery fsync-relief window is currently active.
pub fn recovery_fsync_relief() -> bool {
    RECOVERY_FSYNC_RELIEF.load(Ordering::Relaxed)
}

/// Whether the recovery fsync-relief fallback is enabled for this process.
/// `NANOBPMN_RECOVERY_FSYNC_COALESCE` — **default OFF**. This deliberately
/// relaxes durability during recovery (a `sync` store's committed marker + log
/// tail are deferred to the async cadence while relief is engaged; see
/// [`RECOVERY_FSYNC_RELIEF`]), so it is opt-in: the durability-preserving
/// primary lever is the adaptive recovery admission throttle (which paces intake
/// so the disk stays under its fsync knee without deferring any fsync). Leave
/// this off unless the throttle alone cannot hold the disk and you accept the
/// bounded recovery-window durability exposure. When off, a `sync` store is
/// byte-identical to the pre-feature behaviour (no background flusher, every
/// append fsynced inline) regardless of the relief flag.
fn recovery_coalesce_enabled() -> bool {
    matches!(
        std::env::var("NANOBPMN_RECOVERY_FSYNC_COALESCE"),
        Ok(ref v) if v.trim() == "1" || v.trim().eq_ignore_ascii_case("true")
    )
}

/// Whether a `sync` store defers its *committed* marker to the background flusher
/// instead of fsyncing `state.json` (an atomic write + dir-fsync) on every commit
/// advance. `NANOBPMN_RAFT_DEFER_COMMITTED` — **default OFF** (byte-identical to the
/// prior behaviour).
///
/// Unlike recovery coalescing, this does **not** relax log durability: appends are
/// still fsynced inline before their openraft flush callback fires (the append path
/// keys off [`Inner::async_durability`], which this flag does not affect), and the
/// election vote and the safety-critical `last_purged` marker are still persisted
/// synchronously. Only the committed marker — an *optional* openraft optimisation
/// that is re-derived from the durable log + membership on restart — is amortised
/// onto the async cadence. It removes one `state.json` fsync + one directory fsync
/// per commit round, which on a fsync-latency-bound, contended disk is a large
/// share of the total media barriers (the log-append fsync that gates client acks
/// then completes faster because the disk queue is no longer saturated by the
/// per-commit marker rewrites).
fn defer_committed_marker_enabled() -> bool {
    matches!(
        std::env::var("NANOBPMN_RAFT_DEFER_COMMITTED"),
        Ok(ref v) if v.trim() == "1" || v.trim().eq_ignore_ascii_case("true")
    )
}

/// Async flush policy from env. `NANOBPMN_ASYNC_FLUSH_MS` (default 10, clamped to
/// 1s) bounds the unfsynced time window; `NANOBPMN_ASYNC_FLUSH_BYTES` (default
/// 8 MiB) bounds the unfsynced byte window. Shared with the journal.
fn async_flush_from_env() -> AsyncFlush {
    let interval = match std::env::var("NANOBPMN_ASYNC_FLUSH_MS") {
        Ok(v) => match v.trim().parse::<u64>() {
            Ok(ms) => Duration::from_millis(ms.clamp(1, 1000)),
            Err(_) => Duration::from_millis(10),
        },
        Err(_) => Duration::from_millis(10),
    };
    let max_bytes = match std::env::var("NANOBPMN_ASYNC_FLUSH_BYTES") {
        Ok(v) => v.trim().parse::<usize>().unwrap_or(8 << 20).max(4096),
        Err(_) => 8 << 20,
    };
    AsyncFlush {
        interval,
        max_bytes,
    }
}

/// The durable markers persisted in `state.json`.
#[derive(Default, Serialize, Deserialize)]
struct PersistedState {
    last_purged: Option<LogId>,
    committed: Option<LogId>,
    /// #5131. Absent in a file of an older version, which also ignores it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    copy: Option<CopyEvidence>,
}

/// A log entry held in the in-memory index, tagged with its serialized on-disk
/// byte length and the location (segment + byte offset) of its one line in that
/// segment file.
///
/// # Byte-bounded hot-window cache
///
/// The full serialized entry is *already* durably on disk in its segment file, so
/// keeping it in RAM as well is a redundant copy. Under large (e.g. 50 KB)
/// payloads the retained post-snapshot tail (`NANOBPMN_RAFT_KEEP_LOGS` entries per
/// partition) is entry-count-bounded, so that redundant RAM copy dominates RSS.
///
/// `entry` is therefore an *optional* in-RAM cache of the on-disk line:
/// - `Some(entry)` — resident ("hot"): served directly, no I/O.
/// - `None` — demoted ("cold"): the entry lives only in `seg-<seg_start>.ndjson`
///   at `[offset, offset+len)` and is read back on demand in
///   [`try_get_log_entries`](RaftLogReader::try_get_log_entries).
///
/// The most-recent entries (which drive steady-state replication) stay resident;
/// only the colder low-index tail is demoted, keeping resident RAM under a byte
/// budget (`NANOBPMN_RAFT_LOG_RAM_BYTES`) regardless of payload size. Demotion is
/// an O(1) in-memory drop (the bytes are already on disk) off the fsync critical
/// path, so the write path is unchanged.
struct Stored {
    /// The entry's log id (kept even when demoted, so `get_log_state` and the
    /// truncate/purge bookkeeping never have to touch disk).
    log_id: LogId,
    /// Serialized byte length of this entry's on-disk line (the physical record:
    /// the compressed frame when log compression is on, else `JSON + '\n'`). Drives
    /// segment offset/roll bookkeeping and the on-disk `log_bytes` accounting.
    len: usize,
    /// Uncompressed in-RAM footprint of this entry (plaintext `JSON + '\n'` length),
    /// used for the resident-RAM budget and the `nanobpm_raft_log_ram_bytes` metric.
    /// Equal to `len` when compression is off; larger than `len` (by the compression
    /// ratio) when on — because the resident copy in `entry` is always uncompressed.
    ram_len: usize,
    /// Start index of the segment file holding this entry's line.
    seg_start: u64,
    /// Byte offset of this entry's line within that segment file.
    offset: usize,
    /// In-RAM copy of the entry, or `None` when demoted to descriptor-only.
    entry: Option<Entry>,
}

/// One on-disk log segment (`seg-<start>.ndjson`). Entries are appended in index
/// order to the *active* (last) segment; older segments are sealed and, once every
/// entry they hold has been purged, unlinked wholesale — no segment is ever
/// rewritten by `purge`, so log compaction is `O(1)` file deletes off the raft
/// core's critical path rather than a full-log rewrite.
struct SegMeta {
    /// The index this segment starts at (also encoded in its file name).
    start: u64,
    /// The highest index appended to this segment, or `None` while it is empty.
    last: Option<u64>,
}

/// Default active-segment roll threshold: seal the active segment and start a new
/// one once it reaches this many bytes. Bounds both the purge granule (a whole
/// sealed segment is reclaimed at once) and the worst-case `truncate` rewrite (only
/// the single straddled segment is rewritten). Overridable via `NANOBPMN_RAFT_SEG_BYTES`.
const DEFAULT_SEG_MAX_BYTES: usize = 64 << 20;

/// Active-segment roll threshold from `NANOBPMN_RAFT_SEG_BYTES` (bytes), clamped to
/// a 1 MiB floor. Read once at open.
fn seg_max_bytes_from_env() -> usize {
    std::env::var("NANOBPMN_RAFT_SEG_BYTES")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .map(|n| n.max(1 << 20))
        .unwrap_or(DEFAULT_SEG_MAX_BYTES)
}

/// Default RAM budget for resident (hot) Raft log entries per partition replica:
/// 64 MiB. Entries beyond this — the colder, lower-index tail — are demoted to
/// descriptor-only and read back from their segment file on demand, so the
/// resident footprint of the retained tail stays bounded even under large
/// payloads. `0` disables demotion (every retained entry stays resident, the
/// pre-adaptation behaviour).
const DEFAULT_RAM_BUDGET_BYTES: usize = 64 << 20;

/// Resident-entry RAM budget (bytes) from `NANOBPMN_RAFT_LOG_RAM_BYTES`. `0`
/// disables demotion; any other value is used verbatim (a single oversized entry
/// can still exceed it, since at least the most-recent entry is always resident).
/// Read once at open.
fn ram_budget_from_env() -> usize {
    std::env::var("NANOBPMN_RAFT_LOG_RAM_BYTES")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .unwrap_or(DEFAULT_RAM_BUDGET_BYTES)
}

fn seg_path(dir: &Path, start: u64) -> PathBuf {
    // Zero-padded so the file names also sort lexically in index order.
    dir.join(format!("seg-{start:020}.ndjson"))
}

/// Opt-in per-entry compression of the Raft log segments, controlled by
/// `NANOBPMN_RAFT_LOG_COMPRESS` (off by default). Unlike the engine-journal codec
/// (`crate::seglog`), which is a no-op when Raft is enabled (the engine journal is
/// dormant then), this compresses the *replicated Raft log* — the dominant durable
/// writer under Raft — so large replicated payloads (e.g. 50 KB process variables)
/// shrink on disk, easing the per-node write-bandwidth wall.
fn raft_log_compress_from_env() -> bool {
    matches!(
        std::env::var("NANOBPMN_RAFT_LOG_COMPRESS").as_deref(),
        Ok("1") | Ok("true") | Ok("on") | Ok("yes")
    )
}

/// Frame magic: ASCII RS (`0x1E`). A plaintext entry line is JSON, always starting
/// with `{` (`0x7B`), never `0x1E`, so one byte distinguishes a compressed frame
/// from a plaintext line. This lets a single segment freely interleave the two —
/// the compression flag can flip across a restart while a segment stays open, and
/// pre-compression segments read back unchanged.
const FRAME_MAGIC: u8 = 0x1E;
/// Frame body is raw-deflate (mirrors the Raft wire codec in `raft_net.rs`).
const CODEC_DEFLATE: u8 = 1;
/// Frame header: `magic(1) | codec(1) | raw_len(u32 LE) | comp_len(u32 LE)`.
const FRAME_HEADER_LEN: usize = 10;
/// Don't frame entries whose serialized JSON is below this — the header + deflate
/// cost isn't worth it for small entries (heartbeat / membership / config), which
/// stay verbatim so the append critical path is untouched in the small-entry regime.
const MIN_COMPRESS_BYTES: usize = 1024;

/// Frames a single entry's serialized JSON for durable append, deflating it when
/// worthwhile. Returns `None` (write the plaintext `json + '\n'` verbatim) when the
/// entry is small, deflate fails, or the framed form wouldn't actually shrink the
/// write. Best-effort: compression never risks durability.
fn frame_entry(json: &[u8]) -> Option<Vec<u8>> {
    if json.len() < MIN_COMPRESS_BYTES {
        return None;
    }
    use flate2::{Compression, write::DeflateEncoder};
    let mut enc = DeflateEncoder::new(Vec::with_capacity(json.len() / 2), Compression::fast());
    if enc.write_all(json).is_err() {
        return None;
    }
    let comp = enc.finish().ok()?;
    // The plaintext form costs `json.len() + 1` (the trailing newline); only frame
    // when the framed form is strictly smaller (i.e. header + body <= json.len()).
    if comp.len().checked_add(FRAME_HEADER_LEN)? > json.len() {
        return None;
    }
    let raw_len = u32::try_from(json.len()).ok()?;
    let comp_len = u32::try_from(comp.len()).ok()?;
    let mut frame = Vec::with_capacity(FRAME_HEADER_LEN + comp.len());
    frame.push(FRAME_MAGIC);
    frame.push(CODEC_DEFLATE);
    frame.extend_from_slice(&raw_len.to_le_bytes());
    frame.extend_from_slice(&comp_len.to_le_bytes());
    frame.extend_from_slice(&comp);
    Some(frame)
}

/// Deserializes one on-disk record — a compressed frame (leading [`FRAME_MAGIC`]) or
/// a plaintext JSON line (optionally newline-terminated) — back into an [`Entry`].
/// Used by both the sequential recovery scan and the random-access demoted-entry
/// read, so the two never disagree on the wire format.
fn entry_from_record(rec: &[u8]) -> io::Result<Entry> {
    if rec.first() == Some(&FRAME_MAGIC) {
        if rec.len() < FRAME_HEADER_LEN {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "truncated raft log frame header",
            ));
        }
        let comp_len = u32::from_le_bytes([rec[6], rec[7], rec[8], rec[9]]) as usize;
        let body = rec
            .get(FRAME_HEADER_LEN..FRAME_HEADER_LEN + comp_len)
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "truncated raft log frame body")
            })?;
        let raw_len = u32::from_le_bytes([rec[2], rec[3], rec[4], rec[5]]) as usize;
        let mut json = Vec::with_capacity(raw_len);
        use flate2::read::DeflateDecoder;
        DeflateDecoder::new(body).read_to_end(&mut json)?;
        serde_json::from_slice(&json).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    } else {
        let end = if rec.last() == Some(&b'\n') {
            rec.len() - 1
        } else {
            rec.len()
        };
        serde_json::from_slice(&rec[..end])
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    }
}

/// One entry recovered from a segment file, with the physical byte span it occupies.
struct ScannedEntry {
    index: u64,
    log_id: LogId,
    offset: usize,
    len: usize,
    ram_len: usize,
    entry: Entry,
}

/// Walks a segment file record-by-record, tolerating a free interleave of plaintext
/// JSON lines and compressed frames (the codec flag can flip across restarts). Each
/// record is length-delimited — a frame by its header's `comp_len`, a plaintext line
/// by its terminating `\n` — so the physical `(offset, len)` spans returned stay
/// valid for random-access reads regardless of codec. Also returns the total bytes
/// walked (the physical segment size, used for append/roll accounting). Errors on a
/// malformed/torn record, matching the pre-codec line-based scan's strictness.
///
/// Test-only collecting wrapper over [`scan_segment_each`]; replay streams
/// records instead, so it never holds a whole segment's decoded entries.
#[cfg(test)]
fn scan_segment(path: &Path) -> io::Result<(Vec<ScannedEntry>, usize)> {
    let mut out = Vec::new();
    let total = scan_segment_each(path, |r| {
        out.push(r);
        Ok(())
    })?;
    Ok((out, total))
}

/// Streams a segment file's records to `on_record` one at a time, in file
/// order, and returns the physical segment size. Only one decoded entry exists
/// at a time here: a compressed segment can decode to far more than its
/// on-disk size, so the caller (startup replay) enforces the resident-RAM
/// budget per record, not per segment (#3404).
fn scan_segment_each(
    path: &Path,
    mut on_record: impl FnMut(ScannedEntry) -> io::Result<()>,
) -> io::Result<usize> {
    let raw = fs::read(path)?;
    let mut i = 0usize;
    while i < raw.len() {
        let (rec_len, is_frame) = if raw[i] == FRAME_MAGIC {
            if i + FRAME_HEADER_LEN > raw.len() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "truncated raft log frame header",
                ));
            }
            let comp_len =
                u32::from_le_bytes([raw[i + 6], raw[i + 7], raw[i + 8], raw[i + 9]]) as usize;
            let len = FRAME_HEADER_LEN + comp_len;
            if i + len > raw.len() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "truncated raft log frame body",
                ));
            }
            (len, true)
        } else {
            match raw[i..].iter().position(|&b| b == b'\n') {
                Some(p) => (p + 1, false),
                None => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "unterminated raft log line",
                    ));
                }
            }
        };
        let rec = &raw[i..i + rec_len];
        // Skip blank plaintext lines (defensive; the writer never emits them).
        if !is_frame && rec.iter().all(|b| b.is_ascii_whitespace()) {
            i += rec_len;
            continue;
        }
        let entry = entry_from_record(rec)?;
        // `ram_len` is the uncompressed in-RAM footprint. Plaintext records are
        // already `JSON + '\n'`, so `rec_len` is exact; a compressed frame's on-disk
        // `rec_len` understates the resident copy, so recover the plaintext length by
        // re-serializing (startup-only cost). Falls back to `rec_len` if that fails.
        let ram_len = if is_frame {
            serde_json::to_vec(&entry)
                .map(|v| v.len() + 1)
                .unwrap_or(rec_len)
        } else {
            rec_len
        };
        on_record(ScannedEntry {
            index: entry.log_id.index,
            log_id: entry.log_id,
            offset: i,
            len: rec_len,
            ram_len,
            entry,
        })?;
        i += rec_len;
    }
    Ok(raw.len())
}

/// Parses a segment file name (`seg-<start>.ndjson`) back to its start index.
fn parse_seg_start(name: &str) -> Option<u64> {
    name.strip_prefix("seg-")?
        .strip_suffix(".ndjson")?
        .parse()
        .ok()
}

/// Demotes the coldest (lowest-index) resident entries of `log` to
/// descriptor-only until `ram_bytes` is at or below `budget`, never demoting the
/// newest entry. `cursor` is the demotion frontier (nothing below it is
/// resident) and is advanced past every demoted entry. Returns the bytes freed.
/// A no-op when `budget == 0` (demotion disabled) or already within budget.
///
/// The one demotion routine: the steady-state append path and the restart
/// replay in [`RaftLogStore::open`] both use it, so a recovered log is held to
/// the same budget while it is being decoded, not only after (#3404).
fn demote_to_budget(
    log: &mut BTreeMap<u64, Stored>,
    ram_bytes: &mut usize,
    budget: usize,
    cursor: &mut u64,
) -> usize {
    if budget == 0 || *ram_bytes <= budget {
        return 0;
    }
    let newest = log.keys().next_back().copied();
    let mut freed = 0usize;
    while *ram_bytes > budget {
        // Find the lowest-index still-resident entry at or above the frontier.
        let next = log
            .range(*cursor..)
            .find(|(_, s)| s.entry.is_some())
            .map(|(idx, _)| *idx);
        let Some(idx) = next else { break };
        // Never demote the newest entry (hot replication target).
        if Some(idx) == newest {
            break;
        }
        if let Some(s) = log.get_mut(&idx) {
            s.entry = None;
            *ram_bytes = ram_bytes.saturating_sub(s.ram_len);
            freed += s.ram_len;
        }
        *cursor = idx + 1;
    }
    freed
}

/// A log write or a disk read after the member's log was closed.
fn closed_error() -> io::Error {
    io::Error::other("the raft log is closed: its member is retired")
}

struct Inner {
    /// The store's crash fence (#4497), shared with [`RaftLogStore::flusher`]:
    /// once stopped, `Drop` writes nothing, so the last reader dropped late
    /// (e.g. by a replication task still awaiting an RPC) cannot persist an
    /// old `state.json` over a successor that reopened the directory.
    fence: Arc<FlusherStop>,
    dir: PathBuf,
    /// Open append handle on the *active* (last) segment. Replaced when the active
    /// segment rolls or is rewritten by `truncate`. `None` once the store is
    /// closed (#4828): NTFS refuses to move a directory while a file in it is
    /// open, and a reader openraft does not join may own the store for longer.
    active_file: Option<File>,
    /// Sealed + active segments, sorted by `start`; the last element is active.
    segments: Vec<SegMeta>,
    /// Serialized byte size of the active segment, for roll decisions.
    active_bytes: usize,
    /// Roll the active segment once `active_bytes` reaches this.
    seg_max_bytes: usize,
    /// All present (non-purged) log entries, keyed by index, for fast reads. Each
    /// carries its serialized byte length so purge/truncate can keep `log_bytes` in
    /// step without re-serializing.
    log: BTreeMap<u64, Stored>,
    /// Serialized byte footprint of the in-memory `log` (kept in step with it),
    /// published to the aggregate `nanobpm_raft_log_bytes` gauge for RSS-balloon
    /// attribution.
    log_bytes: usize,
    /// Serialized byte footprint of the entries currently *resident* in RAM (the
    /// subset of `log` whose `entry` is `Some`). Kept in step with demote/rehydrate
    /// and purge/truncate, and published to `nanobpm_raft_log_ram_bytes`. Held at
    /// or below `ram_budget` by the hot-window cache.
    ram_bytes: usize,
    /// Resident-RAM byte budget for retained log entries; `0` disables demotion.
    ram_budget: usize,
    /// Demotion frontier: every present index strictly below this has already been
    /// demoted (`entry == None`), so `enforce_ram_budget` only scans from here up.
    /// Invariant: nothing below it is ever resident (purge only drops below it;
    /// truncate only drops a recent suffix; append only adds above it).
    demote_scan_from: u64,
    /// Test-only: the largest resident footprint reached while `open` replayed
    /// the segments (before each per-segment demotion).
    #[cfg(test)]
    replay_peak_ram: usize,
    last_purged: Option<LogId>,
    /// The purge marker `state.json` records (#4497). Equal to `last_purged`
    /// unless the store is gated on a snapshot directory
    /// ([`RaftLogStore::gate_purge_on_snapshot`]); then it never passes the
    /// log id that directory's published snapshot covers.
    durable_purged: Option<LogId>,
    /// The snapshot directory a durable purge marker is gated on (#4497).
    purge_gate: Option<PathBuf>,
    /// `(segment start, byte end)` of the last entry `purge` dropped from the
    /// in-memory index (#4497). A truncate that rewrites that segment never cuts
    /// below this end: a purged prefix that is not yet durable is still
    /// replayed after a crash, so its bytes must survive.
    purged_floor: Option<(u64, usize)>,
    committed: Option<LogId>,
    /// What tells that the log is an unfinished copy of a leader's (#5131).
    copy: Option<CopyEvidence>,
    vote: Option<Vote>,
    /// Durability mode (`sync`/`async`), fixed at open from the environment.
    mode: DurabilityMode,
    /// Async flush thresholds (unused in sync mode).
    flush: AsyncFlush,
    /// Async only: bytes appended to the active segment since the last `fsync`.
    unsynced_bytes: usize,
    /// Async only: the committed/purge markers changed in memory but `state.json`
    /// has not yet been durably rewritten. The background flusher persists it.
    state_dirty: bool,
    /// Per-entry compression of appended segment records (`NANOBPMN_RAFT_LOG_COMPRESS`).
    /// Fixed at open. Reads stay codec-agnostic (frames are self-describing), so
    /// flipping this across a restart safely interleaves plaintext and framed records.
    compress: bool,
    /// Whether this store may coalesce its `sync`-mode `fsync`s onto the async
    /// cadence while [`RECOVERY_FSYNC_RELIEF`] is set (`NANOBPMN_RECOVERY_FSYNC_COALESCE`,
    /// default on). Fixed at open; also gates spawning the background flusher for
    /// a `sync` store so the relieved tail is bounded when the partition goes quiet.
    coalesce_capable: bool,
    /// Whether a `sync` store defers its *committed* marker to the background
    /// flusher instead of fsyncing `state.json` on every commit advance
    /// (`NANOBPMN_RAFT_DEFER_COMMITTED`, default off). Fixed at open. Does not relax
    /// log durability (appends still fsync inline) — see [`defer_committed_marker_enabled`].
    defer_committed: bool,
}

impl Inner {
    /// The active segment, or an error once the store is closed.
    fn active(&self) -> io::Result<&File> {
        self.active_file.as_ref().ok_or_else(closed_error)
    }

    /// Whether this store should acknowledge appends before `fsync` and defer the
    /// media barrier to the background flusher — i.e. behave like `async` mode.
    /// True when the base mode is `async`, or when a `sync` store is inside the
    /// recovery fsync-relief window (see [`RECOVERY_FSYNC_RELIEF`]). The vote is
    /// unaffected (always synchronous); only the log tail + committed marker are
    /// deferred, bounded by the flush cadence.
    fn async_durability(&self) -> bool {
        matches!(self.mode, DurabilityMode::Async)
            || (self.coalesce_capable && recovery_fsync_relief())
    }

    /// Demotes the coldest (lowest-index) resident entries to descriptor-only until
    /// the resident footprint is at or below `ram_budget`, keeping the most-recent
    /// entries in RAM for hot-path replication. A no-op when demotion is disabled
    /// (`ram_budget == 0`) or already within budget. Demotion just drops the in-RAM
    /// `Entry` (its bytes are already durably on disk in the segment file), so it
    /// does no I/O and never touches the fsync critical path.
    ///
    /// The single most-recent entry is always kept resident so a just-appended
    /// entry — the one steady-state replication needs — is never served from disk.
    fn enforce_ram_budget(&mut self) {
        let freed = demote_to_budget(
            &mut self.log,
            &mut self.ram_bytes,
            self.ram_budget,
            &mut self.demote_scan_from,
        );
        if freed > 0 {
            crate::metrics::raft_log_ram_delta(-(freed as i64));
        }
    }

    /// Rolls the active segment: seals the current one and opens a fresh
    /// `seg-<start>.ndjson` as the new active append target. Called when the active
    /// segment reaches `seg_max_bytes`, so a single segment never grows without
    /// bound and purge/truncate stay cheap.
    fn roll_active(&mut self, start: u64) -> io::Result<()> {
        let path = seg_path(&self.dir, start);
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        // A fresh empty file needs the directory entry itself to be durable.
        sync_dir(&self.dir)?;
        self.active_file = Some(file);
        self.active_bytes = 0;
        self.segments.push(SegMeta { start, last: None });
        Ok(())
    }

    /// Whether the log still holds, without a gap, every entry above the purge
    /// point up to `published`. It does for a snapshot BUILT from this log; it
    /// does not when a snapshot was INSTALLED past the end of the log.
    fn holds_log_through(&self, published: LogId) -> bool {
        let start = self.last_purged.map_or(0, |p| p.index.saturating_add(1));
        let covered = self.log.range(start..=published.index).count() as u64;
        covered == (published.index - start).saturating_add(1)
            && self
                .log
                .get(&published.index)
                .is_some_and(|s| s.log_id == published)
    }

    /// The first run of missing indices between the purge point and the end of
    /// the log.
    fn first_gap(&self) -> Option<std::ops::RangeInclusive<u64>> {
        let mut next = self.last_purged.map_or(0, |p| p.index.saturating_add(1));
        for &index in self.log.keys() {
            if index > next {
                return Some(next..=index - 1);
            }
            next = index.saturating_add(1);
        }
        None
    }

    /// Fails when the log has a gap, i.e. entries openraft must never apply
    /// across.
    fn refuse_uncovered_gap(&self) -> io::Result<()> {
        let Some(gap) = self.first_gap() else {
            return Ok(());
        };
        Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "the raft log in {} is missing entries {}..={}, and no published snapshot \
                 covers them; refusing to start this member rather than skip them. Its later \
                 entries may already be acknowledged, so do not delete the directory and rejoin \
                 as the same voter: restore it from a backup, or remove this member from the \
                 group and re-add it as a new learner",
                self.dir.display(),
                gap.start(),
                gap.end(),
            ),
        ))
    }

    /// Advances the durable purge marker as far as the purge gate allows and
    /// unlinks the sealed segments entirely at or below it. The caller persists
    /// the marker.
    fn advance_durable_purge(&mut self) {
        let Some(purged) = self.last_purged else {
            return;
        };
        self.durable_purged = match &self.purge_gate {
            None => Some(purged),
            Some(snapshots) => {
                let published = crate::raft::published_snapshot_log_id(snapshots);
                if published.is_some_and(|p| p.index >= purged.index) {
                    Some(purged)
                } else {
                    published.max(self.durable_purged)
                }
            }
        };
        // An entry above the DURABLE purge point is still replayed after a crash.
        let upto = self.durable_purged.map(|l| l.index);
        let seg_count = self.segments.len();
        let mut kept: Vec<SegMeta> = Vec::with_capacity(seg_count);
        for (i, seg) in std::mem::take(&mut self.segments).into_iter().enumerate() {
            let is_active = i + 1 == seg_count;
            let fully_purged = matches!((seg.last, upto), (Some(l), Some(u)) if l <= u);
            if fully_purged && !is_active {
                let _ = fs::remove_file(seg_path(&self.dir, seg.start));
            } else {
                kept.push(seg);
            }
        }
        self.segments = kept;
    }

    /// The markers `state.json` records.
    fn persisted_state(&self) -> PersistedState {
        PersistedState {
            last_purged: self.durable_purged,
            committed: self.committed,
            copy: self.copy,
        }
    }

    /// Async only: `fsync` the appended tail (if any) and durably persist the
    /// committed/purge markers (if changed) since the last flush. A no-op when
    /// nothing is outstanding, so the idle-tick path is cheap.
    fn flush_async(&mut self) -> io::Result<()> {
        if self.unsynced_bytes > 0 {
            timed_log_sync(self.active()?)?;
            self.unsynced_bytes = 0;
        }
        if self.state_dirty {
            let bytes = serde_json::to_vec(&self.persisted_state())?;
            atomic_write(&self.dir, &state_path(&self.dir), &bytes)?;
            self.state_dirty = false;
        }
        Ok(())
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        // Best-effort flush of any unfsynced async/relieved tail on shutdown so a
        // clean stop leaves nothing unfsynced. A no-op for a sync store outside
        // the relief window (its appends already fsynced inline, so nothing is
        // outstanding). A crashed (fenced) store writes nothing (#4497).
        // The write gate is held across the check AND the flush, so a crash's
        // `stop_and_join` (which takes the gate after raising the flag) waits
        // for a destructor flush already under way instead of returning while
        // it still writes over a successor's markers.
        let fence = Arc::clone(&self.fence);
        let mut gate = fence.writes.lock().unwrap_or_else(|e| e.into_inner());
        if !fence.is_stopped() {
            let _ = self.flush_async();
        }
        // Closed before `flush_and_close` is told the store is gone.
        self.active_file = None;
        *gate = true;
        fence.dropped.notify_all();
    }
}

/// A crash-durable Raft log store. Cloning shares the same underlying log (the
/// [`RaftLogReader`] handed to openraft is a clone), so all access is serialized
/// through a single [`Mutex`].
#[derive(Clone)]
pub struct RaftLogStore {
    inner: Arc<Mutex<Inner>>,
    /// Per-partition live (non-purged) log byte footprint, republished after every
    /// append/truncate/purge. The openraft `Raft` handle erases the concrete log
    /// store type, so the compaction governor cannot read `Inner::log_bytes`
    /// directly; this shared handle is the bridge it reads to make byte-based
    /// snapshot/compaction decisions for the partition.
    bytes: Arc<AtomicI64>,
    /// Stop-and-join handshake for the background flusher thread (#4497).
    flusher: Arc<FlusherStop>,
    /// Fixes the order of log I/O (append, truncate, purge, vote and committed
    /// writes, and range reads). Offloaded I/O moves its owned guard into the
    /// blocking task (see [`RaftLogStore::offload`]), so a cancelled future still
    /// holds the order until the I/O it started finishes: no later log I/O can
    /// overtake it, or block an async worker on `inner` behind it.
    ///
    /// Lock order: `io_order`, then `inner`. Never wait for `io_order` while
    /// holding `inner`.
    io_order: Arc<tokio::sync::Mutex<()>>,
    /// The appends and range reads not finished yet (#4711).
    io_watch: LogIoWatch,
    /// Test-only: offloaded appends and reads whose blocking task has started.
    #[cfg(test)]
    offloaded_started: Arc<AtomicU64>,
    /// Test-only: the log directory, so that [`append_gate`] can tell whether it
    /// holds this store without taking `inner`, which a test may hold (#4838).
    #[cfg(test)]
    gate_dir: Arc<Path>,
}

/// The stop-and-join handshake of a store's background flusher (#4497).
///
/// The flusher holds only a `Weak` to the store, but it can upgrade it just
/// before the owning member shuts down and then persist the old `state.json`
/// after a successor reopened the directory. A crash therefore stops it
/// explicitly and joins it: once [`stop_and_join`](Self::stop_and_join)
/// returns, the flusher writes nothing more, and the store holds no file open
/// and opens none for a log write or read, whoever still owns it (#4828).
#[derive(Default)]
pub struct FlusherStop {
    stopped: std::sync::atomic::AtomicBool,
    thread: Mutex<Option<std::thread::JoinHandle<()>>>,
    /// Held by a destructor flush across its fence check and its writes, so
    /// `stop_and_join` can drain a write already started (#4497). `true` once
    /// the destructor is through.
    writes: Mutex<bool>,
    /// Signals `writes` turning `true`.
    dropped: std::sync::Condvar,
    /// Held shared by a range read while it has a segment open, so
    /// `stop_and_join` can drain it (#4828).
    reads: std::sync::RwLock<()>,
    /// The store this handle stops; unset only in a bare test handle.
    store: std::sync::OnceLock<Weak<Mutex<Inner>>>,
}

impl FlusherStop {
    /// Test-only: one more owner of the store.
    #[cfg(test)]
    pub(crate) fn owner_for_test(&self) -> Option<Arc<dyn std::any::Any + Send + Sync>> {
        Some(self.store.get()?.upgrade()?)
    }

    pub(crate) fn is_stopped(&self) -> bool {
        self.stopped.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Closes the log for a planned retirement (#4684): makes everything the
    /// store still defers durable, then fences and joins its writers and closes
    /// its files. After `Ok`, the directory can be moved, replaced or reopened.
    /// After an error the store is still open and nothing may touch the
    /// directory. Idempotent: a store already stopped writes nothing. Blocks on
    /// disk I/O.
    pub(crate) fn flush_and_close(&self) -> io::Result<()> {
        match self.store.get().map(Weak::upgrade) {
            Some(Some(store)) => {
                let mut inner = store.lock().unwrap_or_else(|e| e.into_inner());
                if !self.is_stopped() {
                    inner.flush_async()?;
                    // Raised under the store lock, so nothing is deferred
                    // between the flush and the fence.
                    self.stopped
                        .store(true, std::sync::atomic::Ordering::SeqCst);
                }
            }
            // The last owner is dropping the store: let its flush finish
            // instead of fencing it off.
            Some(None) => {
                let gate = self.writes.lock().unwrap_or_else(|e| e.into_inner());
                drop(
                    self.dropped
                        .wait_while(gate, |done| !*done)
                        .unwrap_or_else(|e| e.into_inner()),
                );
            }
            None => {}
        }
        self.stop_and_join();
        Ok(())
    }

    /// Stops the flusher, waits for its thread to exit and closes the store's
    /// files. Idempotent.
    pub fn stop_and_join(&self) {
        self.stopped
            .store(true, std::sync::atomic::Ordering::SeqCst);
        // Hold the guard through `join()`: a concurrent caller then blocks
        // until the flusher has exited instead of seeing `None` and returning
        // while the old writer may still be persisting `state.json`.
        let mut guard = self.thread.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(handle) = guard.take() {
            let _ = handle.join();
        }
        drop(guard);
        // Close the active segment. An append under way finishes first.
        if let Some(store) = self.store.get().and_then(Weak::upgrade) {
            store.lock().unwrap_or_else(|e| e.into_inner()).active_file = None;
        }
        // Drain a range read under way; every later one sees `stopped`.
        drop(self.reads.write().unwrap_or_else(|e| e.into_inner()));
        // Drain a destructor flush that passed the fence check before the flag
        // was raised: once we hold the gate, every later writer sees `stopped`.
        drop(self.writes.lock().unwrap_or_else(|e| e.into_inner()));
    }
}

/// TEST-ONLY: asserts that this process holds no file open under `dir` (checked
/// on Linux only). NTFS refuses to move a directory while a file in it is open,
/// so a closed member must hold none, on every platform.
#[cfg(all(any(test, feature = "test-hooks"), target_os = "linux"))]
#[allow(clippy::expect_used, reason = "test helper")]
pub fn assert_no_open_files(dir: &Path) {
    let open: Vec<_> = fs::read_dir("/proc/self/fd")
        .expect("open files")
        .flatten()
        .filter_map(|fd| fs::read_link(fd.path()).ok())
        .filter(|path| path.starts_with(dir))
        .collect();
    assert!(open.is_empty(), "still open after the close: {open:?}");
}

/// TEST-ONLY: a no-op where open files cannot be listed; see the Linux version.
#[cfg(all(any(test, feature = "test-hooks"), not(target_os = "linux")))]
pub fn assert_no_open_files(_: &Path) {}

/// Records a purge the gate deferred, once the snapshot covering it is
/// published (#4497). Handed to the state machine, which publishes installs.
/// Holds the store weakly, so it never delays the store's drop.
pub(crate) struct DeferredPurge {
    inner: Weak<Mutex<Inner>>,
}

impl DeferredPurge {
    /// Makes the deferred part of the last purge durable up to the published
    /// snapshot. A no-op when nothing is deferred or the store is gone.
    pub(crate) fn complete(&self) -> io::Result<()> {
        let Some(inner) = self.inner.upgrade() else {
            return Ok(());
        };
        let mut inner = inner.lock().unwrap_or_else(|e| e.into_inner());
        if inner.fence.is_stopped() || inner.durable_purged == inner.last_purged {
            return Ok(());
        }
        inner.advance_durable_purge();
        inner.state_dirty = false;
        RaftLogStore::persist_state(&inner).map_err(io::Error::other)
    }
}

/// Reads and saves the [`CopyEvidence`] of one store (#5131). Holds the store
/// weakly, so it never delays the store's drop.
pub(crate) struct CopyEvidenceFile {
    inner: Weak<Mutex<Inner>>,
}

impl CopyEvidenceFile {
    pub(crate) fn read(&self) -> Option<CopyEvidence> {
        let inner = self.inner.upgrade()?;
        let inner = inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.copy
    }

    /// Returns once `copy` is on disk, whatever the durability mode.
    pub(crate) async fn save(&self, copy: Option<CopyEvidence>) -> io::Result<()> {
        let inner = self.inner.upgrade().ok_or_else(closed_error)?;
        // The store mutex is held through an append's fsync (#4590).
        tokio::task::spawn_blocking(move || {
            let mut inner = inner.lock().unwrap_or_else(|e| e.into_inner());
            if inner.fence.is_stopped() {
                return Err(closed_error());
            }
            inner.copy = copy;
            inner.state_dirty = true;
            inner.flush_async()
        })
        .await
        .map_err(io::Error::other)?
    }
}

/// The [`CopyEvidence`] in the log directory `dir`, without opening the store.
pub(crate) fn peek_copy_evidence(dir: &Path) -> io::Result<Option<CopyEvidence>> {
    let state: Option<PersistedState> = read_json(&state_path(dir))?;
    Ok(state.and_then(|s| s.copy))
}

fn log_path(dir: &Path) -> PathBuf {
    dir.join("log.ndjson")
}
fn vote_path(dir: &Path) -> PathBuf {
    dir.join("vote.json")
}
fn state_path(dir: &Path) -> PathBuf {
    dir.join("state.json")
}

/// Cheaply peek the durable `(committed, last_purged)` markers from a partition's
/// `state.json` WITHOUT opening the whole log store (no segment replay). Used by
/// the boot purge-hole detector ([`crate::raft::durable_log_has_purge_hole`]) to
/// decide whether hosting the partition from its on-disk log would trip openraft's
/// defensive `LogIndexNotFound` (the reapply range is purged) — in which case the
/// caller hosts a fresh receiver and installs a snapshot from the leader instead.
/// Any read/parse error is treated as "no markers" (returns `(None, None)`), which
/// yields "no hole" — the conservative choice that preserves the on-disk lineage.
pub fn peek_committed_and_purged(dir: &Path) -> (Option<LogId>, Option<LogId>) {
    let state: PersistedState = read_json(&state_path(dir))
        .ok()
        .flatten()
        .unwrap_or_default();
    (state.committed, state.last_purged)
}

/// Test-only env gate (#5282): names a file that holds how many milliseconds every
/// Raft-log fsync takes at least, read at each one, so that an e2e test can give a
/// running server a slow disk. Production never sets it.
pub const FSYNC_FLOOR_FILE_ENV: &str = "NANOBPMN_TEST_RAFT_FSYNC_FLOOR_MS_FILE";

/// Waits until an fsync that began at `started` took as long as
/// [`FSYNC_FLOOR_FILE_ENV`] asks for.
fn hold_to_test_floor(started: std::time::Instant) {
    static FLOOR: std::sync::LazyLock<Option<PathBuf>> =
        std::sync::LazyLock::new(|| std::env::var_os(FSYNC_FLOOR_FILE_ENV).map(PathBuf::from));
    let floor = FLOOR.as_ref().and_then(|f| fs::read_to_string(f).ok());
    if let Some(ms) = floor.and_then(|ms| ms.trim().parse().ok()) {
        let floor = std::time::Duration::from_millis(ms);
        std::thread::sleep(floor.saturating_sub(started.elapsed()));
    }
}

/// `sync_all()` a Raft-log data file, timing the barrier into the
/// `nanobpm_raft_fsync_seconds` histogram. This is the disk-saturation signal the
/// recovery admission throttle reads: on a failover node carrying a down peer's
/// partitions these barriers are what saturate the shared disk. Records the
/// elapsed time even on error (the barrier still consumed disk time).
fn timed_log_sync(file: &File) -> io::Result<()> {
    let t0 = std::time::Instant::now();
    let r = nano_server_storage::durable_fs::sync_file(file);
    hold_to_test_floor(t0);
    crate::metrics::observe_raft_fsync(t0.elapsed());
    r
}

/// Atomically replace `path`'s contents with `bytes`: write a sibling temp file,
/// `fsync` it, `rename` over the target, then `fsync` the directory.
fn atomic_write(dir: &Path, path: &Path, bytes: &[u8]) -> io::Result<()> {
    let tmp = path.with_extension("tmp");
    {
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp)?;
        f.write_all(bytes)?;
        nano_server_storage::durable_fs::sync_file(&f)?;
    }
    fs::rename(&tmp, path)?;
    sync_dir(dir)
}

/// Migrates a pre-segmentation `log.ndjson` into a `seg-<start>.ndjson` segment so
/// an in-place binary upgrade keeps its durable log. Renames the legacy file to a
/// segment named for its first entry's index; a no-op when the file is absent, and
/// a cleanup when segments already exist alongside it.
fn migrate_legacy_log(dir: &Path) -> io::Result<()> {
    let legacy = log_path(dir);
    if !legacy.exists() {
        return Ok(());
    }
    let has_segments = fs::read_dir(dir)?
        .filter_map(|e| e.ok())
        .any(|e| e.file_name().to_str().and_then(parse_seg_start).is_some());
    if has_segments {
        // Segments are authoritative; the legacy file is stale.
        let _ = fs::remove_file(&legacy);
        return Ok(());
    }
    let mut first: Option<u64> = None;
    let reader = BufReader::new(File::open(&legacy)?);
    for line in reader.lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let entry: Entry = serde_json::from_str(&line)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        first = Some(entry.log_id.index);
        break;
    }
    match first {
        Some(start) => {
            fs::rename(&legacy, seg_path(dir, start))?;
            sync_dir(dir)?;
        }
        None => {
            let _ = fs::remove_file(&legacy);
        }
    }
    Ok(())
}

/// A read handle on a durable log store's per-entry byte footprint, for the
/// compaction governor. Holds the store weakly, so it never keeps a dropped
/// store alive; a probe with no store (the volatile `MemLogStore`, or a dropped
/// store) reports `0`.
#[derive(Clone, Default)]
pub struct LogBytesProbe {
    inner: Option<std::sync::Weak<Mutex<Inner>>>,
}

impl LogBytesProbe {
    /// On-disk bytes of the retained entries a snapshot does NOT cover: every
    /// entry above `snapshot_index` (every retained entry when there is no
    /// snapshot). The retained window below the snapshot (`max_in_snapshot_log_to_keep`,
    /// which the P3 interim makes large) is excluded, so a governor keyed on
    /// this cannot re-trigger a snapshot just because the retained, already
    /// snapshotted prefix is large (#3404).
    pub fn bytes_after(&self, snapshot_index: Option<u64>) -> i64 {
        let Some(inner) = self.inner.as_ref().and_then(std::sync::Weak::upgrade) else {
            return 0;
        };
        let inner = inner.lock().unwrap_or_else(|e| e.into_inner());
        let from = match snapshot_index {
            Some(i) => i.saturating_add(1),
            None => 0,
        };
        let mut total = 0usize;
        for s in inner.log.range(from..).map(|(_, s)| s) {
            total = total.saturating_add(s.len);
        }
        i64::try_from(total).unwrap_or(i64::MAX)
    }
}

impl RaftLogStore {
    /// A [`LogBytesProbe`] on this store, for the compaction governor.
    pub fn bytes_probe(&self) -> LogBytesProbe {
        LogBytesProbe {
            inner: Some(Arc::downgrade(&self.inner)),
        }
    }

    /// Exact serialized JSON length of the largest retained (non-purged) entry,
    /// or 0 for an empty log. Startup uses it to refuse a reduced RPC cap the
    /// retained log could not replicate under (#2302 review).
    pub fn largest_retained_entry_bytes(&self) -> u64 {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let mut max = 0usize;
        for s in inner.log.values() {
            max = max.max(s.ram_len.saturating_sub(1));
        }
        u64::try_from(max).unwrap_or(u64::MAX)
    }

    /// A shared handle to this partition's live log byte footprint, kept current
    /// after every append/truncate/purge. Read by the compaction governor to make
    /// byte-based snapshot decisions (the openraft `Raft` handle hides the store
    /// type, so this is the only way to observe per-partition log bytes).
    pub fn bytes_handle(&self) -> Arc<AtomicI64> {
        self.bytes.clone()
    }

    /// The stop-and-join handle of this store's background flusher (#4497).
    pub fn flusher_handle(&self) -> Arc<FlusherStop> {
        self.flusher.clone()
    }

    /// This store's [`CopyEvidenceFile`].
    pub(crate) fn copy_evidence(&self) -> CopyEvidenceFile {
        CopyEvidenceFile {
            inner: Arc::downgrade(&self.inner),
        }
    }

    /// Core append path shared by the openraft [`RaftLogStorage::append`] trait
    /// method and the `#[cfg(test)]` [`Self::append_for_test`] adapter: acquire
    /// the (poison-recovering) `inner` lock, then serialize, roll, write, fsync
    /// per durability mode, index, account and demote each entry. The `IOFlushed`
    /// acknowledgement stays in the trait method (the raft core owns that
    /// callback), so this is deliberately callback-free. Keeping it the single
    /// source of truth means both callers — production replication and the poison
    /// regression — exercise the identical durable mutation, fsync barrier,
    /// metric accounting and lock-recovery logic; there is no second copy to drift.
    fn append_entries<I>(&mut self, entries: I) -> io::Result<()>
    where
        I: IntoIterator<Item = Entry>,
    {
        #[cfg(test)]
        append_thread_probe::note_append_on_this_thread();
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.active()?;
        // Under the lock, where a slow disk stalls a real append.
        #[cfg(test)]
        append_gate::wait(&self.gate_dir);
        let mut added = 0i64;
        let mut new_bytes = 0usize;
        let mut new_ram = 0usize;
        for entry in entries {
            let mut json = Vec::new();
            serde_json::to_writer(&mut json, &entry)?;
            // Uncompressed in-RAM footprint (plaintext `JSON + '\n'`), captured before
            // the compress branch may reframe/extend `json`. This — not the possibly
            // compressed on-disk `len` — is what the resident `entry` copy actually
            // costs, so it drives the RAM budget/metric.
            let ram_len = json.len() + 1;
            // Compress large entries into a self-describing frame when enabled; small
            // entries (and the disabled path) stay verbatim as `json + '\n'`. `len` is
            // the physical on-disk record length either way, so the offset/roll/demote
            // bookkeeping below is codec-agnostic.
            let line = if inner.compress {
                frame_entry(&json).unwrap_or_else(|| {
                    json.push(b'\n');
                    json
                })
            } else {
                json.push(b'\n');
                json
            };
            let len = line.len();
            let index = entry.log_id.index;
            let log_id = entry.log_id;

            // Roll to a fresh segment once the active one is full (and non-empty, so
            // a single oversized entry still lands somewhere). The outgoing segment
            // is fsynced before the switch so a sealed segment is always durable
            // regardless of durability mode.
            if inner.active_bytes > 0 && inner.active_bytes + len > inner.seg_max_bytes {
                timed_log_sync(inner.active()?)?;
                inner.unsynced_bytes = 0;
                inner.roll_active(index)?;
            }

            // Record where this entry's line lands (post-roll) so it can later be
            // demoted to descriptor-only and read back from the segment file.
            let seg_start = inner.segments.last().map(|s| s.start).unwrap_or(index);
            let offset = inner.active_bytes;
            inner.active()?.write_all(&line)?;
            inner.active_bytes += len;
            if let Some(seg) = inner.segments.last_mut() {
                seg.last = Some(index);
            }
            inner.log.insert(
                index,
                Stored {
                    log_id,
                    len,
                    ram_len,
                    seg_start,
                    offset,
                    entry: Some(entry),
                },
            );
            inner.log_bytes += len;
            inner.ram_bytes += ram_len;
            inner.unsynced_bytes += len;
            new_bytes += len;
            new_ram += ram_len;
            added += 1;
            crate::metrics::raft_log_entry_appended(len);
        }
        match inner.async_durability() {
            // Sync: fsync before acknowledging — a flushed entry is power-loss
            // durable. The media barrier (an `F_FULLFSYNC` on macOS) is on the
            // critical path of every replication round.
            false => {
                timed_log_sync(inner.active()?)?;
                inner.unsynced_bytes = 0;
            }
            // Async (base mode, or a sync store inside the recovery fsync-relief
            // window): the bytes are in the page cache (process-crash durable);
            // acknowledge now and let the background flusher amortise the fsync.
            // A byte-bounded inline flush caps the unfsynced window under a flood,
            // when the periodic tick alone could fall behind.
            true => {
                if inner.unsynced_bytes >= inner.flush.max_bytes {
                    timed_log_sync(inner.active()?)?;
                    inner.unsynced_bytes = 0;
                }
            }
        }
        crate::metrics::raft_log_delta(added, new_bytes as i64);
        crate::metrics::raft_log_ram_delta(new_ram as i64);
        // Demote the cold tail back under the RAM budget (O(1) in-memory drops; the
        // bytes are already durably on disk). Off the fsync path above.
        inner.enforce_ram_budget();
        self.bytes.store(inner.log_bytes as i64, Ordering::Relaxed);
        Ok(())
    }

    /// Runs [`Self::append_entries`] on the blocking pool (#4590). The durable
    /// write serializes, maybe compresses and fsyncs every entry: for a very large
    /// command that is CPU and disk work counted in seconds. Run inline, it
    /// blocks the RaftCore task and the tokio worker it shares with every other
    /// partition's Raft core and RPC handlers, so a healthy follower misses the
    /// leader's 1 s AppendEntries deadline on unrelated partitions, and a leader
    /// stalled the same way misses its heartbeats and loses leadership. openraft
    /// awaits each append before the next log I/O. Dropping this future (core
    /// shutdown or restart) does not stop a started blocking write: see
    /// [`Self::offload`].
    async fn append_offloaded(&self, entries: Vec<Entry>) -> io::Result<()> {
        self.offload(move |store| store.append_entries(entries))
            .await
    }

    /// Tells whether this log's I/O hangs.
    pub(crate) fn io_watch(&self) -> LogIoWatch {
        self.io_watch.clone()
    }

    /// Runs blocking log I/O on the blocking pool, in `io_order`. The task owns the
    /// order guard, so even if this future is dropped, all other log I/O waits
    /// (asynchronously) until `io` has finished, instead of blocking an async
    /// worker on the store mutex `io` holds.
    async fn offload<T: Send + 'static>(
        &self,
        io: impl FnOnce(&mut Self) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        let order = Arc::clone(&self.io_order).lock_owned().await;
        let mut store = self.clone();
        tokio::task::spawn_blocking(move || {
            let _order = order;
            #[cfg(test)]
            store.offloaded_started.fetch_add(1, Ordering::SeqCst);
            io(&mut store)
        })
        .await
        .map_err(|e| io::Error::other(format!("raft log I/O task: {e}")))?
    }

    /// Test-only: populate a store through the exact production durable mutation
    /// path by delegating to [`Self::append_entries`] (the same lock acquisition,
    /// write, fsync, indexing and accounting the openraft `append` trait method
    /// drives), minus only the `pub(crate)` `IOFlushed` callback the raft core
    /// supplies. Because it shares `append_entries`, the poison regression that
    /// drives it genuinely covers the production append lock — reverting that lock
    /// to `.unwrap()` makes the regression fail.
    #[cfg(test)]
    pub(crate) fn append_for_test(&mut self, entries: &[Entry]) -> io::Result<()> {
        self.append_entries(entries.iter().cloned())
    }

    /// Test-only: puts every appended entry in its own segment, so each purged
    /// entry is one segment unlink.
    #[cfg(test)]
    pub(crate) fn roll_every_entry_for_test(&self) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .seg_max_bytes = 1;
    }

    /// Test-only: whether an append would DEFER its `fsync` (coalesce onto the
    /// async cadence) rather than fsync inline right now, given the store's mode,
    /// `coalesce_capable`, and the live recovery-relief flag. Mirrors the exact
    /// predicate the `append`/`save_committed` fsync paths branch on.
    #[cfg(test)]
    fn would_defer_fsync(&self) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .async_durability()
    }

    /// Test-only: force `coalesce_capable` on/off without touching the process
    /// environment (which would race other parallel tests that `open()` a store).
    #[cfg(test)]
    fn force_coalesce_capable(&self, on: bool) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .coalesce_capable = on;
    }

    /// Test-only: force the sync-mode committed-marker deferral on/off without
    /// touching the process environment.
    #[cfg(test)]
    fn force_defer_committed(&self, on: bool) {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .defer_committed = on;
    }

    /// Test-only: whether the committed/purge markers are dirty in memory (awaiting
    /// a background-flusher persist to `state.json`).
    #[cfg(test)]
    fn is_state_dirty(&self) -> bool {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .state_dirty
    }

    /// Test-only: run one background-flusher pass synchronously.
    #[cfg(test)]
    fn flush_now(&self) -> io::Result<()> {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .flush_async()
    }

    /// Gates this store's DURABLE purge marker on the snapshot published in
    /// `snapshot_dir` (#4497): a purge beyond the log id that snapshot covers
    /// is applied in memory but recorded on disk only up to it, so a crash
    /// between openraft's install-time purge and the install's publication
    /// recovers the log the published state still needs. The install records
    /// the remainder as soon as it has published ([`DeferredPurge`]).
    ///
    /// A crash between those two steps leaves the published snapshot ahead of
    /// a log with a gap below it. The deferred purge is then completed here,
    /// before openraft reads the log state (it would otherwise read the gap).
    /// Entries a snapshot merely covers are NOT purged: a snapshot built from
    /// this log keeps its configured tail (`max_in_snapshot_log_to_keep`).
    ///
    /// Any gap left after that is one no published snapshot covers, and the
    /// boot is refused with an error naming it. openraft would not reliably
    /// notice: it could skip the missing entries and diverge from its peers.
    /// Nothing is repaired here, on purpose. The entries above the gap may
    /// already be acknowledged to a leader and counted in its quorum, so
    /// dropping them (or hosting a fresh receiver in place of this log) and
    /// voting again could lose a committed entry. An operator restores the
    /// directory, or removes the member and re-adds it as a new learner.
    pub fn gate_purge_on_snapshot(&self, snapshot_dir: PathBuf) -> io::Result<()> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let published = crate::raft::published_snapshot_log_id(&snapshot_dir);
        inner.purge_gate = Some(snapshot_dir);
        if let Some(published) = published {
            self.complete_interrupted_purge(&mut inner, published)?;
        }
        inner.refuse_uncovered_gap()
    }

    /// The boot-time half of the deferred purge (see
    /// [`Self::gate_purge_on_snapshot`]).
    fn complete_interrupted_purge(&self, inner: &mut Inner, published: LogId) -> io::Result<()> {
        if inner
            .last_purged
            .is_some_and(|p| p.index >= published.index)
            || inner.holds_log_through(published)
        {
            return Ok(());
        }
        // The entries the snapshot does not cover must continue it without a
        // hole; otherwise nothing is purged and the boot is refused.
        let continues = inner
            .log
            .range(published.index + 1..)
            .next()
            .is_none_or(|(i, _)| *i == published.index + 1);
        if continues {
            self.purge_inner(inner, published)
                .map_err(io::Error::other)?;
        }
        Ok(())
    }

    /// The deferred-purge completion the member's state machine runs once an
    /// install has published its snapshot (#4497).
    pub(crate) fn deferred_purge(&self) -> DeferredPurge {
        DeferredPurge {
            inner: Arc::downgrade(&self.inner),
        }
    }

    /// Drops every entry up to and including `log_id` from the in-memory index,
    /// advances the durable purge marker as far as the gate allows and
    /// persists it.
    #[allow(clippy::result_large_err)]
    fn purge_inner(&self, inner: &mut Inner, log_id: LogId) -> Result<(), StorageError> {
        inner.active().map_err(io_err)?;
        let before_entries = inner.log.len() as i64;
        let before_bytes = inner.log_bytes as i64;
        inner.last_purged = Some(log_id);
        let keep = inner.log.split_off(&(log_id.index + 1));
        let dropped = std::mem::replace(&mut inner.log, keep);
        if let Some(stored) = dropped.values().next_back() {
            inner.purged_floor = Some((stored.seg_start, stored.offset + stored.len));
        }
        let dropped_bytes: usize = dropped.values().map(|s| s.len).sum();
        let dropped_ram: usize = dropped
            .values()
            .filter(|s| s.entry.is_some())
            .map(|s| s.ram_len)
            .sum();
        inner.log_bytes = inner.log_bytes.saturating_sub(dropped_bytes);
        inner.ram_bytes = inner.ram_bytes.saturating_sub(dropped_ram);
        crate::metrics::raft_log_ram_delta(-(dropped_ram as i64));
        // #4497: openraft (0.9) issues the purge a snapshot INSTALL covers
        // before the state machine has published that snapshot. Recording it
        // durably at once would leave, after a crash mid-install, a log purged
        // past every recovery point (openraft refuses to boot on it).
        inner.advance_durable_purge();
        crate::metrics::raft_log_delta(
            inner.log.len() as i64 - before_entries,
            inner.log_bytes as i64 - before_bytes,
        );
        self.bytes.store(inner.log_bytes as i64, Ordering::Relaxed);
        // Persist the durable purge marker (a small atomic write whose directory
        // fsync also makes the segment unlinks durable). No log rewrite.
        inner.state_dirty = false;
        Self::persist_state(inner)
    }

    /// The last log id this store holds: its last entry, else its purge point.
    pub fn last_log_id(&self) -> Option<LogId> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner
            .log
            .values()
            .next_back()
            .map(|s| s.log_id)
            .or(inner.last_purged)
    }

    /// The newest membership entry this store holds, committed or not. `None`
    /// when no retained entry is one: the snapshot then carries it.
    pub(crate) fn last_membership(&self) -> io::Result<Option<StoredMembership>> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        for s in inner.log.values().rev() {
            let read;
            let entry = match &s.entry {
                Some(entry) => entry,
                None => {
                    inner.active()?;
                    read = read_entry_at(&inner.dir, s.seg_start, s.offset, s.len)?;
                    &read
                }
            };
            if let EntryPayload::Membership(m) = &entry.payload {
                return Ok(Some(StoredMembership::new(Some(s.log_id), m.clone())));
            }
        }
        Ok(None)
    }

    /// Opens (creating if absent) a durable log store rooted at `dir`, replaying
    /// any existing `seg-*.ndjson` segments (or a legacy `log.ndjson`), `vote.json`
    /// and `state.json` to reconstruct the in-memory index, the persisted vote and
    /// the purge/commit markers.
    pub fn open(dir: impl AsRef<Path>) -> io::Result<Self> {
        Self::open_with_budget(dir, ram_budget_from_env())
    }

    /// [`open`](Self::open) with an explicit resident-RAM budget (`0` disables
    /// demotion).
    fn open_with_budget(dir: impl AsRef<Path>, ram_budget: usize) -> io::Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        // An acknowledged entry is lost with the directory that holds it.
        nano_server_storage::marker_files::create_member_dir(&dir)?;

        let vote: Option<Vote> = read_json(&vote_path(&dir))?;
        let state: PersistedState = read_json(&state_path(&dir))?.unwrap_or_default();
        let purged_upto = state.last_purged.map(|l| l.index);

        // Migrate a legacy single-file `log.ndjson` (pre-segmentation format) into a
        // segment named for its first entry's index, so an in-place binary upgrade
        // keeps its durable log.
        migrate_legacy_log(&dir)?;

        // Discover segment files, sorted by start index.
        let mut starts: Vec<u64> = Vec::new();
        for ent in fs::read_dir(&dir)? {
            let ent = ent?;
            if let Some(start) = ent.file_name().to_str().and_then(parse_seg_start) {
                starts.push(start);
            }
        }
        starts.sort_unstable();

        // Replay every segment into the in-memory index. Entries at or below the
        // durable `last_purged` marker are physically present (deletion is
        // best-effort) but filtered out here so a crash mid-purge never resurrects
        // purged entries. A sealed segment entirely at or below the marker is pure
        // garbage — unlink it now to reclaim the space.
        //
        // The resident-RAM budget is enforced while replaying, after each
        // record: older entries are kept as disk references (`entry == None`),
        // so peak decoded memory is the budget plus one entry, not a segment
        // (which, compressed, can decode far past its on-disk size) and not the
        // whole retained log (#3404).
        let mut log: BTreeMap<u64, Stored> = BTreeMap::new();
        let mut log_bytes: usize = 0;
        let mut ram_total: usize = 0;
        let mut demote_scan_from: u64 = 0;
        #[cfg(test)]
        let mut replay_peak_ram: usize = 0;
        let mut segments: Vec<SegMeta> = Vec::new();
        let mut active_bytes: usize = 0;
        for (pos, &start) in starts.iter().enumerate() {
            let is_last = pos + 1 == starts.len();
            let path = seg_path(&dir, start);
            let mut last: Option<u64> = None;
            let seg_bytes = scan_segment_each(&path, |r| {
                last = Some(r.index);
                if purged_upto.map(|p| r.index > p).unwrap_or(true) {
                    log_bytes += r.len;
                    ram_total += r.ram_len;
                    log.insert(
                        r.index,
                        Stored {
                            log_id: r.log_id,
                            len: r.len,
                            ram_len: r.ram_len,
                            seg_start: start,
                            offset: r.offset,
                            entry: Some(r.entry),
                        },
                    );
                    #[cfg(test)]
                    {
                        replay_peak_ram = replay_peak_ram.max(ram_total);
                    }
                    demote_to_budget(&mut log, &mut ram_total, ram_budget, &mut demote_scan_from);
                }
                Ok(())
            })?;
            let fully_purged = matches!((last, purged_upto), (Some(l), Some(p)) if l <= p);
            if fully_purged && !is_last {
                let _ = fs::remove_file(&path);
                continue;
            }
            if is_last {
                active_bytes = seg_bytes;
            }
            segments.push(SegMeta { start, last });
        }

        // Ensure there is always an active segment to append to.
        if segments.is_empty() {
            segments.push(SegMeta {
                start: 0,
                last: None,
            });
            active_bytes = 0;
        }
        let active_start = segments.last().map(|s| s.start).unwrap_or(0);
        let active_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(seg_path(&dir, active_start))?;

        let mode = durability_mode_from_env();
        let entries = log.len() as i64;
        let fence = Arc::new(FlusherStop::default());
        #[cfg(test)]
        let gate_dir = Arc::from(dir.as_path());
        let store = Self {
            inner: Arc::new(Mutex::new(Inner {
                fence: Arc::clone(&fence),
                dir,
                active_file: Some(active_file),
                segments,
                active_bytes,
                seg_max_bytes: seg_max_bytes_from_env(),
                log,
                log_bytes,
                ram_bytes: ram_total,
                ram_budget,
                demote_scan_from,
                #[cfg(test)]
                replay_peak_ram,
                last_purged: state.last_purged,
                durable_purged: state.last_purged,
                purge_gate: None,
                purged_floor: None,
                committed: state.committed,
                copy: state.copy,
                vote,
                mode,
                flush: async_flush_from_env(),
                unsynced_bytes: 0,
                state_dirty: false,
                compress: raft_log_compress_from_env(),
                coalesce_capable: recovery_coalesce_enabled(),
                defer_committed: defer_committed_marker_enabled(),
            })),
            bytes: Arc::new(AtomicI64::new(log_bytes as i64)),
            flusher: fence,
            io_order: Arc::new(tokio::sync::Mutex::new(())),
            io_watch: LogIoWatch::default(),
            #[cfg(test)]
            offloaded_started: Arc::default(),
            #[cfg(test)]
            gate_dir,
        };
        let _ = store.flusher.store.set(Arc::downgrade(&store.inner));
        crate::metrics::raft_log_delta(entries, log_bytes as i64);
        crate::metrics::raft_log_ram_delta(ram_total as i64);
        // A recovered tail loads fully resident; demote its cold prefix so a
        // restart under a large-payload workload does not re-balloon RAM.
        store
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .enforce_ram_budget();

        // The async flusher bounds the unfsynced window when the partition goes
        // quiet (an idle follower would otherwise hold an unflushed tail
        // indefinitely). It is needed in `async` mode, and also for a `sync`
        // store that may enter the recovery fsync-relief window: the ticker
        // fsyncs the coalesced tail within `flush.interval`. It holds a `Weak`,
        // so it exits once the Raft instance drops the store; a crash also
        // stops and joins it explicitly (`FlusherStop`, #4497). When neither applies it is not spawned, so
        // a pure `sync` store with coalescing disabled keeps its exact prior
        // thread model (no background flusher, every append fsynced inline).
        if mode == DurabilityMode::Async
            || recovery_coalesce_enabled()
            || defer_committed_marker_enabled()
        {
            store.spawn_flusher();
        }

        Ok(store)
    }

    /// Spawns the async-durability background flusher (async mode only). Wakes
    /// every `flush.interval` and `fsync`s the appended tail / persists the
    /// committed marker if anything is outstanding. Exits when the last strong
    /// reference to the store is dropped.
    fn spawn_flusher(&self) {
        let weak: Weak<Mutex<Inner>> = Arc::downgrade(&self.inner);
        let interval = {
            let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.flush.interval
        };
        let stop = Arc::clone(&self.flusher);
        let thread_stop = Arc::clone(&stop);
        let spawned = std::thread::Builder::new()
            .name("nanobpmn-raft-log-flusher".into())
            .spawn(move || {
                loop {
                    std::thread::sleep(interval);
                    if thread_stop.is_stopped() {
                        break; // crashed member: write nothing more
                    }
                    let Some(inner) = weak.upgrade() else {
                        break; // store dropped — stop ticking
                    };
                    let mut inner = inner.lock().unwrap_or_else(|e| e.into_inner());
                    // Re-check under the store lock: a stop raced past the
                    // first check must not persist into a reopened directory.
                    if thread_stop.is_stopped() {
                        break;
                    }
                    if let Err(e) = inner.flush_async() {
                        tracing::error!(
                            "raft log flusher fsync failed: {e}; aborting to avoid \
                             serving non-durable replicated state"
                        );
                        std::process::abort();
                    }
                }
            })
            .ok();
        *stop.thread.lock().unwrap_or_else(|e| e.into_inner()) = spawned;
    }

    /// Rebuilds the on-disk segments from the in-memory index after a `truncate`
    /// removed a tail of entries. Only the (at most one) segment straddling the
    /// truncation point is rewritten and any segments entirely above it are
    /// unlinked, so the cost is bounded by a single segment — not the whole log.
    #[allow(clippy::result_large_err)]
    fn rewrite_after_truncate(inner: &mut Inner, since: u64) -> Result<(), StorageError> {
        // Drop segments that start at or after the truncation point (fully removed).
        let mut kept: Vec<SegMeta> = Vec::new();
        for seg in std::mem::take(&mut inner.segments) {
            if seg.start >= since {
                let _ = fs::remove_file(seg_path(&inner.dir, seg.start));
            } else {
                kept.push(seg);
            }
        }
        // If nothing survives, start a fresh active segment at the truncation point.
        if kept.is_empty() {
            let path = seg_path(&inner.dir, since);
            let file = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&path)
                .map_err(io_err)?;
            nano_server_storage::durable_fs::sync_file(&file).map_err(io_err)?;
            sync_dir(&inner.dir).map_err(io_err)?;
            inner.active_file = Some(file);
            inner.active_bytes = 0;
            inner.unsynced_bytes = 0;
            inner.segments = vec![SegMeta {
                start: since,
                last: None,
            }];
            return Ok(());
        }
        // Rewrite the straddling (now last-kept) segment down to just its surviving
        // prefix. The kept entries are a prefix of the segment written at unchanged
        // byte offsets, so we truncate the file to the end of the last survivor
        // rather than re-serializing — which also avoids rehydrating any demoted
        // (descriptor-only) entries and keeps every `Stored.offset` valid.
        let Some(active) = kept.last() else {
            // Unreachable: the empty case returned above with a fresh segment.
            // Guard anyway so a refactor can never turn this into a panic.
            return Err(io_err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "rewrite_after_truncate: no surviving segment",
            )));
        };
        let active_start = active.start;
        let path = seg_path(&inner.dir, active_start);
        let mut cut = match inner.purged_floor {
            Some((seg, end)) if seg == active_start => end,
            _ => 0usize,
        };
        // A preserved purged prefix (no surviving live entry) is bounded by the
        // in-memory purge point, so record it as the segment's last index: a
        // later durable purge can then reclaim the segment once it is sealed.
        let mut last: Option<u64> = match inner.purged_floor {
            Some((seg, _)) if seg == active_start => inner.last_purged.map(|l| l.index),
            _ => None,
        };
        for (idx, stored) in inner.log.range(active_start..) {
            cut = stored.offset + stored.len;
            last = Some(*idx);
        }
        let existing = fs::read(&path).map_err(io_err)?;
        let cut = cut.min(existing.len());
        atomic_write(&inner.dir, &path, &existing[..cut]).map_err(io_err)?;
        let active_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .map_err(io_err)?;
        inner.active_file = Some(active_file);
        inner.active_bytes = cut;
        inner.unsynced_bytes = 0;
        let n = kept.len();
        kept[n - 1].last = last;
        inner.segments = kept;
        Ok(())
    }

    #[allow(clippy::result_large_err)]
    fn persist_state(inner: &Inner) -> Result<(), StorageError> {
        inner.active().map_err(io_err)?;
        let bytes = serde_json::to_vec(&inner.persisted_state()).map_err(io_err)?;
        atomic_write(&inner.dir, &state_path(&inner.dir), &bytes).map_err(io_err)
    }
}

/// Reads back a single demoted log entry from its on-disk segment: seeks to the
/// recorded `offset` in `seg-<seg_start>.ndjson`, reads exactly `len` bytes (the
/// physical record — a plaintext JSON line with its trailing `\n`, or a compressed
/// frame), and deserializes it. The bytes were written by `append`; on the same
/// process they are visible via the page cache even before an fsync, so a demoted
/// entry is always readable while live.
fn read_entry_at(dir: &Path, seg_start: u64, offset: usize, len: usize) -> io::Result<Entry> {
    let path = seg_path(dir, seg_start);
    let mut f = File::open(&path)?;
    f.seek(SeekFrom::Start(offset as u64))?;
    let mut buf = vec![0u8; len];
    f.read_exact(&mut buf)?;
    // The record is either a plaintext JSON line (with trailing newline) or a
    // self-describing compressed frame; `entry_from_record` handles both.
    entry_from_record(&buf)
}

/// Reads and deserializes a JSON file, returning `None` if it does not exist.
fn read_json<T: for<'de> Deserialize<'de>>(path: &Path) -> io::Result<Option<T>> {
    match fs::read(path) {
        Ok(bytes) if bytes.is_empty() => Ok(None),
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

/// Maps any `io`/serde error into an openraft read/write storage error.
fn io_err<E: std::error::Error + 'static>(e: E) -> StorageError {
    StorageError::write(err_source(&e))
}

/// One entry of a planned range read: a resident clone, or where to read it.
enum PlannedRead {
    Ram(Entry),
    Disk {
        index: u64,
        seg_start: u64,
        offset: usize,
        len: usize,
    },
}

impl RaftLogStore {
    /// Snapshots `range` under the lock into resident clones or (segment, offset,
    /// len) descriptors, so [`Self::read_planned`] rehydrates demoted entries
    /// without serialising appends behind the store mutex.
    fn plan_read<RB: RangeBounds<u64>>(&self, range: &RB) -> Vec<PlannedRead> {
        // Guard against a degenerate (inverted/empty) range before touching
        // the BTreeMap, which would otherwise panic and take the node down.
        // See `crate::raft::clamp_log_range`.
        let Some(bounds) = crate::raft::clamp_log_range(range) else {
            return Vec::new();
        };
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner
            .log
            .range(bounds)
            .map(|(&index, s)| match &s.entry {
                Some(e) => PlannedRead::Ram(e.clone()),
                None => PlannedRead::Disk {
                    index,
                    seg_start: s.seg_start,
                    offset: s.offset,
                    len: s.len,
                },
            })
            .collect()
    }

    /// Reads the planned entries. The lock is not held, so a purge may unlink a
    /// segment first (#4552). Its entries are then absent, as if the range had
    /// been read after the purge. That is not a storage error, which would be
    /// fatal to the Raft core.
    fn read_planned(&self, planned: Vec<PlannedRead>) -> io::Result<Vec<Entry>> {
        let dir = {
            let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.dir.clone()
        };
        let mut out = Vec::with_capacity(planned.len());
        for r in planned {
            match r {
                PlannedRead::Ram(e) => out.push(e),
                PlannedRead::Disk {
                    index,
                    seg_start,
                    offset,
                    len,
                } => match self.read_from_disk(&dir, seg_start, offset, len) {
                    Ok(e) => out.push(e),
                    // A purge drops a prefix, so everything read so far is gone too.
                    Err(e) if e.kind() == io::ErrorKind::NotFound && self.is_purged(index) => {
                        out.clear();
                    }
                    Err(e) => return Err(e),
                },
            }
        }
        Ok(out)
    }

    /// [`read_entry_at`], unless the store is closed. The close waits for it.
    fn read_from_disk(
        &self,
        dir: &Path,
        seg_start: u64,
        offset: usize,
        len: usize,
    ) -> io::Result<Entry> {
        let _open = self.flusher.reads.read().unwrap_or_else(|e| e.into_inner());
        if self.flusher.is_stopped() {
            return Err(closed_error());
        }
        read_entry_at(dir, seg_start, offset, len)
    }

    fn is_purged(&self, index: u64) -> bool {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.last_purged.is_some_and(|p| index <= p.index)
    }
}

/// Polls `io` once, so it takes its place in the `io_order` queue (tokio mutexes
/// are FIFO), then lets it finish on its own task if it is not done yet. `done`
/// gets the result either way.
async fn queue_then_detach<T: Send + 'static>(
    io: impl Future<Output = T> + Send + 'static,
    done: impl FnOnce(T) + Send + 'static,
) {
    // Unconstrained: a task out of tokio's cooperative budget gets `Pending` from
    // the first poll WITHOUT a place in the queue.
    let mut io = Box::pin(tokio::task::unconstrained(io));
    match std::future::poll_fn(|cx| Poll::Ready(io.as_mut().poll(cx))).await {
        Poll::Ready(result) => done(result),
        Poll::Pending => {
            tokio::spawn(async move { done(io.await) });
        }
    }
}

fn missing_entries(what: std::fmt::Arguments<'_>) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("the raft log is missing {what}; refusing to read across the gap"),
    )
}

/// Fails when `entries` are not consecutive. A range may lack its ends (purged,
/// or not appended yet), never its middle.
fn check_no_hole(entries: &[Entry]) -> io::Result<()> {
    for pair in entries.windows(2) {
        if let [a, b] = pair
            && a.log_id.index.checked_add(1) != Some(b.log_id.index)
        {
            return Err(missing_entries(format_args!(
                "the entries between {} and {}",
                a.log_id.index, b.log_id.index
            )));
        }
    }
    Ok(())
}

/// Fails unless the (consecutive) `entries` reach both ends `range` names.
fn check_complete(range: &impl RangeBounds<u64>, entries: &[Entry]) -> io::Result<()> {
    use std::ops::Bound;
    let start = match range.start_bound() {
        Bound::Included(&i) => i,
        Bound::Excluded(&i) => i.saturating_add(1),
        Bound::Unbounded => return Ok(()),
    };
    let end = match range.end_bound() {
        Bound::Included(&i) => i.saturating_add(1),
        Bound::Excluded(&i) => i,
        Bound::Unbounded => return Ok(()),
    };
    let first = entries.first().map(|e| e.log_id.index);
    let next = entries.last().map(|e| e.log_id.index.saturating_add(1));
    if start >= end || (first == Some(start) && next == Some(end)) {
        return Ok(());
    }
    Err(missing_entries(format_args!(
        "entries of {start}..{end} (got {first:?} up to {next:?}, exclusive)"
    )))
}

impl RaftLogStore {
    /// Records the committed marker. The caller holds `io_order`.
    fn write_committed(&self, committed: Option<LogId>) -> io::Result<()> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.committed = committed;
        // Defer the committed marker to the background flusher when either the store
        // is behaving as `async` (base async mode or the recovery fsync-relief
        // window), or the sync-mode committed-marker deferral is enabled. The marker
        // is an *optional* openraft optimisation (re-derived from the log +
        // membership on restart), so deferring it never affects safety; it removes
        // the per-commit `state.json` fsync + dir-fsync. The log-append fsync (which
        // gates client acks) and the safety-critical purge marker are unaffected.
        match inner.async_durability() || inner.defer_committed {
            // Sync (no deferral): persist the committed marker durably now.
            false => Ok(Self::persist_state(&inner)?),
            // Deferred: the background flusher persists it within the flush cadence.
            true => {
                inner.state_dirty = true;
                Ok(())
            }
        }
    }
}

impl RaftLogReader<RaftConfig> for RaftLogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry>, io::Error> {
        // The store mutex is held through an offloaded append's fsync (#4590),
        // and disk rehydration is blocking I/O: run the whole read (lock
        // acquisition included) on the blocking pool, never on the async worker.
        // It holds `io_order`, so a concurrent vote or committed write awaits it
        // instead of blocking its worker on the store mutex.
        let _pending = self.io_watch.begin();
        let bounds = (range.start_bound().cloned(), range.end_bound().cloned());
        #[cfg(test)]
        append_gate::wait_to_read(&self.gate_dir, bounds.0).await;
        self.offload(move |store| {
            let entries = store.read_planned(store.plan_read(&bounds))?;
            check_no_hole(&entries)?;
            Ok(entries)
        })
        .await
    }

    /// The replication read. A purge may drop the head of `[start, end)` before
    /// this read runs, and openraft would then send the rest behind the wrong
    /// `prev_log_id`. An empty result instead makes it send a heartbeat.
    async fn limited_get_log_entries(
        &mut self,
        start: u64,
        end: u64,
    ) -> Result<Vec<Entry>, io::Error> {
        let entries = self.try_get_log_entries(start..end).await?;
        if entries.first().is_some_and(|e| e.log_id.index != start) {
            return Ok(Vec::new());
        }
        Ok(entries)
    }

    /// The apply read. Every committed entry of the range must be there: applying
    /// across a missing one would silently diverge this replica.
    async fn entries_stream<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> impl futures_util::Stream<Item = io::Result<Entry>> + OptionalSend {
        let bounds = (range.start_bound().cloned(), range.end_bound().cloned());
        let read = match self.try_get_log_entries(range).await {
            Ok(entries) => check_complete(&bounds, &entries).map(|()| entries),
            Err(e) => Err(e),
        };
        let items: Vec<io::Result<Entry>> = match read {
            Ok(entries) => entries.into_iter().map(Ok).collect(),
            Err(e) => vec![Err(e)],
        };
        futures_util::stream::iter(items)
    }

    async fn read_vote(&mut self) -> Result<Option<Vote>, io::Error> {
        Ok(self.inner.lock().unwrap_or_else(|e| e.into_inner()).vote)
    }
}

impl RaftLogStorage<RaftConfig> for RaftLogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<RaftConfig>, io::Error> {
        let last_log_id = self.last_log_id();
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Ok(LogState {
            last_purged_log_id: inner.last_purged,
            last_log_id,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote) -> Result<(), io::Error> {
        let order = Arc::clone(&self.io_order);
        let _order = order.lock().await;
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.active().map_err(io_err)?;
        // The vote must hit disk before openraft acts on it.
        let bytes = serde_json::to_vec(vote).map_err(io_err)?;
        atomic_write(&inner.dir, &vote_path(&inner.dir), &bytes).map_err(io_err)?;
        drop(inner);
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).vote = Some(*vote);
        Ok(())
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: IOFlushed<RaftConfig>,
    ) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = Entry> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        // Returns once the write is QUEUED, not once it is durable (#4711): the
        // raft core awaits this call, so waiting for a slow append here would stop
        // its ticks, and with them the leader's heartbeats. The entries are
        // readable from now on, because every read queues in `io_order` behind the
        // write. `callback` acknowledges them once they are durable, or fails the
        // core when they cannot be.
        let entries: Vec<Entry> = entries
            .into_iter()
            .inspect(crate::raft::ReplicatedBatch::note_log_id)
            .collect();
        let store = self.clone();
        let pending = self.io_watch.begin();
        queue_then_detach(
            async move {
                let _pending = pending;
                store.append_offloaded(entries).await
            },
            move |done| callback.io_completed(done),
        )
        .await;
        Ok(())
    }

    async fn truncate_after(&mut self, last_log_id: Option<LogId>) -> Result<(), io::Error> {
        // openraft 0.10 names the last KEPT entry (0.9 named the first removed one).
        let first_removed = last_log_id.map_or(0, |id| id.index.saturating_add(1));
        let order = Arc::clone(&self.io_order);
        let _order = order.lock().await;
        // Remove everything from `first_removed` onward (inclusive), then rewrite at
        // most the single straddled segment (log conflicts are rare and bounded).
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.active().map_err(io_err)?;
        let before_entries = inner.log.len() as i64;
        let before_bytes = inner.log_bytes as i64;
        let removed = inner.log.split_off(&first_removed);
        let removed_bytes: usize = removed.values().map(|s| s.len).sum();
        let removed_ram: usize = removed
            .values()
            .filter(|s| s.entry.is_some())
            .map(|s| s.ram_len)
            .sum();
        inner.log_bytes = inner.log_bytes.saturating_sub(removed_bytes);
        inner.ram_bytes = inner.ram_bytes.saturating_sub(removed_ram);
        Self::rewrite_after_truncate(&mut inner, first_removed)?;
        crate::metrics::raft_log_delta(
            inner.log.len() as i64 - before_entries,
            inner.log_bytes as i64 - before_bytes,
        );
        crate::metrics::raft_log_ram_delta(-(removed_ram as i64));
        self.bytes.store(inner.log_bytes as i64, Ordering::Relaxed);
        Ok(())
    }

    async fn purge(&mut self, log_id: LogId) -> Result<(), io::Error> {
        let order = Arc::clone(&self.io_order);
        let _order = order.lock().await;
        // Drop everything up to and including `log_id.index`, keep the rest. This is
        // deliberately cheap: split the in-memory index, reclaim whole sealed
        // segments by unlinking them (never a rewrite), and persist the small purge
        // marker. It runs inline on openraft's core task, so it must not do
        // unbounded work — the durable record of the purge is the `state.json`
        // marker; physical segment deletion is best-effort and reconciled on
        // restart, so a failed unlink or a crash mid-purge never resurrects entries.
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Ok(self.purge_inner(&mut inner, log_id)?)
    }

    async fn save_committed(&mut self, committed: Option<LogId>) -> Result<(), io::Error> {
        // The raft core awaits this call for every commit, so like `append` it must
        // not wait for a slow append ahead of it in `io_order` (#4711).
        let order = Arc::clone(&self.io_order);
        let store = self.clone();
        let (failed_tx, mut failed_rx) = tokio::sync::oneshot::channel();
        queue_then_detach(
            async move {
                let _order = order.lock_owned().await;
                store.write_committed(committed)
            },
            move |done| {
                if let Err(Err(e)) = failed_tx.send(done) {
                    tracing::warn!(error = %e, "raft committed marker write failed");
                }
            },
        )
        .await;
        // Written already unless something is ahead of it. The marker is optional
        // for openraft, so a late failure is logged, not fatal.
        failed_rx.try_recv().unwrap_or(Ok(()))
    }

    async fn read_committed(&mut self) -> Result<Option<LogId>, io::Error> {
        // Behind every `save_committed` still queued.
        let order = Arc::clone(&self.io_order);
        let _order = order.lock().await;
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Ok(inner.committed)
    }
}

#[cfg(test)]
mod tests {
    use openraft::storage::{RaftLogReader, RaftLogStorage};

    use super::*;
    use crate::oraft::{Entry, EntryPayload, LogId};

    fn log_id(index: u64) -> LogId {
        LogId::new(crate::oraft::leader_id(1, 0), index)
    }

    fn entry(index: u64) -> Entry {
        Entry {
            log_id: log_id(index),
            payload: EntryPayload::Blank,
        }
    }

    /// Lays down a segment file `seg-<start>.ndjson` holding `indices`, exactly as
    /// the store would have written it, so `open`/`purge`/`truncate` can be driven
    /// without the `pub(crate)` `IOFlushed` append callback.
    fn write_segment(dir: &Path, start: u64, indices: &[u64]) {
        let mut bytes = Vec::new();
        for &i in indices {
            serde_json::to_writer(&mut bytes, &entry(i)).unwrap();
            bytes.push(b'\n');
        }
        std::fs::write(seg_path(dir, start), bytes).unwrap();
    }

    /// #4590 regression guard: the durable append of a replicated entry
    /// (serialize, compress, write, fsync) must run OFF the async worker, so a
    /// very large command never stalls the RaftCore and RPC tasks of the other
    /// partitions sharing that worker past the AppendEntries deadline. Asserted
    /// structurally on a current-thread runtime, and the entries still land.
    #[tokio::test(flavor = "current_thread")]
    async fn durable_append_runs_off_the_async_worker() {
        let dir = tmp_dir("append-off-worker");
        let mut store = RaftLogStore::open(&dir).unwrap();
        let before = super::append_thread_probe::appends_on_this_thread();
        // Drive the production `RaftLogStorage::append` trait method (with its
        // `IOFlushed` callback), so reverting it to an inline write fails here.
        openraft::storage::RaftLogStorageExt::blocking_append(
            &mut store,
            vec![entry(0), entry(1), entry(2)],
        )
        .await
        .unwrap();
        assert_eq!(
            super::append_thread_probe::appends_on_this_thread(),
            before,
            "the durable append ran on the async worker thread"
        );
        let got = store.try_get_log_entries(0..3).await.unwrap();
        assert_eq!(got.len(), 3);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #4590 review: cancelling an `append` after its blocking write started
    /// must not let a later log mutation overtake that write. The next
    /// mutation waits for the in-flight append, so a truncate issued after the
    /// cancel always sees the appended entries.
    #[allow(
        clippy::await_holding_lock,
        reason = "the held store lock parks the in-flight write on purpose"
    )]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cancelled_append_still_orders_before_the_next_log_io() {
        let dir = tmp_dir("append-cancel-order");
        let mut store = RaftLogStore::open(&dir).unwrap();
        // Park the blocking write on the store lock so it is in flight when cancelled.
        let held = store.inner.lock().unwrap();
        let mut appender = store.clone();
        let task = tokio::spawn(async move {
            openraft::storage::RaftLogStorageExt::blocking_append(
                &mut appender,
                vec![entry(0), entry(1), entry(2)],
            )
            .await
        });
        // Wait until the blocking write itself has started (and owns the order).
        while store.offloaded_started.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        task.abort();
        let _ = task.await;
        assert!(
            store.io_order.try_lock().is_err(),
            "a cancelled append released the log I/O order while its write is in flight"
        );
        drop(held);
        store.truncate_after(Some(log_id(0))).await.unwrap();
        assert_eq!(indices_in(&mut store).await, vec![0]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Parks an offloaded read on the store mutex, then runs `save_vote` and
    /// `save_committed` on the only async worker. The mutex is released once that
    /// worker has polled both and is still running; if either blocked the worker,
    /// the holder times out instead and the assertion fails.
    async fn assert_slow_read_leaves_the_async_worker_free(tag: &str, cancel_read: bool) {
        let dir = tmp_dir(tag);
        let mut store = RaftLogStore::open(&dir).unwrap();
        store.append_for_test(&[entry(0), entry(1)]).unwrap();

        // Stands in for a read that keeps the mutex while it clones large entries.
        let (held_tx, held_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let inner = Arc::clone(&store.inner);
        let holder = std::thread::spawn(move || {
            let _held = inner.lock().unwrap();
            held_tx.send(()).unwrap();
            release_rx
                .recv_timeout(std::time::Duration::from_secs(10))
                .is_ok()
        });
        held_rx.recv().unwrap();

        let mut reader = store.clone();
        let read = tokio::spawn(async move { reader.try_get_log_entries(0..2).await });
        while store.offloaded_started.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        let read = if cancel_read {
            read.abort();
            assert!(read.await.unwrap_err().is_cancelled());
            None
        } else {
            Some(read)
        };

        let vote = Vote::new(7, 0);
        let (mut voter, mut committer) = (store.clone(), store.clone());
        let writes = tokio::spawn(async move {
            let (voted, committed) = tokio::join!(
                voter.save_vote(&vote),
                committer.save_committed(Some(log_id(1)))
            );
            voted.unwrap();
            committed.unwrap();
        });
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        let writes_waited = !writes.is_finished();
        let _ = release_tx.send(());
        assert!(
            holder.join().unwrap(),
            "a vote or committed write blocked the async worker behind a slow read"
        );
        assert!(writes_waited, "a write overtook the in-flight read");

        writes.await.unwrap();
        if let Some(read) = read {
            assert_eq!(read.await.unwrap().unwrap().len(), 2);
        }
        assert_eq!(store.read_vote().await.unwrap(), Some(vote));
        assert_eq!(store.read_committed().await.unwrap(), Some(log_id(1)));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #4590 review: a vote or committed write issued during a slow log read must
    /// await it, not block the async worker on the store mutex.
    #[tokio::test(flavor = "current_thread")]
    async fn a_slow_read_does_not_block_the_async_worker_on_a_vote() {
        assert_slow_read_leaves_the_async_worker_free("slow-read-vote", false).await;
    }

    /// As above, when the awaiting read future is cancelled: its blocking task
    /// still runs, so it must still own the log I/O order.
    #[tokio::test(flavor = "current_thread")]
    async fn a_cancelled_slow_read_does_not_block_the_async_worker_on_a_vote() {
        assert_slow_read_leaves_the_async_worker_free("cancelled-read-vote", true).await;
    }

    /// #4838: the tests of one process share the gates, so a gate must hold only
    /// its own log directory. A read held for another store used to hold this
    /// store's read too while its mutex was taken.
    #[tokio::test(flavor = "current_thread")]
    async fn reads_held_for_another_store_do_not_hold_this_one() {
        let other = tmp_dir("held-reads-other");
        let _reads = super::append_gate::hold_reads(&other);
        assert_slow_read_leaves_the_async_worker_free("held-reads-own", false).await;
        let _ = std::fs::remove_dir_all(&other);
    }

    /// #2302 review: a restart with a reduced RPC cap must see the exact
    /// size of the largest retained entry and refuse to start when that entry
    /// could no longer replicate; the previous cap still starts.
    #[test]
    fn reduced_cap_restart_rejects_retained_entry_that_cannot_replicate() {
        let dir = tmp_dir("reduced-cap");
        write_segment(&dir, 0, &[0, 1, 2]);
        let expected = serde_json::to_vec(&entry(2)).unwrap().len() as u64;
        let store = RaftLogStore::open(&dir).unwrap();
        assert_eq!(store.largest_retained_entry_bytes(), expected);
        drop(store);
        // Reopen (the restart) and check against a cap below the entry size.
        let store = RaftLogStore::open(&dir).unwrap();
        let largest = store.largest_retained_entry_bytes();
        let tiny_cap = usize::try_from(expected).unwrap();
        let err = crate::raft_net::check_retained_entries_fit_cap(largest, tiny_cap)
            .expect_err("an entry that cannot fit one AppendEntries must be refused");
        assert!(err.contains("NANOBPMN_RAFT_MAX_RPC_BYTES"), "{err}");
        assert!(crate::raft_net::check_retained_entries_fit_cap(largest, 64 * 1024 * 1024).is_ok());
        // A purged entry no longer counts.
        assert!(crate::raft_net::check_retained_entries_fit_cap(0, tiny_cap).is_ok());
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn write_state(dir: &Path, last_purged: Option<u64>) {
        let state = PersistedState {
            last_purged: last_purged.map(log_id),
            committed: None,
            copy: None,
        };
        std::fs::write(state_path(dir), serde_json::to_vec(&state).unwrap()).unwrap();
    }

    fn tmp_dir(tag: &str) -> PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let d = std::env::temp_dir().join(format!(
            "nanobpmn-logstore-{}-{tag}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    /// The indices the store holds, also when they leave a gap that
    /// [`RaftLogReader::try_get_log_entries`] refuses to read across.
    fn held_indices(store: &RaftLogStore) -> Vec<u64> {
        let inner = store.inner.lock().unwrap();
        inner.log.keys().copied().collect()
    }

    async fn indices_in(store: &mut RaftLogStore) -> Vec<u64> {
        store
            .try_get_log_entries(..)
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.log_id.index)
            .collect()
    }

    #[tokio::test]
    async fn open_filters_purged_entries_and_unlinks_fully_purged_segments() {
        let dir = tmp_dir("open-reconcile");
        // Three sealed segments; the durable marker says everything up to index 5 is
        // purged, so seg-0 (0..2) and seg-3 (3..5) are pure garbage.
        write_segment(&dir, 0, &[0, 1, 2]);
        write_segment(&dir, 3, &[3, 4, 5]);
        write_segment(&dir, 6, &[6, 7, 8]);
        write_state(&dir, Some(5));

        let mut store = RaftLogStore::open(&dir).unwrap();

        // Purged entries never enter the in-memory index.
        assert_eq!(indices_in(&mut store).await, vec![6, 7, 8]);
        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id, Some(log_id(5)));
        assert_eq!(state.last_log_id, Some(log_id(8)));

        // The two fully-purged sealed segments were reclaimed on open; the live one
        // (also the active segment) survives.
        assert!(!seg_path(&dir, 0).exists(), "seg-0 should be unlinked");
        assert!(!seg_path(&dir, 3).exists(), "seg-3 should be unlinked");
        assert!(seg_path(&dir, 6).exists(), "seg-6 is live and must survive");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn purge_unlinks_sealed_segments_without_rewriting_the_live_one() {
        let dir = tmp_dir("purge");
        write_segment(&dir, 0, &[0, 1, 2]);
        write_segment(&dir, 3, &[3, 4, 5]);
        write_segment(&dir, 6, &[6, 7, 8]);

        let mut store = RaftLogStore::open(&dir).unwrap();
        assert_eq!(
            indices_in(&mut store).await,
            vec![0, 1, 2, 3, 4, 5, 6, 7, 8]
        );

        // Capture the live segment's bytes to prove purge never rewrites it.
        let live_before = std::fs::read(seg_path(&dir, 6)).unwrap();

        store.purge(log_id(5)).await.unwrap();

        // In-memory prefix dropped; the live segment file is byte-identical (no
        // rewrite), and the two fully-purged sealed segments are unlinked.
        assert_eq!(indices_in(&mut store).await, vec![6, 7, 8]);
        assert!(!seg_path(&dir, 0).exists());
        assert!(!seg_path(&dir, 3).exists());
        assert!(seg_path(&dir, 6).exists());
        assert_eq!(
            std::fs::read(seg_path(&dir, 6)).unwrap(),
            live_before,
            "purge must not rewrite the live segment"
        );

        // The purge marker is durable: a reopen sees the same trimmed log even
        // though seg-6 still physically contains no purged entries here.
        let mut reopened = RaftLogStore::open(&dir).unwrap();
        assert_eq!(indices_in(&mut reopened).await, vec![6, 7, 8]);
        assert_eq!(
            reopened.get_log_state().await.unwrap().last_purged_log_id,
            Some(log_id(5))
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #4497: openraft issues the purge an install covers before the install
    /// publishes its snapshot. A crash in between must not leave a durable
    /// purge marker past every recovery point.
    #[tokio::test]
    async fn a_gated_purge_is_durable_only_up_to_the_published_snapshot() {
        let dir = tmp_dir("gated-purge");
        write_segment(&dir, 0, &[0, 1, 2]);
        write_segment(&dir, 3, &[3, 4, 5]);
        write_segment(&dir, 6, &[6, 7, 8]);
        let snapshots = dir.join("snapshots");
        std::fs::create_dir_all(&snapshots).unwrap();

        let mut store = RaftLogStore::open(&dir).unwrap();
        store.gate_purge_on_snapshot(snapshots.clone()).unwrap();
        // No snapshot is published: the purge is applied in memory only.
        store.purge(log_id(5)).await.unwrap();
        assert_eq!(indices_in(&mut store).await, vec![6, 7, 8]);
        assert!(seg_path(&dir, 0).exists(), "no segment is reclaimed");

        // A crash recovers the whole log and no purge marker.
        let mut reopened = RaftLogStore::open(&dir).unwrap();
        assert_eq!(
            reopened.get_log_state().await.unwrap().last_purged_log_id,
            None
        );
        assert_eq!(
            indices_in(&mut reopened).await,
            vec![0, 1, 2, 3, 4, 5, 6, 7, 8]
        );

        // An ungated store keeps recording the purge at once.
        reopened.purge(log_id(2)).await.unwrap();
        let mut again = RaftLogStore::open(&dir).unwrap();
        assert_eq!(
            again.get_log_state().await.unwrap().last_purged_log_id,
            Some(log_id(2))
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #4497: a purge past the published snapshot is durable, and reclaims
    /// segments, only up to that snapshot; the next purge after a newer
    /// publication records the remainder.
    #[tokio::test]
    async fn a_gated_purge_past_the_published_snapshot_is_durable_up_to_it() {
        let dir = tmp_dir("gated-purge-partial");
        write_segment(&dir, 0, &[0, 1, 2]);
        write_segment(&dir, 3, &[3, 4, 5]);
        write_segment(&dir, 6, &[6, 7, 8]);
        let snapshots = dir.join("snapshots");
        std::fs::create_dir_all(&snapshots).unwrap();
        let mut store = RaftLogStore::open(&dir).unwrap();
        store.gate_purge_on_snapshot(snapshots.clone()).unwrap();

        crate::raft::publish_test_snapshot(&snapshots, log_id(2));
        store.purge(log_id(5)).await.unwrap();
        assert_eq!(indices_in(&mut store).await, vec![6, 7, 8]);
        assert!(!seg_path(&dir, 0).exists(), "seg-0 is covered: reclaimed");
        assert!(seg_path(&dir, 3).exists(), "seg-3 is not covered: kept");

        // A crash recovers everything the published snapshot does not cover.
        let mut reopened = RaftLogStore::open(&dir).unwrap();
        assert_eq!(
            reopened.get_log_state().await.unwrap().last_purged_log_id,
            Some(log_id(2))
        );
        assert_eq!(indices_in(&mut reopened).await, vec![3, 4, 5, 6, 7, 8]);
        drop(reopened);

        // Once a snapshot at 5 is published, the same purge is fully durable.
        crate::raft::publish_test_snapshot(&snapshots, log_id(5));
        store.purge(log_id(5)).await.unwrap();
        assert!(!seg_path(&dir, 3).exists(), "seg-3 is now covered");
        let mut reopened = RaftLogStore::open(&dir).unwrap();
        assert_eq!(
            reopened.get_log_state().await.unwrap().last_purged_log_id,
            Some(log_id(5))
        );
        assert_eq!(indices_in(&mut reopened).await, vec![6, 7, 8]);

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #4497: a crash after an install published its snapshot but before the
    /// next purge leaves the durable marker behind it. The boot-time gate
    /// completes the purge durably when the log continues the snapshot.
    #[tokio::test]
    async fn the_boot_gate_completes_a_purge_the_published_snapshot_covers() {
        let dir = tmp_dir("gated-purge-boot");
        // Marker at 0, a short prefix (1..2), a gap (3..5), then N+1 onwards.
        write_segment(&dir, 0, &[0, 1, 2]);
        write_segment(&dir, 6, &[6, 7, 8]);
        write_state(&dir, Some(0));
        let snapshots = dir.join("snapshots");
        std::fs::create_dir_all(&snapshots).unwrap();
        crate::raft::publish_test_snapshot(&snapshots, log_id(5));

        let mut store = RaftLogStore::open(&dir).unwrap();
        assert_eq!(held_indices(&store), vec![1, 2, 6, 7, 8]);
        store.gate_purge_on_snapshot(snapshots.clone()).unwrap();
        // A second plain open must see the same state: the completion is durable.
        let mut reopened = RaftLogStore::open(&dir).unwrap();
        for s in [&mut store, &mut reopened] {
            let state = s.get_log_state().await.unwrap();
            assert_eq!(state.last_purged_log_id, Some(log_id(5)));
            assert_eq!(state.last_log_id, Some(log_id(8)));
            assert_eq!(indices_in(s).await, vec![6, 7, 8]);
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #4497: a snapshot BUILT from this log covers entries the log keeps on
    /// purpose (`max_in_snapshot_log_to_keep`). A restart must not purge them:
    /// only an interrupted install leaves the gap the boot gate completes.
    #[tokio::test]
    async fn the_boot_gate_keeps_the_tail_a_built_snapshot_covers() {
        for purged in [None, Some(1)] {
            let dir = tmp_dir("gated-purge-boot-tail");
            write_segment(&dir, 0, &[0, 1, 2, 3, 4, 5, 6]);
            if purged.is_some() {
                write_state(&dir, purged);
            }
            let snapshots = dir.join("snapshots");
            std::fs::create_dir_all(&snapshots).unwrap();
            crate::raft::publish_test_snapshot(&snapshots, log_id(5));

            let mut store = RaftLogStore::open(&dir).unwrap();
            let before = indices_in(&mut store).await;
            store.gate_purge_on_snapshot(snapshots.clone()).unwrap();
            let mut reopened = RaftLogStore::open(&dir).unwrap();
            for s in [&mut store, &mut reopened] {
                assert_eq!(
                    s.get_log_state().await.unwrap().last_purged_log_id,
                    purged.map(log_id)
                );
                assert_eq!(indices_in(s).await, before);
            }
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// #4497: every purge an install deferred is durable, and its segments are
    /// reclaimed, once that install has published: the on-disk log stays
    /// bounded over any number of installs, without waiting for a later purge.
    #[tokio::test]
    async fn a_deferred_purge_keeps_pace_with_every_published_install() {
        let dir = tmp_dir("gated-purge-pace");
        write_segment(&dir, 0, &[0, 1, 2]);
        write_segment(&dir, 3, &[3, 4, 5]);
        write_segment(&dir, 6, &[6, 7, 8]);
        write_segment(&dir, 9, &[9]);
        let snapshots = dir.join("snapshots");
        std::fs::create_dir_all(&snapshots).unwrap();
        let mut store = RaftLogStore::open(&dir).unwrap();
        store.gate_purge_on_snapshot(snapshots.clone()).unwrap();
        let deferred = store.deferred_purge();
        for (upto, seg) in [(2, 0), (5, 3), (8, 6)] {
            store.purge(log_id(upto)).await.unwrap();
            assert!(seg_path(&dir, seg).exists(), "deferred until published");
            deferred.complete().unwrap();
            assert!(seg_path(&dir, seg).exists(), "still not published");
            crate::raft::publish_test_snapshot(&snapshots, log_id(upto));
            deferred.complete().unwrap();
            assert!(!seg_path(&dir, seg).exists(), "reclaimed on publication");
            let state: PersistedState = read_json(&state_path(&dir)).unwrap().unwrap();
            assert_eq!(state.last_purged, Some(log_id(upto)));
        }
        // The crash fence stops it like every other writer.
        store.purge(log_id(9)).await.unwrap();
        crate::raft::publish_test_snapshot(&snapshots, log_id(9));
        store.flusher_handle().stop_and_join();
        deferred.complete().unwrap();
        let state: PersistedState = read_json(&state_path(&dir)).unwrap().unwrap();
        assert_eq!(state.last_purged, Some(log_id(8)));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #4497: when the first retained entry above the published snapshot does
    /// not continue it, the boot-time gate refuses the log and changes nothing:
    /// completing the purge would hide the hole.
    #[tokio::test]
    async fn the_boot_gate_refuses_a_log_with_a_hole_above_the_snapshot() {
        let dir = tmp_dir("gated-purge-boot-hole");
        // The snapshot covers 5, but the next retained entry is 7, not 6.
        write_segment(&dir, 0, &[0, 1, 2]);
        write_segment(&dir, 7, &[7, 8]);
        write_state(&dir, Some(0));
        let snapshots = dir.join("snapshots");
        std::fs::create_dir_all(&snapshots).unwrap();
        crate::raft::publish_test_snapshot(&snapshots, log_id(5));

        let mut store = RaftLogStore::open(&dir).unwrap();
        let err = store.gate_purge_on_snapshot(snapshots.clone()).unwrap_err();
        assert!(err.to_string().contains("missing entries 3..=6"), "{err}");
        let mut reopened = RaftLogStore::open(&dir).unwrap();
        for s in [&mut store, &mut reopened] {
            assert_eq!(
                s.get_log_state().await.unwrap().last_purged_log_id,
                Some(log_id(0))
            );
            assert_eq!(held_indices(s), vec![1, 2, 7, 8]);
            let read = s.try_get_log_entries(..).await.unwrap_err();
            assert!(read.to_string().contains("between 2 and 7"), "{read}");
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #4497: a truncate after a gated (not yet durable) purge emptied the
    /// in-memory log must keep the purged prefix's bytes in the straddled
    /// segment: a crash before publication still replays them.
    #[tokio::test]
    async fn a_truncate_after_a_gated_purge_keeps_the_undurable_prefix() {
        let dir = tmp_dir("gated-purge-truncate");
        write_segment(&dir, 0, &[0, 1, 2, 3, 4, 5, 6, 7, 8]);
        let snapshots = dir.join("snapshots");
        std::fs::create_dir_all(&snapshots).unwrap();

        let mut store = RaftLogStore::open(&dir).unwrap();
        store.gate_purge_on_snapshot(snapshots.clone()).unwrap();
        store.purge(log_id(6)).await.unwrap();
        store.truncate_after(Some(log_id(6))).await.unwrap();
        assert_eq!(indices_in(&mut store).await, Vec::<u64>::new());
        // The preserved prefix keeps its last index, so a sealed copy of the
        // segment stays reclaimable by a later durable purge.
        assert_eq!(
            store
                .inner
                .lock()
                .unwrap()
                .segments
                .last()
                .and_then(|s| s.last),
            Some(6)
        );

        // A crash before publication recovers the un-durably purged prefix.
        let mut reopened = RaftLogStore::open(&dir).unwrap();
        assert_eq!(indices_in(&mut reopened).await, vec![0, 1, 2, 3, 4, 5, 6]);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn purge_marker_survives_a_crash_before_physical_deletion() {
        // Simulate a crash mid-purge: the state marker was persisted (index 2) but
        // the segment file still physically holds 0..5. Reopen must NOT resurrect
        // the purged entries.
        let dir = tmp_dir("crash-purge");
        write_segment(&dir, 0, &[0, 1, 2, 3, 4, 5]);
        write_state(&dir, Some(2));

        let mut store = RaftLogStore::open(&dir).unwrap();
        assert_eq!(indices_in(&mut store).await, vec![3, 4, 5]);
        assert_eq!(
            store.get_log_state().await.unwrap().last_purged_log_id,
            Some(log_id(2))
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn truncate_rewrites_only_the_straddled_segment() {
        let dir = tmp_dir("truncate");
        write_segment(&dir, 0, &[0, 1, 2]);
        write_segment(&dir, 3, &[3, 4, 5]);
        write_segment(&dir, 6, &[6, 7, 8]);

        let mut store = RaftLogStore::open(&dir).unwrap();
        let untouched_before = std::fs::read(seg_path(&dir, 0)).unwrap();

        // Conflict at index 4: everything >= 4 goes.
        store.truncate_after(Some(log_id(3))).await.unwrap();

        assert_eq!(indices_in(&mut store).await, vec![0, 1, 2, 3]);
        // Segment starting at/after the cut is unlinked; the earlier untouched
        // segment is byte-identical; the straddled seg-3 was rewritten to just {3}.
        assert!(
            !seg_path(&dir, 6).exists(),
            "seg-6 (>=4) should be unlinked"
        );
        assert_eq!(
            std::fs::read(seg_path(&dir, 0)).unwrap(),
            untouched_before,
            "a segment entirely below the cut must not be rewritten"
        );
        assert!(seg_path(&dir, 3).exists());

        // A reopen reconstructs exactly the truncated log.
        let mut reopened = RaftLogStore::open(&dir).unwrap();
        assert_eq!(indices_in(&mut reopened).await, vec![0, 1, 2, 3]);

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #3404: a restart replays the retained log under the resident-RAM budget.
    /// Older entries become disk references while the segments are decoded, so
    /// the peak resident footprint during replay is the budget plus one
    /// entry, not the whole retained log, and every entry stays readable.
    #[tokio::test]
    async fn replay_holds_the_ram_budget_while_decoding_segments() {
        let dir = tmp_dir("replay-budget");
        let per_entry = serde_json::to_vec(&entry(0)).unwrap().len() + 1;
        let segments: Vec<(u64, Vec<u64>)> = (0..8u64)
            .map(|seg| (seg * 4, (seg * 4..seg * 4 + 4).collect()))
            .collect();
        for (start, idx) in &segments {
            write_segment(&dir, *start, idx);
        }
        let total = per_entry * 32;
        let budget = per_entry * 2;
        let mut store = RaftLogStore::open_with_budget(&dir, budget).unwrap();
        {
            let inner = store.inner.lock().unwrap_or_else(|e| e.into_inner());
            // Budget + one entry (with a little slack for the variable-width
            // index in each record).
            let bound = budget + per_entry + 16;
            assert!(
                inner.replay_peak_ram <= bound,
                "replay peaked at {} bytes, bound {bound} (whole log {total})",
                inner.replay_peak_ram
            );
            assert!(inner.ram_bytes <= budget, "the budget holds after open");
            let resident = inner.log.values().filter(|s| s.entry.is_some()).count();
            assert!(resident <= 2, "{resident} entries stayed resident");
        }
        assert_eq!(indices_in(&mut store).await, (0..32).collect::<Vec<_>>());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #3404 review: a compressed segment decodes to far more than its on-disk
    /// size, so the budget must hold per decoded record, not after a whole
    /// segment is decoded. One segment of highly compressible frames, budget of
    /// two entries: the replay peak stays within the budget plus one entry.
    #[tokio::test]
    async fn replay_holds_the_ram_budget_inside_a_compressed_segment() {
        let dir = tmp_dir("replay-budget-compressed");
        let mut file = Vec::new();
        let mut ram_len = 0usize;
        for i in 0..16u64 {
            let (frame, json) = framed_record(&big_entry(i, 64 * 1024));
            ram_len = ram_len.max(json.len() + 1);
            file.extend_from_slice(&frame);
        }
        std::fs::write(seg_path(&dir, 0), &file).unwrap();
        let decoded_total = ram_len * 16;
        assert!(
            file.len() * 4 < decoded_total,
            "the segment is compressible"
        );
        let budget = ram_len * 2;
        let mut store = RaftLogStore::open_with_budget(&dir, budget).unwrap();
        {
            let inner = store.inner.lock().unwrap_or_else(|e| e.into_inner());
            let bound = budget + ram_len;
            assert!(
                inner.replay_peak_ram <= bound,
                "replay peaked at {} bytes inside one segment, bound {bound} (decoded {decoded_total})",
                inner.replay_peak_ram
            );
            assert!(inner.ram_bytes <= budget, "the budget holds after open");
        }
        assert_eq!(indices_in(&mut store).await, (0..16).collect::<Vec<_>>());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// With demotion disabled (`budget == 0`) replay keeps every entry
    /// resident, the documented opt-out.
    #[tokio::test]
    async fn replay_with_demotion_disabled_keeps_every_entry_resident() {
        let dir = tmp_dir("replay-nobudget");
        write_segment(&dir, 0, &[0, 1, 2, 3]);
        write_segment(&dir, 4, &[4, 5, 6, 7]);
        let store = RaftLogStore::open_with_budget(&dir, 0).unwrap();
        let inner = store.inner.lock().unwrap_or_else(|e| e.into_inner());
        assert_eq!(inner.log.values().filter(|s| s.entry.is_some()).count(), 8);
        drop(inner);
        drop(store);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #3404: the governor's byte trigger counts only the bytes above the last
    /// snapshot. A retained, already-snapshotted prefix larger than the
    /// threshold must not trigger another snapshot; the same bytes above the
    /// snapshot must.
    #[tokio::test]
    async fn an_already_snapshotted_prefix_above_the_threshold_does_not_retrigger() {
        use crate::raft::should_compact;
        let dir = tmp_dir("probe-prefix");
        write_segment(&dir, 0, &(0..20).collect::<Vec<_>>());
        let store = RaftLogStore::open(&dir).unwrap();
        let probe = store.bytes_probe();
        let per_entry = (serde_json::to_vec(&entry(5)).unwrap().len() + 1) as i64;
        let whole = store
            .bytes_handle()
            .load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!(probe.bytes_after(None), whole);
        // Snapshot at 18: only entry 19 is above it.
        let above = probe.bytes_after(Some(18));
        assert!(above > 0 && above <= per_entry + 2, "above = {above}");
        let threshold = per_entry * 10;
        assert!(
            whole >= threshold,
            "the retained prefix is over the threshold"
        );
        // One new entry after the snapshot, applied this tick (not quiescent).
        assert!(
            !should_compact(19, 18, above, threshold, Some(18)),
            "an already-snapshotted prefix must not retrigger a snapshot"
        );
        // The same bytes NOT covered by a snapshot do trigger.
        assert!(should_compact(
            19,
            0,
            probe.bytes_after(Some(0)),
            threshold,
            Some(18)
        ));
        // A probe outliving its store reports nothing.
        drop(store);
        assert_eq!(probe.bytes_after(None), 0);
        assert_eq!(LogBytesProbe::default().bytes_after(None), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Demotes all-but-the-newest entry (budget = 1 byte) and proves the reader
    /// transparently rehydrates the descriptor-only entries from their segment file
    /// — the whole point of the byte-bounded hot-window cache.
    #[tokio::test]
    async fn demoted_entries_are_rehydrated_from_disk_on_read() {
        let dir = tmp_dir("demote-read");
        write_segment(&dir, 0, &[0, 1, 2, 3, 4]);
        let mut store = RaftLogStore::open(&dir).unwrap();

        {
            let mut inner = store.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.ram_budget = 1;
            inner.demote_scan_from = 0;
            inner.enforce_ram_budget();
            // Everything but the newest entry (index 4) is demoted to descriptor-only.
            let resident: Vec<u64> = inner
                .log
                .iter()
                .filter(|(_, s)| s.entry.is_some())
                .map(|(i, _)| *i)
                .collect();
            assert_eq!(resident, vec![4], "only the newest entry stays resident");
            assert_eq!(
                inner.ram_bytes,
                inner.log.get(&4).unwrap().ram_len,
                "resident bytes collapse to just the hot entry"
            );
        }

        // Reads still return every entry, in order, reading the demoted ones back
        // from disk.
        assert_eq!(indices_in(&mut store).await, vec![0, 1, 2, 3, 4]);
        let sub = store.try_get_log_entries(1..4).await.unwrap();
        assert_eq!(
            sub.iter().map(|e| e.log_id.index).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        // The last-log-id is served from the retained id even when demotion is in play.
        assert_eq!(
            store.get_log_state().await.unwrap().last_log_id,
            Some(log_id(4))
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #4552: a purge between planning a range read and reading its demoted
    /// entries leaves only the surviving suffix. A segment lost without a purge
    /// stays an error.
    #[tokio::test]
    async fn a_purge_during_a_demoted_read_is_not_a_storage_error() {
        let dir = tmp_dir("demote-read-purge");
        write_segment(&dir, 0, &[0, 1, 2]);
        write_segment(&dir, 3, &[3, 4]);
        write_segment(&dir, 5, &[5, 6]);
        let mut store = RaftLogStore::open(&dir).unwrap();
        {
            let mut inner = store.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.ram_budget = 1;
            inner.demote_scan_from = 0;
            inner.enforce_ram_budget();
        }

        let (across, below) = (store.plan_read(&(0..5)), store.plan_read(&(0..2)));
        store.purge(log_id(2)).await.unwrap();
        let read = store.read_planned(across).unwrap();
        let indices: Vec<u64> = read.iter().map(|e| e.log_id.index).collect();
        assert_eq!(indices, vec![3, 4]);
        assert!(store.read_planned(below).unwrap().is_empty());

        std::fs::remove_file(seg_path(&dir, 3)).unwrap();
        assert!(store.try_get_log_entries(3..5).await.is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `truncate` must handle demoted entries in the straddled segment: it keeps the
    /// surviving byte prefix without needing to rehydrate/re-serialize them.
    #[tokio::test]
    async fn truncate_with_demoted_entries_keeps_the_surviving_prefix() {
        let dir = tmp_dir("demote-truncate");
        write_segment(&dir, 0, &[0, 1, 2, 3, 4, 5]);
        let mut store = RaftLogStore::open(&dir).unwrap();
        {
            let mut inner = store.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.ram_budget = 1;
            inner.demote_scan_from = 0;
            inner.enforce_ram_budget();
        }

        store.truncate_after(Some(log_id(2))).await.unwrap();
        assert_eq!(indices_in(&mut store).await, vec![0, 1, 2]);

        // The surviving prefix is durable and byte-correct across a reopen.
        let mut reopened = RaftLogStore::open(&dir).unwrap();
        assert_eq!(indices_in(&mut reopened).await, vec![0, 1, 2]);

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `purge` must drop demoted prefix entries and keep resident-byte accounting in
    /// step (dropped entries were descriptor-only, so `ram_bytes` should not move).
    #[tokio::test]
    async fn purge_with_demoted_entries_drops_the_prefix() {
        let dir = tmp_dir("demote-purge");
        write_segment(&dir, 0, &[0, 1, 2]);
        write_segment(&dir, 3, &[3, 4, 5]);
        let mut store = RaftLogStore::open(&dir).unwrap();
        let ram_after_demote = {
            let mut inner = store.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.ram_budget = 1;
            inner.demote_scan_from = 0;
            inner.enforce_ram_budget();
            inner.ram_bytes
        };

        store.purge(log_id(2)).await.unwrap();
        assert_eq!(indices_in(&mut store).await, vec![3, 4, 5]);
        // The purged entries were demoted (descriptor-only), so resident bytes are
        // unchanged by the purge.
        assert_eq!(
            store
                .inner
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .ram_bytes,
            ram_after_demote
        );

        let mut reopened = RaftLogStore::open(&dir).unwrap();
        assert_eq!(indices_in(&mut reopened).await, vec![3, 4, 5]);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn open_migrates_a_legacy_single_file_log() {
        let dir = tmp_dir("legacy");
        // A pre-segmentation node left a `log.ndjson`.
        let mut bytes = Vec::new();
        for i in 0..4u64 {
            serde_json::to_writer(&mut bytes, &entry(i)).unwrap();
            bytes.push(b'\n');
        }
        std::fs::write(log_path(&dir), bytes).unwrap();

        let mut store = RaftLogStore::open(&dir).unwrap();

        assert_eq!(indices_in(&mut store).await, vec![0, 1, 2, 3]);
        assert!(
            !log_path(&dir).exists(),
            "legacy file should be migrated away"
        );
        assert!(
            seg_path(&dir, 0).exists(),
            "migrated into a start-0 segment"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    // ---- Per-entry compression codec (NANOBPMN_RAFT_LOG_COMPRESS) ----

    /// Builds a large, compressible `Normal` entry (a `CreateInstance` carrying a
    /// business-like string payload) so the codec's size/shrink gates engage.
    fn big_entry(index: u64, payload_len: usize) -> Entry {
        use std::collections::BTreeMap;

        use nanobpmn_engine_core::{Command, Value};
        let mut s = String::with_capacity(payload_len + 32);
        while s.len() < payload_len {
            s.push_str("order-customer-invoice-amount-region ");
        }
        s.truncate(payload_len);
        let mut vars = BTreeMap::new();
        vars.insert("p".to_string(), Value::Str(s));
        let cmd = Command::create_instance_with("demo", vars);
        let batch = crate::raft::ReplicatedBatch::single(cmd, 12_345);
        Entry {
            log_id: log_id(index),
            payload: EntryPayload::Normal(batch),
        }
    }

    fn plaintext_record(index: u64) -> Vec<u8> {
        let mut b = Vec::new();
        serde_json::to_writer(&mut b, &entry(index)).unwrap();
        b.push(b'\n');
        b
    }

    fn framed_record(e: &Entry) -> (Vec<u8>, Vec<u8>) {
        let mut json = Vec::new();
        serde_json::to_writer(&mut json, e).unwrap();
        let frame = frame_entry(&json).expect("large compressible entry should frame");
        (frame, json)
    }

    #[test]
    fn frame_entry_roundtrips_and_shrinks_a_large_entry() {
        let e = big_entry(7, 50 * 1024);
        let (frame, json) = framed_record(&e);
        assert_eq!(frame[0], FRAME_MAGIC);
        assert_eq!(frame[1], CODEC_DEFLATE);
        assert!(
            frame.len() < json.len() + 1,
            "frame ({}) must shrink the plaintext write ({}+1)",
            frame.len(),
            json.len()
        );
        // Decoding the frame yields byte-identical entry JSON.
        let decoded = entry_from_record(&frame).unwrap();
        let mut got = Vec::new();
        serde_json::to_writer(&mut got, &decoded).unwrap();
        assert_eq!(got, json);
    }

    #[test]
    fn frame_entry_declines_a_small_entry() {
        let mut json = Vec::new();
        serde_json::to_writer(&mut json, &entry(3)).unwrap();
        assert!(
            frame_entry(&json).is_none(),
            "a tiny Blank entry must stay verbatim"
        );
    }

    #[test]
    fn entry_from_record_reads_both_plaintext_and_frames() {
        // Plaintext (with and without trailing newline) and a frame all decode.
        let pt = plaintext_record(5);
        assert_eq!(entry_from_record(&pt).unwrap().log_id.index, 5);
        assert_eq!(
            entry_from_record(&pt[..pt.len() - 1]).unwrap().log_id.index,
            5
        );
        let (frame, _) = framed_record(&big_entry(6, 20 * 1024));
        assert_eq!(entry_from_record(&frame).unwrap().log_id.index, 6);
    }

    #[test]
    fn scan_segment_walks_interleaved_plaintext_and_frames() {
        let dir = tmp_dir("scan-interleave");
        let r0 = plaintext_record(0);
        let (r1, _) = framed_record(&big_entry(1, 40 * 1024));
        let r2 = plaintext_record(2);
        let mut file = Vec::new();
        file.extend_from_slice(&r0);
        file.extend_from_slice(&r1);
        file.extend_from_slice(&r2);
        std::fs::write(seg_path(&dir, 0), &file).unwrap();

        let (records, total) = scan_segment(&seg_path(&dir, 0)).unwrap();
        assert_eq!(total, file.len(), "total bytes = physical file size");
        assert_eq!(
            records.iter().map(|r| r.index).collect::<Vec<_>>(),
            vec![0, 1, 2]
        );
        // Physical, contiguous offsets — the invariant random-access reads rely on.
        assert_eq!(records[0].offset, 0);
        assert_eq!(records[0].len, r0.len());
        assert_eq!(records[1].offset, r0.len());
        assert_eq!(records[1].len, r1.len());
        assert_eq!(records[2].offset, r0.len() + r1.len());
        // Reading each record's exact byte span decodes to the right entry — exactly
        // what `read_entry_at` does with a demoted entry's (offset, len).
        for r in &records {
            let span = &file[r.offset..r.offset + r.len];
            assert_eq!(entry_from_record(span).unwrap().log_id.index, r.index);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn scan_segment_errors_on_a_torn_frame_tail() {
        let dir = tmp_dir("scan-torn");
        let (frame, _) = framed_record(&big_entry(1, 30 * 1024));
        // Drop the last 100 body bytes to simulate a torn write.
        let torn = &frame[..frame.len() - 100];
        std::fs::write(seg_path(&dir, 0), torn).unwrap();
        assert!(
            scan_segment(&seg_path(&dir, 0)).is_err(),
            "a truncated frame body must be rejected, not silently accepted"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn open_recovers_a_segment_mixing_plaintext_and_frames() {
        let dir = tmp_dir("open-compressed");
        let r0 = plaintext_record(0);
        let (r1, _) = framed_record(&big_entry(1, 50 * 1024));
        let (r2, _) = framed_record(&big_entry(2, 50 * 1024));
        let mut file = Vec::new();
        file.extend_from_slice(&r0);
        file.extend_from_slice(&r1);
        file.extend_from_slice(&r2);
        std::fs::write(seg_path(&dir, 0), &file).unwrap();

        let mut store = RaftLogStore::open(&dir).unwrap();
        assert_eq!(indices_in(&mut store).await, vec![0, 1, 2]);
        // The recovered entries read back intact (payload survives the codec).
        let got = store.try_get_log_entries(1..=2).await.unwrap();
        assert_eq!(got.len(), 2);
        assert!(matches!(got[0].payload, EntryPayload::Normal(_)));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Regression for the compressed-log RAM-accounting bug: a compressed frame is
    /// small on disk but its resident `Entry` is uncompressed, so `ram_bytes` must
    /// reflect the *uncompressed* footprint — otherwise the RAM budget never demotes
    /// and `nanobpm_raft_log_ram_bytes` undercounts resident memory by the
    /// compression ratio (the observed ~5 GB unaccounted heap under 50 KB payloads).
    #[tokio::test]
    async fn ram_bytes_accounts_uncompressed_size_for_framed_entries() {
        let dir = tmp_dir("ram-uncompressed");
        let (r0, j0) = framed_record(&big_entry(0, 50 * 1024));
        let (r1, j1) = framed_record(&big_entry(1, 50 * 1024));
        let mut file = Vec::new();
        file.extend_from_slice(&r0);
        file.extend_from_slice(&r1);
        std::fs::write(seg_path(&dir, 0), &file).unwrap();

        let store = RaftLogStore::open(&dir).unwrap();
        let inner = store.inner.lock().unwrap_or_else(|e| e.into_inner());
        let on_disk = r0.len() + r1.len();
        let uncompressed = (j0.len() + 1) + (j1.len() + 1);
        assert_eq!(
            inner.log_bytes, on_disk,
            "log_bytes tracks the compressed on-disk footprint"
        );
        assert_eq!(
            inner.ram_bytes, uncompressed,
            "ram_bytes tracks the uncompressed resident footprint"
        );
        assert!(
            inner.ram_bytes > inner.log_bytes * 2,
            "a 50 KB compressible payload must cost far more resident RAM ({}) \
             than its compressed on-disk record ({})",
            inner.ram_bytes,
            inner.log_bytes
        );
        drop(inner);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The recovery fsync-relief gate: coalescing is opt-in (default OFF, fully
    /// durable), and even when enabled it only defers a `sync` store's fsync
    /// *while the recovery window is engaged*, reverting on clear. The vote
    /// (always synchronous elsewhere) is untouched by this flag. Both behaviours
    /// live in one test because they share the process-global relief flag, which
    /// would race across parallel test functions.
    #[tokio::test]
    async fn recovery_relief_gates_fsync_and_is_off_by_default() {
        // --- Default posture: coalescing off => fsync stays inline even in the
        // recovery window (durability fully preserved). ---
        let off_dir = tmp_dir("relief-default-off");
        let off_store = RaftLogStore::open(&off_dir).unwrap();
        set_recovery_fsync_relief(true);
        assert!(
            !off_store.would_defer_fsync(),
            "a default (coalescing-off) sync store must fsync inline even during recovery"
        );

        // --- Opt-in posture: a coalesce-capable sync store defers only while the
        // recovery window is engaged, and reverts on clear. ---
        let on_dir = tmp_dir("relief-defer");
        let on_store = RaftLogStore::open(&on_dir).unwrap();
        on_store.force_coalesce_capable(true);

        set_recovery_fsync_relief(false);
        assert!(
            !on_store.would_defer_fsync(),
            "a steady sync store must fsync inline (relief off)"
        );
        set_recovery_fsync_relief(true);
        assert!(
            on_store.would_defer_fsync(),
            "a coalesce-capable sync store must defer fsync while relief is engaged"
        );
        set_recovery_fsync_relief(false);
        assert!(
            !on_store.would_defer_fsync(),
            "relief clearing must restore inline fsync"
        );

        let _ = std::fs::remove_dir_all(&off_dir);
        let _ = std::fs::remove_dir_all(&on_dir);
    }

    /// #4497: a stopped-and-joined flusher writes nothing more, so a crashed
    /// member can never persist its `state.json` over a successor's reopened
    /// directory, even while the store itself is still alive.
    #[tokio::test]
    async fn a_stopped_flusher_never_persists_after_the_join() {
        use openraft::storage::RaftLogStorage;

        let dir = tmp_dir("flusher-stop-join");
        let mut store = RaftLogStore::open(&dir).unwrap();
        store.force_defer_committed(true);
        store.spawn_flusher();
        store.flusher_handle().stop_and_join();
        store.save_committed(Some(log_id(11))).await.unwrap();
        assert!(store.is_state_dirty(), "the marker is held for the flusher");
        // Many flush intervals: a live flusher would have persisted it.
        std::thread::sleep(Duration::from_millis(200));
        assert!(
            store.is_state_dirty(),
            "a stopped flusher must not persist the deferred marker"
        );
        let on_disk: Option<PersistedState> = read_json(&state_path(&dir)).unwrap();
        assert!(on_disk.map(|s| s.committed).unwrap_or(None).is_none());
        // Idempotent.
        store.flusher_handle().stop_and_join();
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #4684: closing a retired store first makes its deferred marker durable,
    /// then writes nothing more, even with the directory moved away and a
    /// successor's in its place.
    #[tokio::test]
    async fn a_closed_store_flushes_once_and_never_writes_to_a_successor() {
        use openraft::storage::RaftLogStorage;

        let dir = tmp_dir("flush-and-close");
        let mut store = RaftLogStore::open(&dir).unwrap();
        store.force_defer_committed(true);
        store.save_committed(Some(log_id(11))).await.unwrap();
        store.flusher_handle().flush_and_close().unwrap();
        let on_disk: PersistedState = read_json(&state_path(&dir)).unwrap().unwrap();
        assert_eq!(on_disk.committed, Some(log_id(11)), "nothing is lost");

        // Dirty again (a late writer), with the directory gone.
        store.save_committed(Some(log_id(12))).await.unwrap();
        // The store is still owned, as by a replication task that outlives the
        // shutdown: NTFS moves the directory only if the close released it.
        assert_no_open_files(&dir.canonicalize().unwrap());
        let moved = dir.with_extension("superseded");
        fs::rename(&dir, &moved).unwrap();
        std::thread::sleep(Duration::from_millis(200));
        store.flusher_handle().flush_and_close().unwrap();
        fs::create_dir(&dir).unwrap();
        drop(store);
        assert!(!state_path(&dir).exists(), "the successor is untouched");
        let _ = fs::remove_dir_all(&dir);
        let _ = fs::remove_dir_all(&moved);
    }

    /// #4828: a closed store opens no file again, whoever still owns it, and the
    /// close waits for a range read that has a segment open.
    #[tokio::test]
    async fn a_closed_store_drains_its_reads_and_opens_no_file_again() {
        let dir = tmp_dir("close-reads");
        let mut store = RaftLogStore::open(&dir).unwrap();
        store.append_for_test(&[entry(0), entry(1)]).unwrap();
        for stored in store.inner.lock().unwrap().log.values_mut() {
            stored.entry = None;
        }
        assert_eq!(store.try_get_log_entries(0..2).await.unwrap().len(), 2);

        let flusher = store.flusher_handle();
        let reading = flusher.reads.read().unwrap();
        let closing = std::thread::spawn({
            let flusher = store.flusher_handle();
            move || flusher.flush_and_close()
        });
        std::thread::sleep(Duration::from_millis(100));
        assert!(!closing.is_finished(), "the close waits for the read");
        drop(reading);
        closing.join().unwrap().unwrap();

        assert!(store.try_get_log_entries(0..2).await.is_err());
        assert!(store.append_for_test(&[entry(2)]).is_err());
        assert!(store.truncate_after(Some(log_id(0))).await.is_err());
        // Nor does it write its vote or state over a successor's.
        let files = |dir: &Path| {
            let mut all: Vec<_> = fs::read_dir(dir)
                .unwrap()
                .map(|f| f.unwrap().path())
                .map(|path| (path.clone(), fs::read(&path).unwrap()))
                .collect();
            all.sort();
            all
        };
        let closed = files(&dir);
        assert!(store.save_vote(&Vote::new(9, 9)).await.is_err());
        assert!(store.purge(log_id(0)).await.is_err());
        assert_eq!(files(&dir), closed);
        assert_no_open_files(&dir.canonicalize().unwrap());
        let _ = fs::remove_dir_all(&dir);
    }

    /// #4684: closing a store its last owner already dropped returns, and
    /// keeps what the destructor flushed.
    #[tokio::test]
    async fn closing_a_dropped_store_keeps_its_last_flush() {
        use openraft::storage::RaftLogStorage;

        let dir = tmp_dir("close-dropped");
        let mut store = RaftLogStore::open(&dir).unwrap();
        store.force_defer_committed(true);
        store.save_committed(Some(log_id(11))).await.unwrap();
        let handle = store.flusher_handle();
        drop(store);
        handle.flush_and_close().unwrap();
        let on_disk: PersistedState = read_json(&state_path(&dir)).unwrap().unwrap();
        assert_eq!(on_disk.committed, Some(log_id(11)));
        let _ = fs::remove_dir_all(&dir);
    }

    /// #4497: a reader that outlives a crash (a replication task still
    /// awaiting an RPC) must not persist its stale markers on drop over a
    /// successor that already reopened the directory.
    #[tokio::test]
    async fn a_late_dropped_reader_never_persists_after_the_crash_fence() {
        use openraft::storage::RaftLogStorage;

        let dir = tmp_dir("late-reader-drop");
        let mut store = RaftLogStore::open(&dir).unwrap();
        store.force_defer_committed(true);
        store.save_committed(Some(log_id(11))).await.unwrap();
        assert!(store.is_state_dirty());
        let reader = store.clone();
        store.flusher_handle().stop_and_join();
        drop(store);
        // The successor reopens the directory, then the stale reader drops.
        let successor = RaftLogStore::open(&dir).unwrap();
        drop(reader);
        let on_disk: Option<PersistedState> = read_json(&state_path(&dir)).unwrap();
        assert!(
            on_disk.map(|s| s.committed).unwrap_or(None).is_none(),
            "a fenced store must not flush on drop"
        );
        drop(successor);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #4497: a destructor flush that entered before the crash fence was
    /// raised is drained: `stop_and_join` does not return while it writes.
    #[test]
    fn stop_and_join_waits_for_an_entered_destructor_flush() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let stop = Arc::new(FlusherStop::default());
        let done = Arc::new(AtomicBool::new(false));
        let entered = Arc::new(std::sync::Barrier::new(2));
        let (s, d, e) = (stop.clone(), done.clone(), entered.clone());
        let writer = std::thread::spawn(move || {
            let _gate = s.writes.lock().unwrap();
            assert!(!s.is_stopped());
            e.wait();
            std::thread::sleep(Duration::from_millis(300));
            d.store(true, Ordering::SeqCst);
        });
        entered.wait();
        stop.stop_and_join();
        assert!(
            done.load(Ordering::SeqCst),
            "stop_and_join returned while a destructor flush was still writing"
        );
        writer.join().unwrap();
    }

    /// #4497: overlapping `stop_and_join` callers all wait for the flusher to
    /// exit; none returns while the thread is still running.
    #[test]
    fn concurrent_stop_and_join_callers_all_wait_for_the_flusher() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let stop = Arc::new(FlusherStop::default());
        let done = Arc::new(AtomicBool::new(false));
        let (s, d) = (stop.clone(), done.clone());
        let handle = std::thread::spawn(move || {
            while !s.is_stopped() {
                std::thread::sleep(Duration::from_millis(1));
            }
            // Simulate a flush still in progress after the stop signal.
            std::thread::sleep(Duration::from_millis(300));
            d.store(true, Ordering::SeqCst);
        });
        *stop.thread.lock().unwrap() = Some(handle);
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let callers: Vec<_> = (0..2)
            .map(|_| {
                let (s, d, b) = (stop.clone(), done.clone(), barrier.clone());
                std::thread::spawn(move || {
                    b.wait();
                    s.stop_and_join();
                    d.load(Ordering::SeqCst)
                })
            })
            .collect();
        for c in callers {
            assert!(
                c.join().unwrap(),
                "a caller returned before the flusher exited"
            );
        }
    }

    /// The sync-mode committed-marker deferral: OFF by default (every commit advance
    /// rewrites `state.json` inline), and when enabled the marker is held in memory
    /// (`state_dirty`) and only persisted by the background flusher — without
    /// relaxing log-append durability. On restart the deferred marker is re-derived
    /// from the log, so a not-yet-flushed committed advance is never a safety loss.
    #[tokio::test]
    async fn defer_committed_marker_defers_the_state_json_fsync_when_enabled() {
        use openraft::storage::RaftLogStorage;

        // --- Default posture: deferral off => save_committed persists inline. ---
        let off_dir = tmp_dir("defer-committed-off");
        let mut off_store = RaftLogStore::open(&off_dir).unwrap();
        off_store.save_committed(Some(log_id(7))).await.unwrap();
        assert!(
            !off_store.is_state_dirty(),
            "a default sync store must persist the committed marker inline (not dirty)"
        );
        let persisted: PersistedState = read_json(&state_path(&off_dir)).unwrap().unwrap();
        assert_eq!(
            persisted.committed,
            Some(log_id(7)),
            "inline persist must land the committed marker on disk immediately"
        );

        // --- Opt-in posture: deferral on => marker stays in memory until the
        // background flusher persists it. ---
        let on_dir = tmp_dir("defer-committed-on");
        let mut on_store = RaftLogStore::open(&on_dir).unwrap();
        on_store.force_defer_committed(true);
        on_store.save_committed(Some(log_id(9))).await.unwrap();
        assert!(
            on_store.is_state_dirty(),
            "a deferring sync store must hold the committed marker dirty, not fsync it inline"
        );
        let on_disk: Option<PersistedState> = read_json(&state_path(&on_dir)).unwrap();
        assert!(
            on_disk.map(|s| s.committed).unwrap_or(None).is_none(),
            "the committed marker must NOT be on disk before the flusher runs"
        );
        // The background flusher persists it and clears the dirty flag.
        on_store.flush_now().unwrap();
        assert!(
            !on_store.is_state_dirty(),
            "flush must clear the dirty flag"
        );
        let flushed: PersistedState = read_json(&state_path(&on_dir)).unwrap().unwrap();
        assert_eq!(
            flushed.committed,
            Some(log_id(9)),
            "the flusher must persist the deferred committed marker"
        );

        let _ = std::fs::remove_dir_all(&off_dir);
        let _ = std::fs::remove_dir_all(&on_dir);
    }

    /// Red/green regression (#1357) for `RaftLogStore::inner` poison recovery: a
    /// panic while the store mutex is held mid-operation must not wedge the
    /// durable log — every acquisition recovers the guard
    /// (`unwrap_or_else(|e| e.into_inner())`) instead of panicking on the
    /// replication hot path. Poison a populated store, assert the poisoning
    /// actually took, then exercise reads, durable mutations (vote, append,
    /// committed marker, truncate, purge) and marker flushing, and finally
    /// reopen the store to verify the surviving entries and persisted markers.
    /// With the previous panicking acquisitions each exercise below would fail
    /// with a `PoisonError`; with the recovery behaviour they pass.
    #[tokio::test]
    async fn store_survives_poisoned_inner_lock() {
        use openraft::storage::RaftLogStorage;

        let dir = tmp_dir("poisoned-inner");
        let mut store = RaftLogStore::open(&dir).unwrap();

        // Populate the store through the durable mutation path (a real append
        // with fsync), so the poison lands on a non-empty log.
        store
            .append_for_test(&[entry(0), entry(1), entry(2), entry(3), entry(4)])
            .unwrap();

        // Poison `inner` (a panic while the guard is held) and prove it took.
        {
            let inner: &Arc<Mutex<Inner>> = &store.inner;
            assert!(
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let _g = inner.lock();
                    panic!("poison raft log store");
                }))
                .is_err(),
                "the injected panic must fire while the store guard is held"
            );
            assert!(
                inner.lock().is_err(),
                "the store mutex must be poisoned by the injected panic"
            );
        }

        // Reads recover the poisoned guard and serve the populated log.
        assert_eq!(indices_in(&mut store).await, vec![0, 1, 2, 3, 4]);
        let state = store.get_log_state().await.unwrap();
        assert_eq!(state.last_log_id, Some(log_id(4)));

        // Durable mutations recover the guard too: the vote (fsynced inline) and
        // a further append.
        let vote = Vote::new(1, 0);
        store.save_vote(&vote).await.unwrap();
        assert_eq!(store.read_vote().await.unwrap(), Some(vote));
        store.append_for_test(&[entry(5), entry(6)]).unwrap();
        assert_eq!(indices_in(&mut store).await, vec![0, 1, 2, 3, 4, 5, 6]);

        // Marker flushing: the deferred committed marker is held dirty in memory,
        // then the flusher pass (itself a guard acquisition) persists it.
        store.force_defer_committed(true);
        store.save_committed(Some(log_id(6))).await.unwrap();
        assert!(
            store.is_state_dirty(),
            "the committed marker must be held dirty for the flusher"
        );
        store.flush_now().unwrap();
        assert!(!store.is_state_dirty(), "the flusher persists the marker");
        let flushed: PersistedState = read_json(&state_path(&dir)).unwrap().unwrap();
        assert_eq!(flushed.committed, Some(log_id(6)));

        // Truncate + purge (the compaction mutations) recover the guard as well.
        store.truncate_after(Some(log_id(5))).await.unwrap();
        assert_eq!(indices_in(&mut store).await, vec![0, 1, 2, 3, 4, 5]);
        store.purge(log_id(2)).await.unwrap();
        assert_eq!(indices_in(&mut store).await, vec![3, 4, 5]);
        store.save_committed(Some(log_id(5))).await.unwrap();
        store.flush_now().unwrap();

        // Reopen: the surviving entries and the persisted markers are exactly
        // what the recovered mutations left behind.
        let mut reopened = RaftLogStore::open(&dir).unwrap();
        assert_eq!(indices_in(&mut reopened).await, vec![3, 4, 5]);
        let state = reopened.get_log_state().await.unwrap();
        assert_eq!(state.last_purged_log_id, Some(log_id(2)));
        assert_eq!(state.last_log_id, Some(log_id(5)));
        assert_eq!(reopened.read_committed().await.unwrap(), Some(log_id(5)));
        assert_eq!(reopened.read_vote().await.unwrap(), Some(vote));

        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// On-disk Raft format compatibility pin (#111): the serialized forms this
/// store persists (`vote.json`, `state.json`, and every log entry in a
/// segment) are written by one openraft version and must load under the next.
/// Each golden below is the exact byte form written by the openraft 0.9.24
/// build; the test decodes it and re-encodes it, so an openraft upgrade that
/// changes any of these shapes fails here instead of bricking a node that
/// reopens its data directory.
#[cfg(test)]
mod format_compat_tests {
    use super::*;
    use crate::oraft::{Entry, StoredMembership, Vote};

    /// Decodes `golden` as `T`, re-encodes it, and asserts the bytes are
    /// unchanged (the format is stable both ways for what this build writes).
    fn assert_round_trip<T>(golden: &str)
    where
        T: Serialize + for<'de> Deserialize<'de>,
    {
        let decoded: T = serde_json::from_str(golden)
            .unwrap_or_else(|e| panic!("golden no longer decodes: {e}\n{golden}"));
        let encoded = serde_json::to_string(&decoded).unwrap();
        assert_eq!(encoded, golden, "on-disk form drifted");
    }

    const VOTE_COMMITTED: &str = r#"{"leader_id":{"term":3,"node_id":2},"committed":true}"#;
    const VOTE_UNCOMMITTED: &str = r#"{"leader_id":{"term":4,"node_id":1},"committed":false}"#;
    const STATE: &str = r#"{"last_purged":{"leader_id":{"term":2,"node_id":1},"index":41},"committed":{"leader_id":{"term":3,"node_id":2},"index":77}}"#;
    const STATE_EMPTY: &str = r#"{"last_purged":null,"committed":null}"#;
    const ENTRY_BLANK: &str =
        r#"{"log_id":{"leader_id":{"term":3,"node_id":2},"index":5},"payload":"Blank"}"#;
    const ENTRY_NORMAL: &str = r#"{"log_id":{"leader_id":{"term":3,"node_id":2},"index":6},"payload":{"Normal":{"items":[]}}}"#;
    const ENTRY_MEMBERSHIP: &str = r#"{"log_id":{"leader_id":{"term":3,"node_id":2},"index":7},"payload":{"Membership":{"configs":[[1,2,3]],"nodes":{"1":{"addr":"a:1"},"2":{"addr":"b:2"},"3":{"addr":"c:3"}}}}}"#;
    const STORED_MEMBERSHIP: &str = r#"{"log_id":{"leader_id":{"term":3,"node_id":2},"index":7},"membership":{"configs":[[1,2,3]],"nodes":{"1":{"addr":"a:1"},"2":{"addr":"b:2"},"3":{"addr":"c:3"}}}}"#;

    #[test]
    fn vote_json_is_stable() {
        assert_round_trip::<Vote>(VOTE_COMMITTED);
        assert_round_trip::<Vote>(VOTE_UNCOMMITTED);
    }

    #[test]
    fn state_json_is_stable() {
        assert_round_trip::<PersistedState>(STATE);
        assert_round_trip::<PersistedState>(STATE_EMPTY);
    }

    #[test]
    fn log_entry_json_is_stable() {
        assert_round_trip::<Entry>(ENTRY_BLANK);
        assert_round_trip::<Entry>(ENTRY_NORMAL);
        assert_round_trip::<Entry>(ENTRY_MEMBERSHIP);
    }

    #[test]
    fn stored_membership_json_is_stable() {
        assert_round_trip::<StoredMembership>(STORED_MEMBERSHIP);
    }
}

/// Records which thread ran the durable append (#4590 regression guard).
#[cfg(test)]
mod append_thread_probe {
    use std::cell::Cell;

    thread_local! {
        static APPENDS_ON_THREAD: Cell<u64> = const { Cell::new(0) };
    }

    pub(super) fn note_append_on_this_thread() {
        APPENDS_ON_THREAD.with(|c| c.set(c.get().saturating_add(1)));
    }

    pub(super) fn appends_on_this_thread() -> u64 {
        APPENDS_ON_THREAD.with(Cell::get)
    }
}

/// Holds the durable appends of one log directory, in place of a slow disk or a
/// very large entry (#4711).
#[cfg(test)]
pub(crate) mod append_gate {
    use std::ops::Bound;
    use std::path::{Path, PathBuf};
    use std::sync::{Condvar, Mutex, MutexGuard};

    /// The closed gates, each with whether an append has reached it.
    static CLOSED: Mutex<Vec<(PathBuf, bool)>> = Mutex::new(Vec::new());
    static OPENED: Condvar = Condvar::new();

    fn lock<T>(list: &'static Mutex<T>) -> MutexGuard<'static, T> {
        list.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn closed() -> MutexGuard<'static, Vec<(PathBuf, bool)>> {
        lock(&CLOSED)
    }

    type Hook = Box<dyn FnOnce() + Send>;

    /// What to run once an append or read of a log directory is held.
    static WHEN_HELD: Mutex<Vec<(PathBuf, Hook)>> = Mutex::new(Vec::new());

    /// Runs `hook` when the next append or read of `dir` is held, as part of that
    /// I/O: a test task that notices the hold can run any time later (#5049).
    /// It is done before the hold shows in [`Gate::reached`] or
    /// [`HeldReads::waiting`].
    pub(crate) fn when_held(dir: &Path, hook: impl FnOnce() + Send + 'static) {
        lock(&WHEN_HELD).push((dir.to_path_buf(), Box::new(hook)));
    }

    fn run_hooks(dir: &Path) {
        let hooks: Vec<_> = lock(&WHEN_HELD).extract_if(.., |(d, _)| d == dir).collect();
        for (_, hook) in hooks {
            hook();
        }
    }

    /// Opens again when dropped.
    pub(crate) struct Gate(PathBuf);

    pub(crate) fn close(dir: &Path) -> Gate {
        closed().push((dir.to_path_buf(), false));
        Gate(dir.to_path_buf())
    }

    impl Gate {
        pub(crate) fn reached(&self) -> bool {
            closed().iter().any(|(dir, hit)| *hit && *dir == self.0)
        }
    }

    impl Drop for Gate {
        fn drop(&mut self) {
            closed().retain(|(dir, _)| *dir != self.0);
            OPENED.notify_all();
        }
    }

    /// The log directories whose reads are held before they queue for `io_order`,
    /// each with the last start index it holds.
    static READS_HELD: Mutex<Vec<(PathBuf, u64)>> = Mutex::new(Vec::new());
    /// The log directory of every read that waits now.
    static READS_WAITING: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

    /// Lets the reads go on when dropped.
    pub(crate) struct HeldReads(PathBuf);

    pub(crate) fn hold_reads(dir: &Path) -> HeldReads {
        hold_reads_up_to(dir, u64::MAX)
    }

    /// Holds only the reads that start at `index` or before it: those for a
    /// member that lacks that entry.
    pub(crate) fn hold_reads_up_to(dir: &Path, index: u64) -> HeldReads {
        lock(&READS_HELD).push((dir.to_path_buf(), index));
        HeldReads(dir.to_path_buf())
    }

    impl HeldReads {
        /// How many reads wait now. A read whose task gave it up does not count.
        pub(crate) fn waiting(&self) -> usize {
            let waiting = lock(&READS_WAITING);
            waiting.iter().filter(|dir| **dir == self.0).count()
        }
    }

    impl Drop for HeldReads {
        fn drop(&mut self) {
            lock(&READS_HELD).retain(|(dir, _)| *dir != self.0);
        }
    }

    /// One entry of [`READS_WAITING`], also removed when the read is dropped.
    struct Waiting<'a>(&'a Path);

    impl<'a> Waiting<'a> {
        fn enter(dir: &'a Path) -> Self {
            lock(&READS_WAITING).push(dir.to_path_buf());
            Self(dir)
        }
    }

    impl Drop for Waiting<'_> {
        fn drop(&mut self) {
            let mut waiting = lock(&READS_WAITING);
            if let Some(at) = waiting.iter().position(|dir| dir == self.0) {
                waiting.swap_remove(at);
            }
        }
    }

    pub(super) async fn wait_to_read(dir: &Path, start: Bound<u64>) {
        let start = match start {
            Bound::Included(index) => index,
            Bound::Excluded(index) => index.saturating_add(1),
            Bound::Unbounded => 0,
        };
        let is_held = || {
            let held = lock(&READS_HELD);
            held.iter().any(|(d, upto)| d == dir && start <= *upto)
        };
        if !is_held() {
            return;
        }
        run_hooks(dir);
        let _waiting = Waiting::enter(dir);
        while is_held() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }

    pub(super) fn wait(dir: &Path) {
        let mut gates = closed();
        while let Some(gate) = gates.iter_mut().find(|(d, _)| d == dir) {
            run_hooks(dir);
            gate.1 = true;
            gates = OPENED.wait(gates).unwrap_or_else(|e| e.into_inner());
        }
    }
}
